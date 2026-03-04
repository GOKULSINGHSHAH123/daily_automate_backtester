"""
data_downloader.py
==================
Single-module data downloader for TrueData + MongoDB.

Usage (run directly):
    python data_downloader.py

Usage (import from another script):
    from data_downloader import TrueDataClient, OptionSymbolGenerator, DatabaseManager, run
    run()   # runs the full pipeline
    # -- OR use individual classes --
    client = TrueDataClient(username, password, logger)
"""

# ──────────────────────────────────────────────────────────────────────────────
# Standard library
# ──────────────────────────────────────────────────────────────────────────────
import io
import os
from tqdm import tqdm
import json
import time
import logging
import configparser
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote


# ──────────────────────────────────────────────────────────────────────────────
# Third-party
# ──────────────────────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import pytz
import requests
from pymongo import MongoClient

# ──────────────────────────────────────────────────────────────────────────────
# Project imports  (adjust paths if needed)
# ──────────────────────────────────────────────────────────────────────────────
from strategyTools.infra import (
    getCurrentExpiry, getNextExpiry, getMonthlyExpiry,
    getCurrentFutureExpiry, getExpiryMap,
)
from symbolMappingHandler import save_master_file as _save_master_file


# ══════════════════════════════════════════════════════════════════════════════
# LOGGER FACTORY
# ══════════════════════════════════════════════════════════════════════════════

def setup_logger(name: str, log_file: str, level=logging.INFO) -> logging.Logger:
    """Create (or retrieve) a named logger that writes to *log_file*."""
    formatter = logging.Formatter("%(asctime)s - %(levelname)s : %(message)s")
    handler = logging.FileHandler(log_file)
    handler.setFormatter(formatter)

    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers:            # avoid duplicate handlers on re-import
        logger.addHandler(handler)
    logger.propagate = False
    return logger


# ══════════════════════════════════════════════════════════════════════════════
# EXPIRY DATA  (standalone helper — no global state)
# ══════════════════════════════════════════════════════════════════════════════

def getExpiryData(date, sym: str, as_df: bool = False):
    """
    Fetch expiry records for *sym* from the FNO_Expiry MongoDB collection.

    Parameters
    ----------
    date    : datetime | int | float  – reference date (timestamp or datetime)
    sym     : str                     – symbol name (e.g. "NIFTY")
    as_df   : bool                    – return a DataFrame if True

    Returns
    -------
    pd.DataFrame | None
    """
    if isinstance(date, datetime):
        pass  # already fine
    elif isinstance(date, (int, float)):
        date = datetime.fromtimestamp(float(date))
    else:
        raise ValueError("date must be a timestamp (int/float) or datetime object")

    client = MongoClient(
        "mongodb://data_admin:Mudraksh%40%23112233@164.52.210.127:27017/"
    )
    records = list(client["FNO_Expiry"]["Data"].find({"Sym": sym}))
    client.close()

    if not records:
        return None

    df = pd.DataFrame(records)
    df["Date"] = pd.to_datetime(df["Date"]) + pd.Timedelta(hours=15, minutes=30)
    df.set_index("Date", inplace=True)
    df.sort_index(ascending=True, inplace=True)

    if as_df:
        return df


# ══════════════════════════════════════════════════════════════════════════════
# DB UTILITY HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def data_splitter_year_wise(df: pd.DataFrame) -> dict:
    """Split *df* into {year: DataFrame} partitions based on IST timestamps."""
    ist = pytz.timezone("Asia/Kolkata")
    df = df.copy()
    df["datetime_ist"] = (
        pd.to_datetime(df["ti"], unit="s")
        .dt.tz_localize("UTC")
        .dt.tz_convert(ist)
    )
    df["year"] = df["datetime_ist"].dt.year
    return {
        year: part.drop(columns=["year", "datetime_ist"])
        for year, part in df.groupby("year")
    }


def db_connector(db_uri: str, db_name: str, col_name: str):
    """Quick helper – returns a single MongoDB collection."""
    collection = MongoClient(db_uri)[db_name][str(col_name)]
    collection.create_index(
        [("sym", 1), ("ti", 1)],
        unique=True,
        background=True,
    )
    return collection


def data_transfer_client_to_client(
    src_client, dest_client,
    src_db_name: str, dest_db_name: str,
    batch_size: int = 1000,
):
    """Bulk-copy every collection from *src_db_name* to *dest_db_name*."""
    src_db = src_client[src_db_name]
    dest_db = dest_client[dest_db_name]

    for col_name in src_db.list_collection_names():
        src_col = src_db[col_name]
        dest_col = dest_db[col_name]
        batch = []
        cursor = src_col.find({}, no_cursor_timeout=True)
        try:
            for doc in cursor:
                doc.pop("_id", None)
                batch.append(doc)
                if len(batch) >= batch_size:
                    dest_col.insert_many(batch)
                    batch.clear()
            if batch:
                dest_col.insert_many(batch)
            print(f"✅ Copied collection: {col_name}")
        finally:
            cursor.close()

    print("🎯 All collections copied successfully")


# ══════════════════════════════════════════════════════════════════════════════
# TRUEDATA CLIENT
# ══════════════════════════════════════════════════════════════════════════════

class TrueDataClient:
    """Authenticates with TrueData and downloads OHLCV bars."""

    request_count = 0  # class-level counter shared across instances

    def __init__(self, username: str, password: str, logger: logging.Logger):
        self.username = username
        self.password = password
        self.base_url = "https://auth.truedata.in"
        self.token = None
        self.token_expiry = None
        self.logger = logger

    # ── Auth ──────────────────────────────────────────────────────────────────

    def authenticate(self):
        """Obtain a Bearer token from TrueData."""
        response = requests.post(
            f"{self.base_url}/token",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data=(
                f"username={self.username}"
                f"&password={self.password}"
                f"&grant_type=password"
            ),
        )
        response.raise_for_status()
        data = response.json()
        self.token = [data["access_token"]]
        self.token_expiry = float(data["expires_in"]) + datetime.now().timestamp() - 300
        print("Authenticated with TrueData API")
        return self.token, self.token_expiry

    def _ensure_token(self):
        """Re-authenticate if the token is missing or expired."""
        if not self.token or datetime.now().timestamp() >= self.token_expiry:
            self.authenticate()

    # ── Date chunking ─────────────────────────────────────────────────────────

    def split_date_range(self, start_date, end_date, chunk_days: int = 31):
        """Yield (start, end) date-pairs of at most *chunk_days* each."""
        chunks, current = [], start_date
        while current < end_date:
            chunk_end = min(current + timedelta(days=chunk_days), end_date)
            chunks.append((current, chunk_end))
            current = chunk_end
        return chunks

    # ── Single chunk fetch ────────────────────────────────────────────────────

    def fetch_chunk(self, symbol, start_date, end_date, timeInterval, token):
        """Download one date-range slice from the TrueData history API."""
        try:
            url = (
                "https://history.truedata.in/getbars"
                f"?symbol={quote(symbol, safe='')}"
                f"&from={start_date.strftime('%y%m%dT%H:%M:%S')}"
                f"&to={end_date.strftime('%y%m%dT%H:%M:%S')}"
                f"&response=csv&interval={timeInterval}"
            )
            response = requests.get(url, headers={"Authorization": f"Bearer {token[0]}"})
            TrueDataClient.request_count += 1

            df = pd.read_csv(io.BytesIO(response.content))
            required = ["timestamp", "open", "high", "low", "close"]
            if not all(c in df.columns for c in required):
                self.logger.error(
                    f"Data missing for {symbol} | columns: {df.columns.tolist()}"
                )
                return pd.DataFrame()
            return df

        except Exception as e:
            self.logger.error(f"Chunk fetch failed for {symbol}: {e}")
            return None

    # ── Main history fetch ────────────────────────────────────────────────────

    def fetchTrueDataHistData(
        self, symbol, symbolForDf, startDate, endDate, timeInterval, token
    ) -> pd.DataFrame:
        """
        Fetch full historical OHLCV data, splitting into 30-day chunks when needed.
        Returns a clean DataFrame with renamed columns ready for MongoDB insertion.
        """
        self._ensure_token()

        delta = endDate - startDate

        if delta <= timedelta(days=31):
            df = self.fetch_chunk(symbol, startDate, endDate, timeInterval, token)
            time.sleep(1)
        else:
            dfs = []
            chunks = list(self.split_date_range(startDate, endDate, 30))

            for chunk_start, chunk_end in tqdm(chunks, desc=f"Fetching {symbol}"):
                chunk_df = self.fetch_chunk(symbol, chunk_start, chunk_end, timeInterval, token)
                if chunk_df is not None and not chunk_df.empty:
                    dfs.append(chunk_df)

            if not dfs:
                raise Exception(f"No data fetched for any chunk: {symbol}")
            df = pd.concat(dfs).drop_duplicates().reset_index(drop=True)

        if df is None or df.empty:
            self.logger.warning(f"Empty dataframe returned for {symbol}")
            return pd.DataFrame()

        # Rename columns to internal schema
        df.rename(columns={
            "timestamp": "ti", "open": "o", "high": "h",
            "low": "l", "close": "c",
            "volume": "v", "vol": "v", "Volume": "v", "oi": "oi",
        }, inplace=True)

        missing = [c for c in ["ti", "o", "h", "l", "c"] if c not in df.columns]
        if missing:
            self.logger.error(f"Missing columns for {symbol}: {missing}")

        # Convert timestamp to Unix epoch (IST offset already embedded)
        try:
            df["ti"] = (
                pd.to_datetime(df["ti"]).values.astype(np.int64) * 1e-9
            ).astype(np.int64) - 19800
        except Exception as e:
            self.logger.error(f"Timestamp conversion failed for {symbol}: {e}")

        df["sym"] = symbolForDf
        return df

    # ── Symbol generators ─────────────────────────────────────────────────────

    def generate_all_index_option_symbols(
        self, index_symbols: dict,
        start_date, end_date, interval, token,
        option_gen,
    ):
        print("---- Generating Index Option Symbols ----")
        index_options, index_futures, prev_expiry_syms = [], [], []

        # Wrap the loop with tqdm
        for sym, details in tqdm(index_symbols.items(),
                                desc="Processing Index Symbols",
                                total=len(index_symbols)):

            df = self.fetchTrueDataHistData(sym, sym, start_date, end_date, interval, token)
            if df is None or df.empty:
                self.logger.warning(f"No historical data for {sym}")
                continue

            result = option_gen.generate_index_option_symbols(sym, details, df)
            if result and "options" in result:
                index_options.extend(result["options"])
                index_futures.extend(result["futures"])
                prev_expiry_syms.extend(result["previous"])
            else:
                self.logger.info(f"No options data found for {sym}")

            self.logger.info(
                f"Generated {len(index_options)} index options, "
                f"{len(index_futures)} futures for {sym}"
            )

        print("Index FnO SYMBOLS GENERATED")
        return index_options, index_futures, prev_expiry_syms

    def generate_all_stock_option_symbols(
        self, stock_symbols_df: pd.DataFrame,
        start_date, end_date, interval, token,
        option_gen,
        max_workers=7,   # adjust based on API limits
    ):
        """Generate option symbols for every stock using multithreading."""

        print("---- Generating all STOCK option symbols (Multithreaded) ----")
        all_symbols = []

        def process_stock(row):
            stock_name = row["symbol"]

            try:
                option_gen.save_option_expiry(stock_name)

                stock_df = self.fetchTrueDataHistData(
                    stock_name, stock_name, start_date, end_date, interval, token
                )

                if stock_df is None or stock_df.empty:
                    self.logger.warning(f"No historical data for Stock {stock_name}")
                    return []

                syms = option_gen.generate_stock_option_symbols(
                    stock_name, row, stock_df
                )

                self.logger.info(
                    f"Generated {len(syms)} stock option symbols for {stock_name}"
                )

                return syms

            except Exception as e:
                self.logger.error(f"Error processing {stock_name}: {e}")
                return []

        # Thread pool
        with ThreadPoolExecutor(max_workers=max_workers) as executor:

            futures = [
                executor.submit(process_stock, row)
                for _, row in stock_symbols_df.iterrows()
            ]

            for future in tqdm(as_completed(futures), total=len(futures), desc="Stock Options"):
                result = future.result()
                all_symbols.extend(result)

        print("ALL Stock OPTION SYMBOLS GENERATED")
        return all_symbols

    @staticmethod
    def generate_fut_symbol(symbol: str) -> str:
        """Return the continuous-future symbol (appends '-I' if not present)."""
        return symbol if symbol.endswith("-I") else f"{symbol}-I"


# ══════════════════════════════════════════════════════════════════════════════
# OPTION SYMBOL GENERATOR
# ══════════════════════════════════════════════════════════════════════════════

class OptionSymbolGenerator:
    """
    Handles expiry saving/fetching, strike-range calculation,
    and CE/PE symbol-list generation for both indices and stocks.
    """

    def __init__(self, logger: logging.Logger, db_conn):
        self.logger = logger
        self.db = db_conn["FNO_Expiry"]["Data"]
        self.master_mongo = db_conn["TrueData_TEST"]["MASTER_FILE"]
        self.db_conn = db_conn

    # ── Expiry persistence ────────────────────────────────────────────────────

    def save_expiry_to_db(self, baseSym: str, lotSize, strikeDist):
        """Fetch live expiry data from strategyTools and persist to DB."""
        try:
            expiry_dict = {
                "CurrentExpiry":       getCurrentExpiry(baseSym),
                "NextExpiry":          getNextExpiry(baseSym),
                "MonthlyExpiry":       getMonthlyExpiry(baseSym),
                "CurrentFutureExpiry": getCurrentFutureExpiry(baseSym),
                "ExpiryMap":           getExpiryMap(baseSym),
            }
        except Exception as e:
            self.logger.error(f"Failed to fetch expiry data for {baseSym}: {e}")
            return

        current_exp_date = datetime.strptime(expiry_dict["CurrentExpiry"], "%d%b%y")
        expiry_map = expiry_dict["ExpiryMap"]

        expiry_dates = sorted(
            [(sym, datetime.strptime(ds, "%d%b%y")) for sym, ds in expiry_map.items()],
            key=lambda x: x[1],
        )
        first_month = expiry_dates[0][1].strftime("%b%y").upper()
        last_date = last_sym = None

        for sym, dt in expiry_dates:
            if dt.strftime("%b%y").upper() == first_month:
                if last_date is None or dt > last_date:
                    last_date, last_sym = dt, sym

        monthLast = expiry_map[last_sym] if last_sym else None

        record = {
            "Date":                current_exp_date.strftime("%Y-%m-%d"),
            "Sym":                 baseSym,
            "CurrentExpiry":       expiry_dict["CurrentExpiry"],
            "NextExpiry":          expiry_dict["NextExpiry"],
            "MonthlyExpiry":       expiry_dict["MonthlyExpiry"],
            "CurrentFutureExpiry": expiry_dict["CurrentFutureExpiry"],
            "LotSize":             lotSize,
            "StrikeDist":          strikeDist,
            "LastUpdated":         datetime.now().strftime("%Y-%m-%d"),
            "MonthLast":           monthLast,
        }

        self.db.delete_one({
            "$and": [
                {"Date": current_exp_date.strftime("%Y-%m-%d")},
                {"Sym": baseSym},
            ]
        })
        self.db.insert_one(record)
        self.logger.info(f"Saved expiry for {baseSym} in DB.")

    def fetch_expiry_data(self, baseSym: str):
        """Return the expiry DataFrame from the FNO_Expiry collection."""
        try:
            return getExpiryData(datetime.now(), baseSym, as_df=True)
        except Exception:
            self.logger.exception("No expiry data found for %s", baseSym)
            return None

    def get_save_and_request_expiry(self, expiry_dict: dict):
        """
        Convert a dict of expiry strings into two dicts:
          save_expiry  – human-readable format  (e.g. "20FEB25")
          req_expiry   – API request format     (e.g. "250220")
        """
        save_expiry, req_expiry = {}, {}

        for key, val in expiry_dict.items():
            try:
                if key == "CurrentFutureExpiry":
                    save_expiry[key] = val
                    req_expiry[key] = val
                else:
                    req_expiry[key] = datetime.strptime(val, "%d%b%y").strftime("%y%m%d")
                    save_expiry[key] = val
            except Exception:
                self.logger.exception("Failed to format expiry key: %s", key)

        return save_expiry, req_expiry

    def get_previous_expiry(self, expiry_df, current_expiry: str, baseSym: str):
        """
        Return the previous expiry string only if it falls on today
        (i.e. today is an expiry day for the prior contract).
        """
        if expiry_df is None or len(expiry_df) < 2:
            self.logger.warning(f"Not enough expiry data for {baseSym}")
            return None

        prev = expiry_df.iloc[-2].to_dict()
        prev_date = datetime.strptime(prev["CurrentExpiry"], "%d%b%y").date()

        if prev_date == datetime.now().date():
            self.logger.info(
                f"Expiry day – prev={prev['CurrentExpiry']}  current={current_expiry}"
            )
            return prev["CurrentExpiry"]

        return None

    # ── Strike calculation ────────────────────────────────────────────────────

    def calculate_strike_range(self, df, strike_dist, buffer):
        """Return (start_strike, end_strike) aligned to *strike_dist* multiples."""
        max_h = int(df["h"].max()) + buffer * strike_dist
        min_l = int(df["l"].min()) - buffer * strike_dist
        end   = max_h + (strike_dist - max_h % strike_dist)
        start = min_l - (min_l % strike_dist)
        return start, end

    def get_strike_dist(self, stock_name: str):
        """Derive the dominant strike distance from the master-file data."""
        try:
            earliest = self.get_earliest_expiry(stock_name)
            if earliest is None:
                return None

            query = {
                "Series": "OPTSTK",
                "Name": stock_name.upper(),
                "OptionType": "4",
                "ContractExpiration": earliest.strftime("%Y-%m-%dT%H:%M:%S"),
            }
            df = pd.DataFrame(list(self.master_mongo.find(
                query,
                {"ContractExpiration": 1, "StrikePrice": 1, "Name": 1, "_id": 0},
            )))

            if df.empty:
                self.logger.info(f"No strike data found for {stock_name}")
                return None

            df["StrikePrice"] = df["StrikePrice"].astype(float)
            df = df.sort_values("StrikePrice")
            diffs = df["StrikePrice"].values[1:] - df["StrikePrice"].values[:-1]
            return pd.Series(diffs).mode()[0]

        except Exception:
            self.logger.exception("Error fetching strike distance for %s", stock_name)

    def get_earliest_expiry(self, stock_name: str):
        """Return the earliest ContractExpiration date for a stock from master file."""
        try:
            df = pd.DataFrame(list(self.master_mongo.find(
                {"Series": "OPTSTK", "Name": stock_name.upper()},
                {"ContractExpiration": 1, "_id": 0},
            )))
            if df.empty:
                self.logger.info(f"No stock options found for {stock_name}")
                return None

            df["ContractExpiration"] = pd.to_datetime(df["ContractExpiration"])
            return df.sort_values("ContractExpiration").iloc[0]["ContractExpiration"]

        except Exception:
            self.logger.exception("Error fetching earliest expiry for %s", stock_name)

    # ── Option expiry save (stocks) ────────────────────────────────────────────

    def save_option_expiry(self, stock_name: str):
        """Compute and persist expiry metadata for a stock symbol."""
        try:
            df = pd.DataFrame(list(self.master_mongo.find(
                {"Name": stock_name.upper(), "ExchangeSegment": "NSEFO", "Series": "OPTSTK"},
                {"Description": 1, "_id": 1, "LotSize": 1, "ContractExpiration": 1},
            )))

            if df.empty:
                self.logger.info(f"No expiry data found for {stock_name}")
                return

            df["ContractExpiration"] = pd.to_datetime(df["ContractExpiration"])
            unique_exp = sorted(df["ContractExpiration"].unique())
            current = unique_exp[0]
            nxt     = unique_exp[1] if len(unique_exp) > 1 else current

            doc = {
                "_id":                 df.iloc[0]["_id"],
                "Date":                current.strftime("%Y-%m-%d"),
                "Sym":                 stock_name.upper(),
                "CurrentExpiry":       current.strftime("%d%b%y").upper(),
                "NextExpiry":          nxt.strftime("%d%b%y").upper(),
                "MonthlyExpiry":       current.strftime("%d%b%y").upper(),
                "MonthLast":           current.strftime("%d%b%y").upper(),
                "LotSize":             int(df.iloc[0]["LotSize"]),
                "StrikeDist":          self.get_strike_dist(stock_name),
                "CurrentFutureExpiry": current.strftime("%y%b").upper() + "FUT",
                "LastUpdated":         datetime.now().strftime("%Y-%m-%d"),
            }

            col = self.db_conn["FNO_Expiry"]["Data"]
            col.delete_one({"$and": [{"Date": doc["Date"]}, {"Sym": stock_name}]})
            col.insert_one(doc)
            self.logger.info(f"Saved option expiry for {stock_name}")

        except Exception:
            self.logger.exception("Error saving option expiry for %s", stock_name)

    # ── Main generators ───────────────────────────────────────────────────────

    def generate_index_option_symbols(
        self, sym: str, details: dict, df: pd.DataFrame, baseSym=None
    ) -> dict:
        """
        Return {"options": [...], "futures": [...], "previous": [...]}
        for a single index symbol.
        """
        options, futures, prev_syms = [], [], []

        try:
            self.save_expiry_to_db(details["baseSym"], details["lotSize"], details["strikeDist"])
            expiry_df = self.fetch_expiry_data(details["baseSym"])

            self.logger.info(f"--- {details['baseSym']} ---")
            current_expiry = getCurrentExpiry(details["baseSym"])
            prev_expiry    = self.get_previous_expiry(expiry_df, current_expiry, baseSym)

            next_expiry    = expiry_df.iloc[-1]["NextExpiry"]
            current_future = expiry_df.iloc[-1]["CurrentFutureExpiry"]
            month_last     = expiry_df.iloc[-1]["MonthLast"]

            curr_save, curr_req = self.get_save_and_request_expiry({
                "CurrentExpiry":       current_expiry,
                "NextExpiry":          next_expiry,
                "CurrentFutureExpiry": current_future,
                "MonthlyExpiry":       month_last,
            })

            start_strike, end_strike = self.calculate_strike_range(
                df, details["strikeDist"], details["strikeRangeBuffer"]
            )

            for expiry_type in ["CurrentExpiry", "NextExpiry", "MonthlyExpiry"]:
                for strike in np.arange(start_strike, end_strike, details["strikeDist"]):
                    strike = int(strike)
                    for side in ["CE", "PE"]:
                        base = details["baseSym"]
                        options.append({
                            "req":  f"{base}{curr_req[expiry_type]}{strike}{side}",
                            "save": f"{base}{curr_save[expiry_type]}{strike}{side}",
                        })

            if prev_expiry:
                prev_save, prev_req = self.get_save_and_request_expiry(
                    {"CurrentExpiry": prev_expiry}
                )
                for strike in np.arange(start_strike, end_strike, details["strikeDist"]):
                    strike = int(strike)
                    for side in ["CE", "PE"]:
                        base = details["baseSym"]
                        prev_syms.append({
                            "req":  f"{base}{prev_req['CurrentExpiry']}{strike}{side}",
                            "save": f"{base}{prev_save['CurrentExpiry']}{strike}{side}",
                        })

            if details["baseSym"] not in ["SENSEX", "FINNIFTY"]:
                futures.append({
                    "req":  f"{details['baseSym']}-I",
                    "save": f"{details['baseSym']}-I",
                })

        except Exception:
            self.logger.exception("Error in generate_index_option_symbols for %s", sym)

        return {"options": options, "futures": futures, "previous": prev_syms}

    def generate_stock_option_symbols(
        self, stock_name: str, details, stockDf: pd.DataFrame
    ) -> list:
        """Return a list of {req, save} dicts for a single stock."""
        symbols = []
        earliest = self.get_earliest_expiry(stock_name)
        if earliest is None:
            return symbols

        try:
            curr_req      = earliest.strftime("%y%m%d")
            curr_save_fmt = earliest.strftime("%d%b%y").upper()
            strike_dist   = self.get_strike_dist(stock_name)

            self.logger.info(f"Stock: {stock_name}  StrikeDist: {strike_dist}")
            start, end = self.calculate_strike_range(stockDf, strike_dist, 5)

            for strike in np.arange(start, end, strike_dist):
                strike = int(strike) if strike == int(strike) else strike
                for side in ["CE", "PE"]:
                    symbols.append({
                        "req":  f"{details['symbol']}{curr_req}{strike}{side}",
                        "save": f"{details['symbol']}{curr_save_fmt}{strike}{side}",
                    })
        except Exception as e:
            self.logger.info(f"Symbol generation failed for {stock_name}: {e}")

        return symbols


# ══════════════════════════════════════════════════════════════════════════════
# DATABASE MANAGER
# ══════════════════════════════════════════════════════════════════════════════

class DatabaseManager:
    """Persists OHLCV data to MongoDB (year-partitioned collections)."""

    INST_DB_MAP = {
        "s":  "gokul_stocks_db",
        "so": "gokul_stock_options_db",
        "sf": "gokul_stock_futures_db",
        "io": "gokul_index_options_db",
        "if": "gokul_index_futures_db",
        "i":  "gokul_index_db",
    }

    INDEX_SYMS = [
        "NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX",
        "NIFTYMETAL", "NIFTYAUTO", "NIFTYPHARMA",
    ]

    def __init__(
        self,
        logger: logging.Logger,
        truedata_client: TrueDataClient,
        mongo_client,
        config_reader,
    ):
        self.client          = mongo_client
        self.db              = mongo_client["TrueData_TEST"]
        self.master_mongo    = self.db["MASTER_FILE"]
        self.truedata_client = truedata_client
        self.logger          = logger
        self.config_reader   = config_reader

        self._init_master_file()

    def _init_master_file(self):
        """Download and cache the TrueData master file into MongoDB."""
        try:
            _save_master_file(self.master_mongo, self.config_reader)
            self.logger.info("Master file saved successfully to MongoDB.")
        except Exception as e:
            self.logger.exception(f"Error saving master file: {e}")
            raise RuntimeError(f"Master File not downloaded on {datetime.now()}")

    # ── Helpers ───────────────────────────────────────────────────────────────

    def get_inst_flag(
        self,
        is_stock=False, is_index_option=False,
        is_stock_option=False, is_future=False,
        is_index=False, symbol=None,
    ) -> str:
        if is_future:
            return "if" if symbol and any(symbol.startswith(i) for i in self.INDEX_SYMS) else "sf"
        if is_index_option:  return "io"
        if is_stock_option:  return "so"
        if is_stock:         return "s"
        if is_index:         return "i"   # ← index spot
        return "i"

    def get_exchange(self, symbol: str) -> str:
        return "BSE" if symbol.startswith("SENSEX") else "NSE"

    # ── Persist ───────────────────────────────────────────────────────────────

    def save_data(
        self, df: pd.DataFrame, interval: str,
        is_stock=False, is_index_option=False,
        is_stock_option=False, is_future=False,
        is_index=False,
        saveCsv=False, saveDir=None,
    ):
        """Insert/replace data in the correct year-partitioned MongoDB collection."""
        try:
            symbol  = df["sym"].iloc[0]
            inst    = self.get_inst_flag(
                is_stock=is_stock, is_index_option=is_index_option,
                is_stock_option=is_stock_option, is_future=is_future,
                is_index=is_index, symbol=symbol,
            )
            db_name = self.INST_DB_MAP.get(inst)
            if not db_name:
                raise ValueError(f"Unknown instrument type '{inst}' for {symbol}")

            df = df.assign(exg=self.get_exchange(symbol), inst=inst)

            for year, year_df in data_splitter_year_wise(df).items():
                collection = self.client[db_name][str(year)]
                records    = year_df.to_dict("records")
                ti_values  = [r["ti"] for r in records]

                # 2 round-trips instead of N upserts — much faster with index on (sym, ti)
                collection.delete_many({"sym": symbol, "ti": {"$in": ti_values}})
                collection.insert_many(records, ordered=False)

                self.logger.info(f"Saved {symbol} → {db_name}/{year} | interval={interval}")

                if saveCsv and saveDir:
                    year_df.to_csv(f"{saveDir}{symbol}_{interval}.csv", index=False)

        except Exception as e:
            self.logger.exception(f"Error saving data for {symbol}: {e}")
            raise

    def downloadAndSaveData(
        self, symbol, symbolForDf, startDate, endDate, timeInterval, token,
        stock=False, saveCsv=True, saveDir=None,
        is_index_option=False, is_stock_option=False, is_future=False,
        is_index=False,
    ):
        """Download from TrueData and immediately persist to MongoDB."""
        try:
            df = self.truedata_client.fetchTrueDataHistData(
                symbol, symbolForDf, startDate, endDate, timeInterval, token
            )

            if df is None or df.empty:
                self.logger.warning(
                    f"Empty data: {timeInterval} {symbolForDf} "
                    f"({startDate:%Y-%m-%d} → {endDate:%Y-%m-%d})"
                )
                return

            if saveCsv and saveDir:
                path = f"{saveDir}/{symbolForDf}_{timeInterval}.csv"
                df.to_csv(path, index=False)
                self.logger.info(f"CSV saved: {path}")

            self.save_data(
                df, timeInterval,
                is_stock=stock,
                is_index_option=is_index_option,
                is_stock_option=is_stock_option,
                is_future=is_future,
                is_index=is_index,
            )

        except Exception as e:
            self.logger.exception(f"Download/Save failed for {symbol}: {e}")


# ══════════════════════════════════════════════════════════════════════════════
# MAIN PIPELINE  (called when run directly OR via `from data_downloader import run`)
# ══════════════════════════════════════════════════════════════════════════════

def main(config_path: str = "config.ini"):
    """
    Full data-download pipeline.

    Parameters
    ----------
    config_path : str
        Path to the INI config file (default: "config.ini" in CWD).
    """
    script_start = datetime.now()

    # ── Directories ───────────────────────────────────────────────────────────
    file_dir = {
        "logs":        "logs/",
        "indexData":   "data/index/",
        "indexFnoData":"data/indexFno/",
        "stockData":   "data/stock/",
        "stockFnoData":"data/stockFno/",
    }
    for d in file_dir.values():
        os.makedirs(d, exist_ok=True)

    logger = setup_logger(
        "data_downloader",
        f"{file_dir['logs']}logfile_{datetime.now().date()}.log",
    )

    try:
        # ── Config ────────────────────────────────────────────────────────────
        config = configparser.ConfigParser(interpolation=None)
        config.read(config_path)
        logger.info(f"Config loaded from {config_path}")

        # ── MongoDB ───────────────────────────────────────────────────────────
        uri  = config.get("DBParams", "uri")
        conn = MongoClient(uri, maxPoolSize=50)
        conn.admin.command("ping")
        logger.info("MongoDB connection OK")

        # ── TrueData auth ─────────────────────────────────────────────────────
        td_user = config.get("trueData", "username")
        td_pass = config.get("trueData", "password")
        truedata_client = TrueDataClient(td_user, td_pass, logger)
        token, _ = truedata_client.authenticate()
        if not token:
            logger.error("TrueData auth failed – aborting")
            return
        logger.info("TrueData authentication successful")

        # ── Date range ────────────────────────────────────────────────────────
        time_period  = int(config.get("inputParams", "timePeriod"))
        end_dt       = datetime.now()
        start_dt     = end_dt - timedelta(days=time_period)
        logger.info(f"Download range: {start_dt} → {end_dt}")

        # ── Time intervals ────────────────────────────────────────────────────
        intervals_all  = [i.strip() for i in config.get("inputParams", "timeIntervalAll").split(",")]
        intervals_opt  = [i.strip() for i in config.get("inputParams", "timeIntervalOption").split(",")]
        logger.info(f"Spot/Futures intervals: {intervals_all}")
        logger.info(f"Options intervals:      {intervals_opt}")

        # ── Symbol lists ──────────────────────────────────────────────────────
        index_sym_dict = json.loads(config.get("inputParams", "sym"))

        with open(config.get("inputParams", "stocksList")) as f:
            stocks_list = [line.strip() for line in f]

        fno_stocks_df = pd.read_csv(config.get("inputParams", "fnoStocksCsv"))
        logger.info(f"Indexes:      {list(index_sym_dict.keys())}")
        logger.info(f"Stocks:       {stocks_list}")
        logger.info(f"FnO Stocks:   {fno_stocks_df['symbol'].tolist()}")

        # ── Shared helpers ────────────────────────────────────────────────────
        option_gen = OptionSymbolGenerator(logger=logger, db_conn=conn)

        db_manager = DatabaseManager(
            logger=logger,
            truedata_client=truedata_client,
            mongo_client=conn,
            config_reader=config,
        )

        # ── Generate FnO symbols ──────────────────────────────────────────────
        index_options, index_futures, prev_expiry_syms = (
            truedata_client.generate_all_index_option_symbols(
                index_sym_dict, start_dt, end_dt,
                intervals_all[-1], token, option_gen,
            )
        )
        logger.info(f"Index futures: {index_futures}")

        stock_options = truedata_client.generate_all_stock_option_symbols(
            fno_stocks_df, start_dt, end_dt,
            intervals_all[-1], token, option_gen,
        )

        stock_futures = [
            {"req": truedata_client.generate_fut_symbol(s), "save": truedata_client.generate_fut_symbol(s)}
            for s in fno_stocks_df["symbol"].tolist()
        ]

        # ── Threaded downloads ────────────────────────────────────────────────

        with ThreadPoolExecutor(max_workers=7) as executor:
            tasks = []

            start_time = time.time()

            # ── [1] INDEX SPOT DATA  ← NEW ────────────────────────────────────
            # Downloads each index (NIFTY, BANKNIFTY, etc.) as a spot instrument
            # and stores it in gokul_only_idx_db_inter / {year} collections.
            for interval in intervals_all:
                for sym_name in index_sym_dict.keys():


                    base_sym = sym_name

                    tasks.append(executor.submit(
                        db_manager.downloadAndSaveData,
                        base_sym, base_sym,
                        start_dt, end_dt, interval, token,
                        stock=False, saveCsv=True, saveDir=file_dir["indexData"],
                        is_index=True,           # routes to inst="i" → gokul_only_idx_db_inter
                    ))
            logger.info(f"Queued index spot downloads for {list(index_sym_dict.keys())}")


            # ── [2] INDEX OPTIONS ─────────────────────────────────────────────
            for sym in index_options:
                tasks.append(executor.submit(
                    db_manager.downloadAndSaveData,
                    sym["req"].upper(), sym["save"].upper(),
                    start_dt, end_dt, "1min", token,
                    stock=False, saveCsv=False, saveDir=file_dir["indexFnoData"],
                    is_index_option=True,
                ))
            print('finished queuing index options', time.time() - start_time)

            # ── [3] PREVIOUS-EXPIRY OPTIONS ───────────────────────────────────
            for sym in prev_expiry_syms:
                tasks.append(executor.submit(
                    db_manager.downloadAndSaveData,
                    sym["req"].upper(), sym["save"].upper(),
                    start_dt, end_dt, "1min", token,
                    stock=False, saveCsv=False, saveDir=file_dir["indexFnoData"],
                    is_index_option=True,
                ))

            # ── [4] INDEX FUTURES ─────────────────────────────────────────────
            for interval in intervals_opt:
                for fut in index_futures:
                    tasks.append(executor.submit(
                        db_manager.downloadAndSaveData,
                        fut["req"], fut["save"], start_dt, end_dt,
                        interval, token,
                        stock=False, saveCsv=False, saveDir=file_dir["indexFnoData"],
                        is_future=True,
                    ))

            # ── [5] STOCK SPOT DATA ───────────────────────────────────────────
            for interval in intervals_all:
                for stock in stocks_list:
                    tasks.append(executor.submit(
                        db_manager.downloadAndSaveData,
                        stock, stock, start_dt, end_dt,
                        interval, token,
                        stock=True, saveCsv=True, saveDir=file_dir["stockData"],
                    ))

            # ── [6] STOCK OPTIONS ─────────────────────────────────────────────
            for interval in intervals_opt:
                for opt in stock_options:
                    tasks.append(executor.submit(
                        db_manager.downloadAndSaveData,
                        opt["req"], opt["save"], start_dt, end_dt,
                        interval, token,
                        is_stock_option=True, saveCsv=False,
                        saveDir=file_dir["stockFnoData"],
                    ))

            # ── [7] STOCK FUTURES ─────────────────────────────────────────────
            for interval in intervals_opt:
                for fut in stock_futures:
                    tasks.append(executor.submit(
                        db_manager.downloadAndSaveData,
                        fut["req"], fut["save"], start_dt, end_dt,
                        interval, token,
                        is_future=True, saveCsv=False,
                        saveDir=file_dir["stockFnoData"],
                    ))

            # ── tqdm progress bar over completed futures ──
            for future in tqdm(as_completed(tasks), total=len(tasks), desc="Downloading", unit="sym"):
                try:
                    future.result()
                except Exception as e:
                    logger.error(f"Task failed: {e}")

        print("All downloads completed")

    except Exception:
        logger.exception("Unhandled exception in main pipeline")

    elapsed = datetime.now() - script_start
    print(f"Script completed in {elapsed}")
    print(f"Total TrueData API requests: {TrueDataClient.request_count}")


# ══════════════════════════════════════════════════════════════════════════════
# ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    main()
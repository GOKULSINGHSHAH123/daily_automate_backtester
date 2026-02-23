from pymongo import MongoClient # type: ignore
import polars as pl # type: ignore
import time
from tqdm import tqdm # type: ignore
import gc
import psutil # type: ignore
import os
import logging
import multiprocessing as mp
from multiprocessing import Pool, cpu_count
from datetime import datetime
from collections import defaultdict
from typing import Callable, List
from system.common import schema

class BaseDataProvider:

    SYMBOL_MAPPING = {
        "NIFTY 50": "NIFTY",
        "NIFTY BANK": "BANKNIFTY",
    }
    
    def __init__(self, config):
        """Initialize DataProvider with configuration."""
        self.logger = logging.getLogger(__name__)
        try:
            mp.set_start_method('spawn', force=True)
        except RuntimeError:
            pass

        self.config = config
        
        # Database Configuration (Injected via config_loader)
        self.db_uri = config.get("db_uri")
        self.db_name = config.get("db_name")
        
        if not self.db_uri:
            raise ValueError("Database URI not provided in config (check .env and simulation_config.yml)")
        
        self.starting_ti = self._parse_date(config["starting_ti_year"], "start")
        self.ending_ti = self._parse_date(config["ending_ti_year"], "end")

        print(config["starting_ti_year"])
        print(config["starting_ti_year"])
        print(self.starting_ti)
        print(self.ending_ti)

        self.all_instruments = config["instruments"]
        
        # Load simple timeframe list
        self.resample_intervals = config["timeframes"]

        # Dynamic Timeframe Conversion
        self.TIMEFRAME_SECONDS = {
            tf: self._parse_timeframe_to_seconds(tf) for tf in self.resample_intervals
        }
        
        # Schema Constants
        self.max_instruments_per_collection = schema.MAX_INSTRUMENTS_PER_COLLECTION
        self.collection_base_name = schema.COLLECTION_BASE_NAME
        
        self.instrument_batches = self._split_instruments_into_batches()
        self.total_collections = len(self.instrument_batches)
        
        self.current_collection_num = None
        self.current_instruments = []
        self.all_instruments_data = {}
        self.timeframe_ts_set = {}
        self.timestamp_index = {}
        self.num_processes = max(1, cpu_count()- 1)
        self.expiry_collection  = "FNO_Expiry"
        
        self.client = None
        self.collection = None
        
        self.overall_start_time = None
        self.collection_stats = {}
        self.total_packets_processed = 0
        
        # New: List of transform functions registered by strategies
        self.transforms: List[Callable] = []
        self.global_transforms: List[Callable] = []
        
        # Daily market open timestamps for packet injection
        self.daily_market_open_timestamps = set()

        self.logger.info(f"DataProvider Initialized")
        self.logger.info(f"Date range: {config['starting_ti_year']} to {config['ending_ti_year']}")
        self.logger.info(f"Total instruments: {len(self.all_instruments)}")
        self.logger.info(f"Total collections: {self.total_collections}")
        self.logger.info(f"Timeframes: {self.resample_intervals}")
        self.logger.info(f"Processing cores: {self.num_processes}\n")
    
    def _parse_timeframe_to_seconds(self, tf_str: str) -> int:
        """Parses a timeframe string (e.g., '1m', '5m', '1h') to seconds."""
        if not tf_str:
            return 0
        
        unit = tf_str[-1].lower()
        if not unit.isalpha():
             raise ValueError(f"Invalid timeframe format: {tf_str}. Must end with a unit (m, h, d, w).")
             
        try:
            value = int(tf_str[:-1])
        except ValueError:
            raise ValueError(f"Invalid timeframe format: {tf_str}. Could not parse numeric value.")

        multipliers = {
            'm': 60,
            'h': 3600,
            'd': 86400,
            'w': 604800
        }
        
        if unit not in multipliers:
            raise ValueError(f"Unknown timeframe unit '{unit}' in '{tf_str}'. Supported: {list(multipliers.keys())}")
            
        return value * multipliers[unit]

    def register_transform(self, func: Callable):
        """Registers a strategy-defined data transformation function (Per-Instrument)."""
        self.transforms.append(func)

    def register_global_transform(self, func: Callable):
        """Registers a global transform (Entire Batch)."""
        self.global_transforms.append(func)

    def _split_instruments_into_batches(self):
        """Split instruments into batches for multiple collections."""
        batches = {}
        for i in range(0, len(self.all_instruments), self.max_instruments_per_collection):
            # Use schema logic for batch numbering
            batch_num = schema.get_batch_num_from_index(i)
            batch = self.all_instruments[i:i + self.max_instruments_per_collection]
            batches[batch_num] = batch
        return batches
    
    def get_collection_numbers(self):
        """Get list of collection numbers to process."""
        return sorted(self.instrument_batches.keys())
    
    def load_data_by_sym(self, symbol: str) -> pl.DataFrame:
        """Loads data for a single symbol from data_instrument collection."""
        client = None
        try:
            client = MongoClient(
                self.db_uri,
                serverSelectionTimeoutMS=20000,
                socketTimeoutMS=20000,
            )
            

            
            # Use configured DB name
            print(self.db_name)
            
            collection = client[self.db_name][schema.DATA_INSTRUMENT_COLLECTION]

            query = {
                        "sym": symbol,
                        "ti": {
                            "$gte": self.starting_ti,
                            "$lt": self.ending_ti,
                            }
                    }

            print(query)
            cursor = collection.find(query).sort("ti", 1).batch_size(50_000)
            data = list(cursor)
            if not data:
                return pl.DataFrame()
                
            df = pl.DataFrame(data)
            return df.sort("ti").with_columns(pl.col("ti").set_sorted())
        except Exception as e:
            self.logger.error(f"Error loading {symbol}: {e}")
            return pl.DataFrame()
        finally:
            if client:
                client.close()

    def load_expiry(self, symbols=None):
        """Loads expiry data for multiple symbols and expands to daily rows."""
        if symbols is None:
            symbols = ['NIFTY','SENSEX','ACC','BANKNIFTY']
        
        client = None
        try:
            client = MongoClient(
                self.db_uri,
                serverSelectionTimeoutMS=20000,
                socketTimeoutMS=20000,
            )
            
            collection = client[self.db_name][self.expiry_collection]
            cursor = collection.find({"Sym": {"$in": symbols}}).sort("Date", 1)
            data = list(cursor)
            
            if not data:
                print(f"No data found for symbols: {symbols}")
                return pl.DataFrame()
            
            # Convert ObjectId to string
            for record in data:
                if '_id' in record:
                    record['_id'] = str(record['_id'])
            
            # Convert to Polars DataFrame
            df = pl.from_dicts(data, infer_schema_length=None)
            
            # Convert date columns
            df = df.with_columns([
                pl.col("Date").str.to_date("%Y-%m-%d"),
                pl.col("LastUpdated").str.to_date("%Y-%m-%d")
            ])
            
            # Select specific columns
            df = df.select(['Date', 'Sym', 'CurrentExpiry', 'NextExpiry', 
                        'MonthlyExpiry', 'CurrentFutureExpiry'])
            
            expanded_dfs = []
            
            for symbol in symbols:
                symbol_df = df.filter(pl.col('Sym') == symbol).sort("Date")
                
                if symbol_df.height == 0:
                    print(f"No data found for symbol: {symbol}")
                    continue
                
                # Keep only the last occurrence of each unique date
                symbol_df = symbol_df.unique(subset=['Date'], keep='last', maintain_order=True)
                
                # Skip the first row - its data is replaced by the next row
                if symbol_df.height <= 1:
                    print(f"Insufficient data for symbol: {symbol}")
                    continue
                
                symbol_df = symbol_df[1:]  # Skip first row
                
                # Get the previous date
                symbol_df = symbol_df.with_columns([
                    pl.col('Date').shift(1).alias('StartDate')
                ])
                
                first_date = df.filter(pl.col('Sym') == symbol)['Date'].min()
                symbol_df = symbol_df.with_columns([
                    pl.when(pl.col('StartDate').is_null())
                    .then(pl.lit(first_date))
                    .otherwise(pl.col('StartDate'))
                    .alias('StartDate')
                ])
                
                symbol_df = symbol_df.with_columns([
                    pl.when(pl.col('StartDate').is_not_null())
                    .then(
                        pl.when(pl.col('Date').ne(pl.col('StartDate')))
                        .then(pl.col('StartDate'))
                        .otherwise(pl.col('StartDate') + pl.duration(days=1))
                    )
                    .otherwise(pl.col('StartDate'))
                    .alias('StartDate')
                ])
                
                # Create date ranges for each row
                expanded_rows = []
                for i, row in enumerate(symbol_df.iter_rows(named=True)):
                    start_date = row['StartDate']
                    
                    if i > 0:
                        start_date = start_date + pl.duration(days=1)
                    
                    date_range = pl.DataFrame({
                        'Date': pl.date_range(
                            start_date,
                            row['Date'],
                            interval='1d',
                            eager=True
                        )
                    })
                    
                    # FIXED: Cast expiry columns to String type
                    date_range = date_range.with_columns([
                        pl.lit(symbol).alias('Sym'),
                        pl.lit(row['CurrentExpiry']).cast(pl.Utf8).alias('CurrentExpiry'),
                        pl.lit(row['NextExpiry']).cast(pl.Utf8).alias('NextExpiry'),
                        pl.lit(row['MonthlyExpiry']).cast(pl.Utf8).alias('MonthlyExpiry'),
                        pl.lit(row['CurrentFutureExpiry']).cast(pl.Utf8).alias('CurrentFutureExpiry'),
                    ])
                    
                    expanded_rows.append(date_range)
                
                if expanded_rows:
                    expanded_dfs.append(pl.concat(expanded_rows, how='vertical'))
            
            # FIXED: Better handling of empty results
            if not expanded_dfs:
                print("No expanded data created for any symbols")
                return pl.DataFrame()
            
            result = pl.concat(expanded_dfs, how='vertical')
            return result.sort(['Sym', 'Date']).with_columns(pl.col("Date").set_sorted())
            
        finally:
            if client:
                client.close()


    def resample_ohlcv(self, df: pl.DataFrame, intervals: list[str]) -> dict[str, pl.DataFrame]:
        df = df.with_columns(
            pl.from_epoch(pl.col("ti"), time_unit="s").alias("datetime")
        )

        resampled_data = {}

        # Core OHLCV availability
        has_open = "o" in df.columns
        has_high = "h" in df.columns
        has_low = "l" in df.columns
        has_close = "c" in df.columns  # assumed fundamental
        has_volume = "v" in df.columns

        # Expiry-related columns (dynamic & extensible)
        expiry_columns = [
            col for col in [
                "expiry",
                "CurrentExpiry",
                "NextExpiry",
                "MonthlyExpiry",
            ]
            if col in df.columns
        ]

        for interval in intervals:
            aggs = [
                (pl.col("datetime").first().dt.timestamp("ms") // 1000).alias("ti"),
            ]

            # ---- OHLC ----
            if has_open:
                aggs.append(pl.col("o").first().alias("o"))
            else:
                aggs.append(
                    pl.col("c").first().alias("o") if has_close else pl.lit(None).alias("o")
                )

            if has_high:
                aggs.append(pl.col("h").max().alias("h"))
            else:
                aggs.append(
                    pl.col("c").max().alias("h") if has_close else pl.lit(None).alias("h")
                )

            if has_low:
                aggs.append(pl.col("l").min().alias("l"))
            else:
                aggs.append(
                    pl.col("c").min().alias("l") if has_close else pl.lit(None).alias("l")
                )

            if has_close:
                aggs.append(pl.col("c").last().alias("c"))
            else:
                aggs.append(pl.lit(None).alias("c"))

            # Warning if derived OHLC
            if has_close and (not has_open or not has_high or not has_low):
                self.logger.warning(
                    f"OHLC for interval {interval} derived from Close due to missing O/H/L"
                )

            # ---- Volume ----
            if has_volume:
                aggs.append(pl.col("v").sum().alias("v"))

            # ---- Expiry columns ----
            for col in expiry_columns:
                aggs.append(pl.col(col).first().alias(col))

            out = (
                    df
                    .with_columns(
                        ist_dt = (
                            pl.col("datetime")
                            .dt.replace_time_zone("UTC")
                            .dt.convert_time_zone("Asia/Kolkata")
                        )
                    )
                    .filter(
                        (pl.col("ist_dt").dt.time() >= pl.time(9, 15)) &
                        (pl.col("ist_dt").dt.time() <= pl.time(15, 29))
                    )
                    .group_by_dynamic(
                        "ist_dt",
                        every=interval,
                        offset="9h15m",
                        closed="left",
                        label="left",
                    )
                    .agg(aggs)
                    .drop("ist_dt")
                    .sort("ti")
                    .with_columns(pl.col("ti").set_sorted())
                )

            resampled_data[interval] = out

        return resampled_data

    


    @staticmethod
    def _parse_date( date_str, time_type="start"):
        """Parse date string and set specific time (9:15 for start, 15:30 for end)"""
        dt = datetime.strptime(date_str, "%d-%m-%Y")
        if time_type == "start":
            return int(dt.replace(hour=9, minute=15, second=0, microsecond=0).timestamp())
        else:
            return int(dt.replace(hour=15, minute=30, second=0, microsecond=0).timestamp())
        
    @staticmethod
    def get_memory_usage():
        process = psutil.Process(os.getpid())
        return process.memory_info().rss / 1024 / 1024
    
    @staticmethod
    def force_garbage_collection():
        gc.collect(2)

    def _process_single_instrument(self, args):
        instrument, resample_intervals, transforms = args
        try:
            # Fix: Use instance method, not static class method
            df = self.load_data_by_sym(instrument)     
            
            df = df.with_columns([
            pl.col("sym").replace(BaseDataProvider.SYMBOL_MAPPING, default=pl.col("sym"))
        ])
            df = df.rename({"sym": "Sym"})


            df = df.with_columns([
            pl.from_epoch("ti", time_unit="s").cast(pl.Date).alias("Date")
        ])
            
            if self.config['is_options_segment']==True:
                df = df.with_columns(
                    pl.when(pl.col('Sym').is_in(['BANKNIFTY', 'NIFTY', 'SENSEX']))
                    .then(pl.col('Sym'))
                    .otherwise(pl.lit('ACC'))  # Default to NIFTY expiry for stocks
                    .alias('Expiry_Sym')
                )
                

                expiry_df  = self.load_expiry()
                df = df.join(
                    expiry_df,
                    left_on=['Date', 'Expiry_Sym'],
                    right_on=['Date', 'Sym'],
                    how='left'
                )

                df = df.drop("Expiry_Sym")


            
        

            if df.is_empty():
                return (instrument, {})
            
            resampled_results = self.resample_ohlcv(df, resample_intervals)
            del df

            for interval in resample_intervals:
                if interval not in resampled_results:
                    continue
                
                data = resampled_results[interval]
                
                # Apply strategy-defined transformations
                for transform_func in transforms:
                    try:
                        data = transform_func(data, interval)
                    except Exception as e:
                        # Log error but continue (or re-raise if strictness is needed)
                        self.logger.error(f"Error applying transform {transform_func.__name__} for {instrument}: {e}")

                resampled_results[interval] = data
            
            return (instrument, resampled_results)
        
        except Exception as e:
            self.logger.error(f"Error processing {instrument}: {e}")
            return (instrument, {})

    @staticmethod    
    def _convert_to_minimal_dict_fast(args):
        symbol, timeframes = args
        timestamp_dict = {}
        try:
            for timeframe, df in timeframes.items():
                # Optimized conversion: df.to_dicts() is much faster than iter_rows
                rows = df.to_dicts()
                
                tf_dict = {}
                for row in rows:
                    ti = row.pop("ti") # Efficiently remove 'ti' key
                    # Filter None values
                    clean_row = {k: v for k, v in row.items()}
                    tf_dict[ti] = clean_row
                
                timestamp_dict[timeframe] = tf_dict
                del df
                gc.collect()
            return symbol, timestamp_dict
        except Exception as e:
            logging.getLogger(__name__).error(f"Error converting {symbol}: {e}")
            return symbol, {}
        
    def _parallel_process_instruments(self):
        self.logger.info(f"Processing {len(self.current_instruments)} instruments...")
        # Pass self.transforms to the worker
        args = [(inst, self.resample_intervals, self.transforms) for inst in self.current_instruments]
        
        with Pool(processes=self.num_processes) as pool:
            results = list(tqdm(
                pool.imap(self._process_single_instrument, args),
                total=len(self.current_instruments),
                desc=f"Processing collection {self.current_collection_num}"
            ))
        
        all_instruments_data = {instrument: data for instrument, data in results if data}
        self.force_garbage_collection()
        return all_instruments_data
    
    def _build_timeframe_timestamp_sets(self):
        timeframe_ts_set = {}
        if not self.all_instruments_data: return timeframe_ts_set
        ref_symbol = next(iter(self.all_instruments_data))
        for timeframe, df in self.all_instruments_data[ref_symbol].items():
            timeframe_ts_set[timeframe] = frozenset(df["ti"].to_numpy())
        return timeframe_ts_set
    
    def _parallel_convert_to_timestamp_dict(self):
        self.logger.info("Converting to minimal dict format...")
        items = list(self.all_instruments_data.items())
        
        with Pool(processes=self.num_processes) as pool:
            results = list(tqdm(
                pool.imap(self._convert_to_minimal_dict_fast, items),
                total=len(items),
                desc="Converting to dicts"
            ))
        
        timestamp_dict = {symbol: data for symbol, data in results if data}
        self.all_instruments_data.clear()
        self.force_garbage_collection()
        return timestamp_dict
        
    def _build_timestamp_index(self):
        self.logger.info("Building timestamp index...")
        self.timestamp_index = defaultdict(list)
        if not self.all_instruments_data:
            return

        # 1. Gather all unique timestamps per timeframe across all instruments
        global_timeframe_timestamps = defaultdict(set)
        for symbol_data in self.all_instruments_data.values():
            for tf, tf_data in symbol_data.items():
                if tf in self.TIMEFRAME_SECONDS:
                    global_timeframe_timestamps[tf].update(tf_data.keys())

        # 2. Index Priority Clock (Master Clock)
        clock_symbols = ["NIFTY 50", "NIFTY", "NIFTY BANK", "BANKNIFTY", "SENSEX"]
        master_clock_symbol = None

        for sym in clock_symbols:
            if sym in self.all_instruments_data and "1m" in self.all_instruments_data[sym]:
                master_clock_symbol = sym
                self.logger.info(f"Using '{sym}' as Master Clock for simulation steps.")
                break

        # 3. Build global 1m timeline
        if master_clock_symbol:
            global_1m_timestamps = set(self.all_instruments_data[master_clock_symbol]["1m"].keys())
        else:
            self.logger.info("No Index found. Building Master Clock from union of all instruments (slower)...")
            global_1m_timestamps = global_timeframe_timestamps.get("1m", set())

        if not global_1m_timestamps:
            self.logger.warning("No 1m data found to build master clock.")
            return

        sorted_1m_timestamps = sorted(global_1m_timestamps)

        # 3.5. Build Daily Schedule Map (Sequential Linking for "1d" timeframe)
        daily_candle_sequence = {}
        daily_market_open_timestamps = set()  # Track 09:15 timestamps for injection
        
        if "1d" in self.resample_intervals and "1d" in global_timeframe_timestamps:
            sorted_daily_ts = sorted(global_timeframe_timestamps["1d"])
            # self.logger.info(f"Building daily schedule map with {len(sorted_daily_ts)} trading days...")
            
            # Map each day's timestamp to the previous day's timestamp
            for i in range(1, len(sorted_daily_ts)):
                current_day_candle_ts = sorted_daily_ts[i]
                previous_day_candle_ts = sorted_daily_ts[i - 1]
                daily_candle_sequence[current_day_candle_ts] = previous_day_candle_ts
                
                # Track this 09:15 timestamp for packet injection
                daily_market_open_timestamps.add(current_day_candle_ts)
            
            # self.logger.info(f"Daily candle sequence: {len(daily_candle_sequence)} mappings created")
            # self.logger.info(f"Market open timestamps (09:15): {len(daily_market_open_timestamps)} days")
            
            # Debug: Convert timestamps to readable format
            from datetime import datetime
            if daily_candle_sequence:
                first_key = list(daily_candle_sequence.keys())[0]
                first_val = daily_candle_sequence[first_key]
                dt_key = datetime.fromtimestamp(first_key)
                dt_val = datetime.fromtimestamp(first_val)
                # self.logger.info(f"Example: {first_key} ({dt_key}) -> {first_val} ({dt_val})")
        
        # Store for use in stream() method
        self.daily_market_open_timestamps = daily_market_open_timestamps

        # 4. Build timestamp index (STRICT: only closed candles)
        for current_ts in tqdm(sorted_1m_timestamps, desc="Building index"):

            # ---- 1m FIX (use last CLOSED candle) ----
            one_min_ts = current_ts - self.TIMEFRAME_SECONDS["1m"]
            if one_min_ts in global_timeframe_timestamps.get("1m", set()):
                self.timestamp_index[current_ts].append(("1m", one_min_ts))

            # ---- Higher timeframe completions ----
            for timeframe in self.resample_intervals:
                if timeframe == "1m" or timeframe == "1d":
                    continue

                # Arithmetic-based linking for intraday timeframes
                tf_seconds = self.TIMEFRAME_SECONDS.get(timeframe)
                if not tf_seconds:
                    continue

                target_ts = current_ts - tf_seconds

                if target_ts in global_timeframe_timestamps.get(timeframe, set()):
                    self.timestamp_index[current_ts].append((timeframe, target_ts))
        
        # 4.5. Add dedicated 09:15 packets with ONLY daily candles
        if "1d" in self.resample_intervals:
            for current_day_ts, prev_day_ts in daily_candle_sequence.items():
                # Create entry at 09:15 with only the daily candle
                self.timestamp_index[current_day_ts].append(("1d", prev_day_ts))
            
            self.logger.info(f"Has {len(daily_candle_sequence)} dedicated 09:15 packets for daily candles")

    def initialize(self, collection_num):
        if self.overall_start_time is None: self.overall_start_time = time.time()
        collection_start_time = time.time()
        self.current_collection_num = collection_num
        self.current_instruments = self.instrument_batches[collection_num]
        self.logger.info(f"\nInitializing Collection {collection_num}/{self.total_collections}")
        self.all_instruments_data = self._parallel_process_instruments()
        
        # --- GLOBAL TRANSFORM INJECTION ---
        if self.global_transforms and self.all_instruments_data:
            self.logger.info(f"Applying {len(self.global_transforms)} global transforms...")
            for func in self.global_transforms:
                try:
                    self.all_instruments_data = func(self.all_instruments_data)
                except Exception as e:
                    import traceback
                    traceback.print_exc() # logging this fully might be better
                    self.logger.error(f"Global transform failed: {e}")

            # Ensure we only stream what is actually in the data dict
            self.current_instruments = sorted(list(self.all_instruments_data.keys()))
            self.logger.info(f"Instruments after global transform: {len(self.current_instruments)}")
        # ----------------------------------

        self.timeframe_ts_set = self._build_timeframe_timestamp_sets()
        self.all_instruments_data = self._parallel_convert_to_timestamp_dict()
        self._build_timestamp_index()
        init_time = time.time() - collection_start_time
        self.collection_stats[collection_num] = {'init_time': init_time, 'start_time': time.time()}
    
    
    def _generate_packets_fast(self, current_timestamp):
        timeframe_hits = self.timestamp_index.get(int(current_timestamp), [])
        if not timeframe_hits: 
            return {}
        
        packet = {
            'timestamp': current_timestamp,
        }
        
        for timeframe, target_timestamp in timeframe_hits:
            current_data = {
                s: self.all_instruments_data[s][timeframe].get(target_timestamp) 
                for s in self.current_instruments 
                if s in self.all_instruments_data 
                and timeframe in self.all_instruments_data[s] 
                and self.all_instruments_data[s][timeframe].get(target_timestamp)
            }
            
            if current_data:
                packet[timeframe] = {
                    'current_data': current_data,
                   
                }
        
        if not packet:
            return {}
        
        return packet
    
    def stream(self):
        if self.current_collection_num is None: raise RuntimeError("Must call initialize(collection_num) before streaming!")
        streaming_client = None
        try:
            streaming_client = MongoClient(self.db_uri)
            db = streaming_client[self.db_name]
            
            # Use schema to get collection name
            collection_name = schema.get_data_collection_name(self.current_collection_num)
            collection = db[collection_name]
            
            query_filter = {"_id": {"$gte": self.starting_ti, "$lte": self.ending_ti}}

            print(f"Streaming with filter: {query_filter} on collection: {collection_name}")
            total_docs = collection.count_documents(query_filter)
            use_ti_field = total_docs == 0
            if use_ti_field:
                query_filter = {"ti": {"$gte": self.starting_ti, "$lte": self.ending_ti}}
                total_docs = collection.count_documents(query_filter)
            if total_docs == 0: return
            
            cursor_sort_key = "ti" if use_ti_field else "_id"
            cursor = collection.find(query_filter).sort(cursor_sort_key, 1).batch_size(50_000)
            
            # Get sorted list of 09:15 timestamps to inject
            market_open_timestamps = sorted(self.daily_market_open_timestamps) if hasattr(self, 'daily_market_open_timestamps') else []
            market_open_idx = 0
            
            processed_count, hit_count, packet_count = 0, 0, 0
            
            for doc in tqdm(cursor, total=total_docs, desc=f"Streaming collection {self.current_collection_num}"):
                timestamp = int(doc.get("ti", doc.get("_id")))
                
                # Before yielding this MongoDB doc, check if we need to inject any 09:15 packets
                while market_open_idx < len(market_open_timestamps) and market_open_timestamps[market_open_idx] < timestamp:
                    market_open_ts = market_open_timestamps[market_open_idx]
                    
                    # Generate and yield the 09:15 packet (contains only 1d data)
                    market_open_packet = self._generate_packets_fast(market_open_ts)
                    if market_open_packet:  # Only yield if packet has data
                        # Create a synthetic doc for 09:15
                        synthetic_doc = {"ti": market_open_ts, "_id": market_open_ts, "_synthetic": True}
                        yield market_open_packet, synthetic_doc
                        packet_count += 1
                    
                    market_open_idx += 1
                
                # Now yield the regular MongoDB document packet
                processed_count += 1
                packet = self._generate_packets_fast(timestamp)
                if packet:
                    packet_count += 1
                yield packet, doc

            # Yield any remaining 09:15 packets after MongoDB cursor is exhausted
            while market_open_idx < len(market_open_timestamps):
                market_open_ts = market_open_timestamps[market_open_idx]
                market_open_packet = self._generate_packets_fast(market_open_ts)
                if market_open_packet:
                    synthetic_doc = {"ti": market_open_ts, "_id": market_open_ts, "_synthetic": True}
                    yield market_open_packet, synthetic_doc
                    packet_count += 1
                market_open_idx += 1

            stream_time = time.time() - self.collection_stats[self.current_collection_num]['start_time']
            self.collection_stats[self.current_collection_num].update({'packets': packet_count, 'stream_time': stream_time, 'processed_count': processed_count, 'hit_rate': (hit_count / processed_count * 100) if processed_count > 0 else 0})

        finally:
            if streaming_client: streaming_client.close()
    
    def clear_memory(self):
        self.logger.info(f"Clearing memory for collection {self.current_collection_num}...")
        self.all_instruments_data.clear()
        self.timeframe_ts_set.clear()
        self.timestamp_index.clear()
        self.current_instruments.clear()
        self.force_garbage_collection()
    
    def print_summary(self):
        if self.overall_start_time is None: return
        total_time = time.time() - self.overall_start_time
        self.logger.info(f"\nOVERALL SUMMARY")
        self.logger.info(f"Total time: {total_time:.2f}s ({total_time/60:.2f} minutes)")
        
    def close(self):
        if self.client: self.client.close()

    def __enter__(self): return self
    def __exit__(self, exc_type, exc_val, exc_tb): self.close()
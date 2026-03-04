"""
The preloading component that migrates data using the Orb Data Access Layer (DAL) API.
"""

import os
import threading
import polars as pl # type: ignore
import requests # type: ignore
from requests.adapters import HTTPAdapter # type: ignore
from pymongo import MongoClient, UpdateOne # type: ignore
from tqdm import tqdm # type: ignore
import time
import logging
from datetime import datetime, timezone, timedelta
from dateutil.relativedelta import relativedelta
from typing import Dict, List, Tuple, Optional, Any
from concurrent.futures import ThreadPoolExecutor, as_completed

from system.common import schema

# Configure Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

class OrbAPIClient:
    """
    A client to interact with the Orb Data Access Layer API.
    Handles authentication and provides methods for data fetching.
    """
    def __init__(self, api_url: str, client_id: str, client_secret: str, pool_size: int = 50):
        self.api_url = api_url.rstrip('/')
        self.auth_data = {"username": client_id, "password": client_secret}
        self.session = requests.Session()
        
        # Configure Connection Pool
        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        self.authenticate()

    def authenticate(self):
        """Gets a bearer token and sets it in the session headers."""
        logger.info("Authenticating with Orb DAL...")
        try:
            response = self.session.post(f"{self.api_url}/api/auth/token", data=self.auth_data)
            response.raise_for_status()
            token = response.json()["access_token"]
            self.session.headers.update({"Authorization": f"Bearer {token}"})
            logger.info("✓ Orb DAL authentication successful.")
        except requests.exceptions.RequestException as e:
            logger.error(f"Fatal: Failed to authenticate with Orb DAL: {e}")
            if e.response is not None:
                logger.error(f"Response Body: {e.response.text}")
            raise

    def find(self, db: str, collection: str, query: Dict, projection: Optional[Dict] = None, sort: Optional[List] = None, limit: Optional[int] = None, offset: Optional[int] = None) -> List[Dict]:
        """Performs a 'find' operation via the Orb DAL."""
        payload = {
            "db": db,
            "collection": collection,
            "query": query,
            "projection": projection,
            "sort": sort,
            "limit": limit,
            "offset": offset
        }
        # Remove None values so we don't send empty fields that might fail validation
        payload = {k: v for k, v in payload.items() if v is not None}
        
        try:
            response = self.session.post(f"{self.api_url}/api/data/find", json=payload)
            response.raise_for_status()
            if not response.json():
                logger.info(f"No data found for {db}.{collection} with query: {query} | status code: {response.status_code}")
            
            return response.json().get('data')
        except requests.exceptions.RequestException as e:
            logger.error(f"API find call failed for {db}.{collection}: {e}")
            if e.response is not None:
                logger.error(f"Response Body: {e.response.text}")
            raise

    def count(self, db: str, collection: str, query: Dict) -> int:
        """Performs a 'count_documents' operation via the Orb DAL."""
        payload = {"db": db, "collection": collection, "query": query}
        try:
            response = self.session.post(f"{self.api_url}/api/data/count_documents", json=payload)
            response.raise_for_status()
            return response.json()["count"]
        except requests.exceptions.RequestException as e:
            logger.error(f"API count call failed for {db}.{collection}: {e}")
            if e.response is not None:
                logger.error(f"Response Body: {e.response.text}")
            raise


class MongoDBDataMigrator:
    """
    Handles data migration using the Orb DAL for source data access.
    Uses system.common.schema for collection naming and organization.
    """

    PAGE_SIZE = 50000 
    MAX_RETRIES = 3
    SECONDS_PER_DAY = 24 * 60 * 60
    # Use 2x CPU count for I/O bound tasks (fetching data), with a minimum of 2
    MAX_WORKERS = max(2, (os.cpu_count() or 1) * 2)

    # Symbol mapping for Options -> Underlying
    SYMBOL_MAPPING = {
        "NIFTY": "NIFTY 50",
        "SENSEX": "SENSEX",
        "BANKNIFTY": "NIFTY BANK",
    }

    def __init__(
        self,
        config: Dict[str, Any],
        dest_uri: str,
        orb_api_url: str,
        orb_client_id: str,
        orb_client_secret: str,
        buffer_months: int = 1
    ):
        """
        Initialize the Migrator.
        
        Args:
            buffer_months: Number of months to include as buffer before starting_date
        """
        self.config = config
        self.dest_uri = dest_uri
        self.orb_api_url = orb_api_url
        self.orb_client_id = orb_client_id
        self.orb_client_secret = orb_client_secret
        
        # Unpack Config
        self.dest_db_name = config['db_name']
        self.starting_date = config['starting_date']
        self.ending_date = config['ending_date']
        self.expiry_days = config.get('expiry_days', 14)
        self.buffer_months = buffer_months
        self.underlying_options_mapping = config.get('underlying_options_mapping', {})
        
        # Extract projection dictionaries from config for source queries
        self.underlying_projection = config['underlying_projection']
        self.options_projection = config['options_projection']
        
        # Extract projection keys (fields to keep) from config for destination documents
        self.underlying_fields = [k for k, v in self.underlying_projection.items() if v and k not in ('_id', 'sym', 'ti')]
        self.options_fields = [k for k, v in self.options_projection.items() if v and k not in ('_id', 'sym', 'ti')]
        
        logger.info(f"Underlying data fields: {self.underlying_fields}")
        logger.info(f"Options data fields: {self.options_fields}")
        
        # Date Processing with Buffer
        self.start_dt = datetime.strptime(self.starting_date, "%d-%m-%Y")
        self.end_dt = datetime.strptime(self.ending_date, "%d-%m-%Y")
        
        # Calculate buffer start date (N months before start date)
        self.buffer_start_dt = self.start_dt - relativedelta(months=self.buffer_months)
        
        # Convert to Unix timestamps with market hours:
        # Start times -> 9:15 AM, End times -> 3:30 PM
        import pytz

        ist = pytz.timezone("Asia/Kolkata")

        self.buffer_start_unix = int(
            ist.localize(
                self.buffer_start_dt.replace(hour=9, minute=15, second=0, microsecond=0)
            ).timestamp()
        )

        self.start_unix = int(
            ist.localize(
                self.start_dt.replace(hour=9, minute=15, second=0, microsecond=0)
            ).timestamp()
        )

        self.end_unix = int(
            ist.localize(
                self.end_dt.replace(hour=15, minute=30, second=0, microsecond=0)
            ).timestamp()
)
        
        # Get years range including buffer
        self.buffer_start_year = self.buffer_start_dt.year
        self.start_year = self.start_dt.year
        self.end_year = self.end_dt.year
        
        # Create list of all years to process (including buffer year if different)
        all_years = set()
        all_years.update(range(self.buffer_start_year, self.end_year + 1))
        self.all_collection_years = sorted(all_years)
        
        logger.info(f"\n{'=' * 60}")
        logger.info("DATE CONFIGURATION:")
        logger.info(f"{'=' * 60}")
        logger.info(f"Buffer Start Date: {self.buffer_start_dt.strftime('%d-%m-%Y')} 09:15 (Year: {self.buffer_start_year})")
        logger.info(f"Config Start Date: {self.start_dt.strftime('%d-%m-%Y')} 09:15 (Year: {self.start_year})")
        logger.info(f"Config End Date:   {self.end_dt.strftime('%d-%m-%Y')} 15:30 (Year: {self.end_year})")
        logger.info(f"Years to process: {self.all_collection_years}")
        logger.info(f"{'=' * 60}")
        
        # State
        self.api_client: Optional[OrbAPIClient] = None
        self.dest_client: Optional[MongoClient] = None
        self.dest_db = None
        self.data_instrument_collection = None
        self.batches_collection = None
        self.expiry_loaded = False  # Track if expiry has been loaded
        
        # Concurrency & Safety
        self.lock = threading.Lock()
        
        # Stats
        self.stats = {
            "processed": 0,
            "uploaded": 0,
            "modified": 0,
            "failed_batches": 0
        }
        
        self.all_dbs = []
        self.global_batches = []

    @staticmethod
    def _date_to_unix(date_str: str) -> int:
        dt = datetime.strptime(date_str, "%d-%m-%Y")
        return int(dt.replace(tzinfo=timezone.utc).timestamp())

    def get_year_query(self, year: int) -> Dict[str, int]:
        """Returns MongoDB time query for a specific year collection."""
        year_start = int(datetime(year, 1, 1, 9, 15, 0, tzinfo=timezone.utc).timestamp())
        year_end = int(datetime(year, 12, 31, 15, 30, 0, tzinfo=timezone.utc).timestamp())
            
        # Handle buffer year (only include buffer period)
        if year == self.buffer_start_year == self.start_year == self.end_year:
            return {"$gte": self.buffer_start_unix, "$lte": self.end_unix}
        elif year == self.buffer_start_year and self.buffer_start_year != self.start_year:
            # Buffer year is different from start year, only include buffer portion
            return {"$gte": self.buffer_start_unix, "$lte": year_end}
        elif year == self.start_year == self.end_year:
            return {"$gte": self.start_unix, "$lte": self.end_unix}
        elif year == self.start_year:
            return {"$gte": self.start_unix, "$lte": year_end}
        elif year == self.end_year:
            return {"$gte": year_start, "$lte": self.end_unix}
        else:
            # Full year for intermediate years
            return {"$gte": year_start, "$lte": year_end}

    def configure_databases(self):
        """Parse instrument lists from config and create global batches."""
        self.all_dbs = []
        all_instruments_flat = []
        
        logger.info("=" * 60)
        logger.info("CONFIG DEBUG INFO:")
        logger.info("=" * 60)
        
        def collect_instruments(config_key: str, is_option: object):
            instruments_list = self.config.get(config_key)
            if instruments_list:
                if config_key == "stock_options" or config_key == "index_options_filled":
                    db_name = config_key
                else:
                    db_name = f"{config_key}_db"
                self.all_dbs.append({db_name: instruments_list})
                logger.info(f"✓ Added {db_name} with {len(instruments_list)} instruments")
                for inst in instruments_list:
                    all_instruments_flat.append((db_name, inst, is_option))

        collect_instruments('gokul_index_options', "options")
        collect_instruments('gokul_stock_options', "options")
        collect_instruments('gokul_index', "stock") 
        collect_instruments('gokul_stocks', "stock")
        collect_instruments('gokul_stock_futures',"future")
            
        if not all_instruments_flat:
            raise ValueError("No instruments configured in migration_config.yml")
            
        logger.info(f"Total instruments across all DBs: {len(all_instruments_flat)}")
        logger.info("=" * 60)
        
        # Create Global Batches
        logger.info("\n" + "=" * 60)
        logger.info("CREATING GLOBAL BATCHES:")
        logger.info("=" * 60)
        
        self.global_batches = []
        batch_size = schema.MAX_INSTRUMENTS_PER_COLLECTION
        
        for i in range(0, len(all_instruments_flat), batch_size):
            chunk = all_instruments_flat[i : i + batch_size]
            batch_num = schema.get_batch_num_from_index(i)
            
            db_groups = {}
            batch_instruments_only = []
            
            for source_db_name, inst, is_option in chunk:
                if source_db_name not in db_groups:
                    db_groups[source_db_name] = {'instruments': [], 'is_option': is_option}
                db_groups[source_db_name]['instruments'].append(inst)
                batch_instruments_only.append(inst)
            
            self.global_batches.append({
                "batch_num": batch_num,
                "db_groups": db_groups,
                "all_instruments": batch_instruments_only
            })
            
            logger.info(f"\nBatch {batch_num}:")
            logger.info(f"  Total instruments: {len(batch_instruments_only)}")
            for db_name, info in db_groups.items():
                logger.info(f"    - {db_name}: {len(info['instruments'])} instruments")
        
        logger.info(f"\n✓ Created {len(self.global_batches)} global batches")
        logger.info("=" * 60 + "\n")

    def connect(self):
        """Connect to Orb DAL and Destination Mongo, then setup collections."""
        logger.info("Initializing Orb DAL API Client...")
        self.api_client = OrbAPIClient(self.orb_api_url, self.orb_client_id, self.orb_client_secret)
        
        logger.info("Connecting to Destination MongoDB...")
        self.dest_client = MongoClient(
            self.dest_uri,
            serverSelectionTimeoutMS=60000,
            socketTimeoutMS=60000,
            connectTimeoutMS=60000,
            maxPoolSize=50,
        )
        self.dest_client.admin.command("ping") # type: ignore
        logger.info("✓ Destination MongoDB connected")
        
        self.dest_db = self.dest_client[self.dest_db_name] # type: ignore
        
        # Setup schema-defined collections
        self.data_instrument_collection = self.dest_db[schema.DATA_INSTRUMENT_COLLECTION]
        self.data_instrument_collection.create_index([("sym", 1)], background=True)
        logger.info("✓ Created/Ensured data_instrument collection with index")
        
        self.batches_collection = self.dest_db[schema.BATCH_METADATA_COLLECTION]
        self.batches_collection.create_index([("batch_name", 1)], background=True)
        logger.info("✓ Created/Ensured batches metadata collection")

    def disconnect(self):
        if self.dest_client: self.dest_client.close()
        logger.info("✓ All connections closed.")

    @staticmethod
    def get_expiry_mapping_df(options_df: pl.DataFrame, expiry_days: int) -> pl.DataFrame:
        """Calculate cutoff timestamps for options."""
        cutoff_seconds = expiry_days * MongoDBDataMigrator.SECONDS_PER_DAY
        
        return (
            options_df
            .with_columns(
                pl.col("sym").str.extract(r"(\d{2}[A-Z]{3}\d{2})", 1).alias("expiry_str")
            )
            .filter(pl.col("expiry_str").is_not_null())
            .with_columns(
                pl.col("expiry_str")
                .str.strptime(pl.Date, "%d%b%y", strict=False)
                .alias("expiry_date_base")
            )
            .with_columns(
                (pl.col("expiry_date_base").cast(pl.Datetime) + pl.duration(hours=15, minutes=30))
                .alias("expiry_date")
            )
            .with_columns(
                (pl.col("expiry_date").cast(pl.Int64) // 1_000_000).alias("expiry_unix")
            )
            .select(["sym", "expiry_unix"])
            .unique()
            .with_columns((pl.col("expiry_unix") - cutoff_seconds).alias("cutoff_unix"))
            .select(["sym", "cutoff_unix"])
        )

    def apply_expiry_filter(self, options_df: pl.DataFrame) -> pl.DataFrame:
        """Filter options dataframe based on expiry proximity."""
        if not self.expiry_days:
            return options_df
            
        df_cutoff = self.get_expiry_mapping_df(options_df, self.expiry_days)
        
        # DEBUG: Print cutoff values to diagnose 14:16 issue
        return (
            options_df.lazy()
            .join(df_cutoff.lazy(), on="sym", how="inner")
            .filter(pl.col("ti") >= pl.col("cutoff_unix"))
            .drop("cutoff_unix")
            .collect()
        )

    def _upload_data_batch(self, collection, rows: Dict, max_retries: int = MAX_RETRIES) -> Tuple[int, int, bool]:
        """Bulk write time-interval data to MongoDB."""
        for retry in range(max_retries):
            try:
                operations = []
                for ti_str, symbols_map in rows.items():
                    ti_int = int(ti_str)
                    update_doc = {f"{ti_str}.{sym}": ohlc for sym, ohlc in symbols_map.items()}
                    
                    if not update_doc: continue
                    
                    operations.append(UpdateOne(
                        {"_id": ti_int},
                        {"$set": update_doc},
                        upsert=True
                    ))
                
                if not operations: return 0, 0, True
                
                result = collection.bulk_write(operations, ordered=False)
                return result.upserted_count, result.modified_count, True
                
            except Exception as e:
                logger.warning(f"Batch upload error (Attempt {retry+1}): {e}")
                if retry < max_retries - 1:
                    time.sleep(5)
        
        return 0, 0, False

    def _upload_spot_meta_batch(self, collection, docs: List[Dict], max_retries: int = MAX_RETRIES) -> Tuple[int, int, bool]:
        """Bulk write spot metadata/OHLC to data_instrument collection."""
        for retry in range(max_retries):
            try:
                if not docs: return 0, 0, True
                operations = []
                for d in docs:
                    filter_q = {"_id": d["_id"]} if "_id" in d else {"ti": d.get("ti"), "sym": d.get("sym")}
                    update_doc = {k: v for k, v in d.items() if k != "_id"}
                    
                    operations.append(UpdateOne(filter_q, {"$set": update_doc}, upsert=True))
                
                result = collection.bulk_write(operations, ordered=False)
                return result.upserted_count, result.modified_count, True
                
            except Exception as e:
                logger.warning(f"Spot upload error (Attempt {retry+1}): {e}")
                if retry < max_retries - 1:
                    time.sleep(5)
        
        return 0, 0, False

    def _fetch_and_process_time_range(self, db_name, year, base_query, projection, start_ts, end_ts, dest_col, ti_data_col, spot_dict=None, is_spot=False):
        """
        Worker function to fetch and process data for a specific time range (chunk).
        This replaces the old offset-based worker.
        """


        try:
            # Construct the time-bounded query for this chunk
            
            chunk_query = base_query.copy()
            chunk_query["ti"] = {"$gte": start_ts, "$lt": end_ts}
            
            # Check if data exists for this time range
            try:
                count_docs = self.api_client.count(db=db_name, collection=str(year), query=chunk_query) # type: ignore
                if count_docs == 0:
                    logger.debug(f"No data found for {db_name}.{year} in range {start_ts}-{end_ts}")
                    return 0
            except Exception as count_error:
                logger.warning(f"Could not count documents for {db_name}.{year}: {count_error}")
                # Continue anyway - the find will fail if collection doesn't exist
            
            # Internal pagination loop for the chunk
            offset = 0
            total_chunk_docs = 0
            
            while True:
                try:
                    page_docs = self.api_client.find( # type: ignore
                        db=db_name,
                        collection=str(year),
                        query=chunk_query,
                        projection=projection,
                        sort=[["ti", 1], ["sym", 1]], # Deterministic Sort
                        limit=self.PAGE_SIZE,
                        offset=offset
                    )
                    
                    if not page_docs:
                        break
                    
                    count = len(page_docs)
                    total_chunk_docs += count
                    offset += count
                    
                    # --- PROCESSING LOGIC ---
                    rows = {}
                    if is_spot:
                        # 1. Upload Metadata (Spot only)
                        self._upload_spot_meta_batch(dest_col, page_docs)
                        
                        # 2. Process Spot Time Series
                        for doc in page_docs:
                            ti = doc.get("ti")
                            if not ti: continue
                            ti_shifted = str(ti + 60)
                            sym = doc.get("sym")
                            if ti_shifted not in rows:
                                rows[ti_shifted] = {}
                            rows[ti_shifted][sym] = {
                                k: doc.get(k) for k in self.underlying_fields if doc.get(k) is not None
                            }
                    else:
                        # Process Options
                        self._flush_buffer(page_docs, rows, spot_dict, ti_data_col)
                    
                    # Upload Batch (Spot needs manual upload here, options handled in flush_buffer)
                    if is_spot and rows:
                        u, m, ok = self._upload_data_batch(ti_data_col, rows)
                        with self.lock:
                            if ok:
                                self.stats['uploaded'] += u
                                self.stats['modified'] += m
                            else:
                                self.stats['failed_batches'] += 1
                    
                    # If we received fewer than PAGE_SIZE docs, we know we're at the end of this chunk query
                    if count < self.PAGE_SIZE:
                        break
                        
                except Exception as page_error:
                    logger.warning(f"Error fetching page for {db_name}.{year} (offset={offset}): {page_error}")
                    # Check if it's a collection not found error
                    if "collection" in str(page_error).lower() and "not found" in str(page_error).lower():
                        logger.info(f"Collection {db_name}.{year} not found, skipping...")
                        break
                    else:
                        # Re-raise if it's not a collection-not-found error
                        raise
            
            return total_chunk_docs

        except Exception as e:
            logger.error(f"Error processing time range {start_ts}-{end_ts}: {e}")
            with self.lock:
                self.stats['failed_batches'] += 1
            return 0

    def _generate_daily_ranges(self, year: int) -> List[Tuple[int, int]]:
        """Generates (start, end) unix timestamps for each trading day in the given year/config range.
        Each day starts at 9:15 AM and ends at 3:30 PM UTC."""
        year_start = int(datetime(year, 1, 1, 9, 15, 0, tzinfo=timezone.utc).timestamp())
        year_end = int(datetime(year, 12, 31, 15, 30, 0, tzinfo=timezone.utc).timestamp())
        
        # Clip to buffer/config range
        if year == self.buffer_start_year and self.buffer_start_year != self.start_year:
            # For buffer year, only include from buffer start
            actual_start = self.buffer_start_unix
            actual_end = year_end
        elif year == self.start_year and year == self.end_year:
            actual_start = self.start_unix
            actual_end = self.end_unix
        elif year == self.start_year:
            actual_start = self.start_unix
            actual_end = year_end
        elif year == self.end_year:
            actual_start = year_start
            actual_end = self.end_unix
        else:
            actual_start = year_start
            actual_end = year_end
        
        ranges = []
        current = actual_start
        while current < actual_end:
            next_day = current + self.SECONDS_PER_DAY
            ranges.append((current, min(next_day, actual_end + 1)))
            current = next_day
        return ranges

    def _flush_buffer(self, buffer, rows, spot_dict, ti_data_col):
        """Flush buffer of options data."""
        df = pl.DataFrame(buffer)

        df = self.apply_expiry_filter(df)


        
        for row in df.iter_rows(named=True):
            ti = row["ti"] + 60
            ti_str = str(ti)
            if ti_str not in rows:
                rows[ti_str] = {}
            
            rows[ti_str][row["sym"]] = {
                k: row.get(k) for k in self.options_fields if row.get(k) is not None
            }
            
            if ti_str in spot_dict:
                for s_sym, s_data in spot_dict[ti_str].items():
                    rows[ti_str][s_sym] = s_data
        
        if len(rows) > 0:
            u, m, ok = self._upload_data_batch(ti_data_col, rows)
            with self.lock:
                if ok:
                    self.stats['uploaded'] += u
                    self.stats['modified'] += m
                else:
                    self.stats['failed_batches'] += 1
            rows.clear()

    def _pre_load_expiry(self, source_db_name: str, source_collection_name: str, dest_col: str):
        """
        Loads expiry mapping from source database via Orb API
        and dumps to destination database under the specified collection.
        Only loads once per migration run.
        """
        if self.expiry_loaded:
            logger.info(f"   Expiry data already loaded, skipping...")
            return
            
        try:
            logger.info(f"   Loading expiry data from {source_db_name}.{source_collection_name}...")
            data = self.api_client.find(db=source_db_name, collection=source_collection_name, query={}) # type: ignore
            
            if data:
                # Clear existing data in destination collection
                dest_collection = self.dest_client[self.dest_db_name][dest_col] # type: ignore
                dest_collection.delete_many({})
                
                # Insert new data
                dest_collection.insert_many(data, ordered=False)
                logger.info(f"   ✓ Loaded {len(data)} expiry records to {dest_col}")
                self.expiry_loaded = True
            else:
                logger.warning(f"   No expiry data found in {source_db_name}.{source_collection_name}")
                
        except Exception as e:
            logger.error(f"   Failed to load expiry data: {e}")
            raise

    def _process_options(self, source_db_name: str, spot_source_db_name: str, dest_col, ti_data_col, instrument: str, year: int):
        """Process Options Data using the Orb DAL."""


        ti_query = self.get_year_query(year)
        

        # 1. Fetch Spot Data for Enrichment via API (Sequential - prerequisite)
        spot_sym_regex = f"^{self.SYMBOL_MAPPING.get(instrument, instrument)}"


        spot_query = {"sym": {"$regex": spot_sym_regex}, "ti": ti_query}
   

        logger.info("   Fetching spot docs for enrichment via API...")
        spot_docs = []
        offset = 0
        
        try:
            # First check if collection exists
            try:
    
                count = self.api_client.count(spot_source_db_name, str(year), spot_query) # type: ignore
                logger.info(f"   Found {count} spot documents to fetch")
            except Exception as count_error:
                logger.warning(f"   Could not count spot documents for {spot_source_db_name}.{year}: {count_error}")
                # Continue anyway
            
            while True:
                try:
                    page_docs = self.api_client.find( # type: ignore
                        spot_source_db_name, str(year), spot_query, self.underlying_projection,
                        sort=[["ti", 1], ["sym", 1]],
                        limit=self.PAGE_SIZE, offset=offset
                    )
                    if not page_docs:
                        break
                    spot_docs.extend(page_docs)
                    offset += len(page_docs)
                    
                except Exception as find_error:
                    # Check if it's a collection not found error
                    if "collection" in str(find_error).lower() and "not found" in str(find_error).lower():
                        logger.info(f"   Collection {spot_source_db_name}.{year} not found, skipping spot data")
                        break
                    else:
                        raise
                        
        except Exception as e:
            logger.warning(f"   Error fetching spot data: {e}")
            # Don't raise, continue without spot data
        
        spot_dict = {}
        
        if spot_docs:
            logger.info(f"   Found {len(spot_docs)} spot documents via API")
            self._upload_spot_meta_batch(dest_col, spot_docs)
            spot_df = pl.DataFrame(spot_docs)
            for row in spot_df.iter_rows(named=True):
                ti_shifted = str(row["ti"] + 60)
                if ti_shifted not in spot_dict:
                    spot_dict[ti_shifted] = {}
                spot_dict[ti_shifted][row["sym"]] = {
                    k: row.get(k) for k in self.underlying_fields if row.get(k) is not None
                }
            logger.info(f"   ✓ Loaded {len(spot_docs)} spot data records for enrichment")

        # 2. Options Data via Parallel Daily Time-Range Calls
        opt_query = {"sym": {"$regex": f"^{instrument}"}} 
        daily_ranges = self._generate_daily_ranges(year)
        
        logger.info(f"   Processing {len(daily_ranges)} days in parallel...")
        
        with tqdm(total=len(daily_ranges), desc=f"Migrating Options {instrument}-{year}", leave=False) as pbar:
            with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
                futures = {
                    executor.submit(
                        self._fetch_and_process_time_range,
                        source_db_name, year, opt_query, self.options_projection, 
                        start, end, dest_col, ti_data_col, spot_dict, False
                    ): (start, end) for start, end in daily_ranges
                }
                
                for future in as_completed(futures):
                    count = future.result()
                    with self.lock:
                        self.stats['processed'] += count
                    pbar.update(1)

    def _process_spot(self, source_db_name: str, dest_col, ti_data_col, instrument: str, year: int):
        """Process spot instrument data (stock/index) using the Orb DAL."""
        query = {"sym": {"$regex": f"^{instrument}"}}
        daily_ranges = self._generate_daily_ranges(year)
        
        logger.info(f"   Processing {len(daily_ranges)} days in parallel...")
        
        with tqdm(total=len(daily_ranges), desc=f"Migrating Spot {instrument}-{year}", leave=False) as pbar:
             with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
                futures = {
                    executor.submit(
                        self._fetch_and_process_time_range,
                        source_db_name, year, query, self.underlying_projection,
                        start, end, dest_col, ti_data_col, None, True
                    ): (start, end) for start, end in daily_ranges
                }

                for future in as_completed(futures):
                    count = future.result()
                    with self.lock:
                        self.stats['processed'] += count
                    pbar.update(1)

    def _fetch_and_process_spot_page_wrapper(self, db, year, query, proj, offset, dest_col, ti_data_col):
        """Wrapper to handle spot metadata + timeseries upload in parallel."""
        try:
            page_docs = self.api_client.find(db, str(year), query, proj, sort=[["ti", 1], ["sym", 1]], limit=self.PAGE_SIZE, offset=offset) # type: ignore
            if not page_docs: return 0
            
            # 1. Upload Metadata
            self._upload_spot_meta_batch(dest_col, page_docs)
            
            # 2. Process & Upload Time Series
            rows = {}
            for doc in page_docs:
                ti = doc.get("ti")
                if not ti: continue
                ti_shifted = str(ti + 60)
                sym = doc.get("sym")
                if ti_shifted not in rows:
                    rows[ti_shifted] = {}
                rows[ti_shifted][sym] = {
                    k: doc.get(k) for k in self.underlying_fields if doc.get(k) is not None
                }
            
            if rows:
                u, m, ok = self._upload_data_batch(ti_data_col, rows)
                with self.lock:
                    if ok:
                        self.stats['uploaded'] += u
                        self.stats['modified'] += m
                    else:
                        self.stats['failed_batches'] += 1
            
            return len(page_docs)
        except Exception as e:
            logger.error(f"Error in spot worker: {e}")
            with self.lock:
                self.stats['failed_batches'] += 1
            return 0


    def run(self):
        """Main execution flow."""
        overall_start = time.time()
        
        try:
            self.configure_databases()
            self.connect()
            
            total_batches = len(self.global_batches)
            logger.info(f"\n{'=' * 60}")
            logger.info(f"▶ STARTING GLOBAL MIGRATION")
            logger.info(f"  Total batches: {total_batches}")
            logger.info(f"  Date range: {self.buffer_start_dt.strftime('%d-%m-%Y')} 09:15 to {self.end_dt.strftime('%d-%m-%Y')} 15:30")
            logger.info(f"  (Includes {self.buffer_months} month buffer before {self.start_dt.strftime('%d-%m-%Y')})")
            logger.info(f"{'=' * 60}")
            
            for batch_info in self.global_batches:
                batch_num = batch_info['batch_num']
                db_groups = batch_info['db_groups']
                all_instruments = batch_info['all_instruments']
                
                ti_col_name = schema.get_data_collection_name(batch_num)
                ti_col = self.dest_db[ti_col_name] # type: ignore
                dest_col = self.data_instrument_collection
                
                # Register Metadata
                self.batches_collection.update_one( # type: ignore
                    {"batch_name": ti_col_name},
                    {"$set": {
                        "batch_id": batch_num,
                        "instruments": all_instruments,
                        "updated_at": datetime.now(timezone.utc),
                        "count": len(all_instruments),
                        "date_range": {
                            "buffer_start": self.buffer_start_dt,
                            "config_start": self.start_dt,
                            "config_end": self.end_dt
                        }
                    }},
                    upsert=True
                )
                
                logger.info(f"\n{'=' * 60}")
                logger.info(f"→ BATCH {batch_num}/{total_batches}")
                logger.info(f"  Collections: {schema.DATA_INSTRUMENT_COLLECTION}, {ti_col_name}")
                logger.info(f"  Total instruments: {len(all_instruments)}")
                logger.info(f"  Processing years: {self.all_collection_years}")
                logger.info(f"{'=' * 60}")
                
                for db_name, info in db_groups.items():
                    instruments = info['instruments']
                    type = info['is_option']
                    
                    logger.info(f"\n  → Processing {db_name}: {len(instruments)} instruments")
                    
                    spot_db_name = None
                    if type == "options":

                        spot_db_name = self.underlying_options_mapping.get(db_name)
                        if not spot_db_name:
                            logger.warning(f"No underlying DB mapping found for '{db_name}' in underlying_options_mapping config. Skipping spot enrichment.")
                                        
                    for year in self.all_collection_years:
                        logger.info(f"\n    → Year: {year}")
                        
                        for inst in instruments:
                            logger.info(f"      • Processing: {inst}")
                            
                            if type == "options":
                                self._pre_load_expiry('FNO_Expiry', 'Data', 'FNO_Expiry')
                                self._process_options(db_name, spot_db_name, dest_col, ti_col, inst, year) # type: ignore
                            else:
                                if type == "future":
                                    inst = inst[:-2]
                                self._process_spot(db_name, dest_col, ti_col, inst, year)

        finally:
            overall_end = time.time()
            total_time = overall_end - overall_start
            
            self.disconnect()
            logger.info(f"\n{'=' * 60}")
            logger.info("✓ DATA MIGRATION COMPLETED!")
            logger.info(f"{'=' * 60}")
            logger.info(f"⏱ Total time: {total_time:.2f} seconds ({total_time / 60:.2f} minutes)")
            logger.info(f"Documents processed: {self.stats['processed']:,}")
            logger.info(f"New documents created: {self.stats['uploaded']:,}")
            logger.info(f"Existing documents modified: {self.stats['modified']:,}")
            logger.info(f"[X] Failed batches: {self.stats['failed_batches']}")
            logger.info(f"Date range with buffer: {self.buffer_start_dt.strftime('%d-%m-%Y')} 09:15 to {self.end_dt.strftime('%d-%m-%Y')} 15:30")
            logger.info(f"{'=' * 60}")
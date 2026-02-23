import os
import yaml
import sys
import logging
from dotenv import load_dotenv # type: ignore
from pathlib import Path
from typing import Dict, Any
# Add project root to path
project_root = Path(__file__).resolve().parent.parent
sys.path.append(str(project_root))

from system.ingestion.migrator import MongoDBDataMigrator


def _load_yaml(path: str) -> Dict[str, Any]:
    """Loads a YAML file from the given path."""
    with open(path, 'r') as f:
        return yaml.safe_load(f)


def main():
    # Load Environment Variables
    load_dotenv(project_root / ".env")
    
    dest_uri = os.getenv("DEST_DB_URI")
    orb_api_url = os.getenv("ORB_API_URL")
    orb_client_id = os.getenv("ORB_CLIENT_ID")
    orb_client_secret = os.getenv("ORB_CLIENT_SECRET")
    
    if not dest_uri:
        print("[X] Error: DEST_DB_URI must be set in .env")
        sys.exit(1)

    if not all([orb_api_url, orb_client_id, orb_client_secret]):
        print("[X] Error: ORB_API_URL, ORB_CLIENT_ID, and ORB_CLIENT_SECRET must be set in .env")
        sys.exit(1)

    # Load Configuration

    
    config_path = project_root / "configs" / "migration_config.yml"
    simulation_config_path = project_root / "simulation_config.yml"  # Temporary override for testing
    config_dir = os.path.dirname(os.path.abspath(simulation_config_path))

    
    config = _load_yaml(config_path)
    simulation_config = _load_yaml(simulation_config_path)


    try:
        with open(simulation_config_path, "r") as f:
            simulation_config = yaml.safe_load(f)
    except Exception as e:
        print(f"[X] Error loading config: {e}")
        sys.exit(1)

    index_options_filled = []
    stocks = []
    index = []
    stock_options = []
    
    for rel_strat_path in simulation_config['strategy_configs']:
        strat_config_path = os.path.join(config_dir, rel_strat_path)
        strat_config =  _load_yaml(strat_config_path)
        instruments_cfg = strat_config.get('instruments', {})
        config['index_options_filled'].extend(instruments_cfg.get("index_options_filled", []))
        config['stocks'].extend(instruments_cfg.get("stocks", []))
        config['index'].extend(instruments_cfg.get("index", []))
        config['stock_options'].extend(instruments_cfg.get("stock_options", []))
            

    print(f"Index Options Filled: {index_options_filled}"
          f"\nStocks: {stocks}"
          f"\nIndex: {index}"
          f"\nStock Options: {stock_options}")
    

    # Initialize and Run Migrator
    try:
        print(f"[--] Starting Migration Service via Orb DAL")
        migrator = MongoDBDataMigrator(
            config, 
            dest_uri, 
            orb_api_url, # type: ignore
            orb_client_id, # type: ignore
            orb_client_secret # type: ignore
        )
        migrator.run()
    except KeyboardInterrupt:
        print("\n [^] Interrupted by user")
    except Exception as e:
        logging.exception("Fatal error during migration")
        sys.exit(1)

if __name__ == "__main__":
    main()

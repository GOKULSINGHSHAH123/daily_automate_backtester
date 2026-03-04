import os
import yaml
import sys
import logging
from dotenv import load_dotenv  # type: ignore
from pathlib import Path
from typing import Dict, Any
from datetime import datetime

# Add project root to path
project_root = Path(__file__).resolve().parent.parent
sys.path.append(str(project_root))

from system.ingestion.migrator import MongoDBDataMigrator


def _load_yaml(path: str) -> Dict[str, Any]:
    """Loads a YAML file from the given path."""
    with open(path, 'r') as f:
        return yaml.safe_load(f)


def normalize_index_names(index_list):
    """Normalize index names like NIFTY 50 -> NIFTY."""
    mapping = {
        "NIFTY 50": "NIFTY",
        "NIFTY BANK": "BANKNIFTY"
    }

    normalized = [mapping.get(value, value) for value in index_list]

    # Remove duplicates while keeping order
    return list(dict.fromkeys(normalized))


def main():
    # ─────────────────────────────────────────────
    # Load Environment Variables
    # ─────────────────────────────────────────────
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

    # ─────────────────────────────────────────────
    # Load Configuration
    # ─────────────────────────────────────────────
    config_path = project_root / "configs" / "migration_config.yml"
    simulation_config_path = project_root / "simulation_config.yml"
    config_dir = os.path.dirname(os.path.abspath(simulation_config_path))

    try:
        config = _load_yaml(config_path)
        simulation_config = _load_yaml(simulation_config_path)
    except Exception as e:
        print(f"[X] Error loading config: {e}")
        sys.exit(1)

    # Ensure required keys exist
    config.setdefault("gokul_index_options", [])
    config.setdefault("gokul_stocks", [])
    config.setdefault("gokul_index", [])
    config.setdefault("gokul_stock_options", [])

    # ─────────────────────────────────────────────
    # Load Strategy Configs and Extend Lists
    # ─────────────────────────────────────────────
    for rel_strat_path in simulation_config.get('strategy_configs', []):
        strat_config_path = os.path.join(config_dir, rel_strat_path)
        strat_config = _load_yaml(strat_config_path)

        instruments_cfg = strat_config.get('instruments', {})

        config['gokul_index_options'].extend(instruments_cfg.get("index_options", []))
        config['gokul_stocks'].extend(instruments_cfg.get("stocks", []))
        config['gokul_index'].extend(instruments_cfg.get("index", []))
        config['gokul_stock_options'].extend(instruments_cfg.get("stock_options", []))

    # ─────────────────────────────────────────────
    # Normalize Index Names
    # ─────────────────────────────────────────────
    config['gokul_index_options'] = normalize_index_names(
        config['gokul_index_options']
    )

    # Optional: Remove duplicates in other lists too
    config['gokul_stocks'] = list(dict.fromkeys(config['gokul_stocks']))
    config['gokul_index'] = list(dict.fromkeys(config['gokul_index']))
    config['gokul_stock_options'] = list(dict.fromkeys(config['gokul_stock_options']))

    # ─────────────────────────────────────────────
    # Print Final Config
    # ─────────────────────────────────────────────
    print(
        f"\nIndex Options Filled: {config['gokul_index_options']}"
        f"\nStocks: {config['gokul_stocks']}"
        f"\nIndex: {config['gokul_index']}"
        f"\nStock Options: {config['gokul_stock_options']}"
    )

    # ─────────────────────────────────────────────
    # Update Dates to Today
    # ─────────────────────────────────────────────
    today_str = datetime.now().strftime("%d-%m-%Y")
    config['starting_date'] = today_str
    config['ending_date'] = today_str



    # ─────────────────────────────────────────────
    # Initialize and Run Migrator
    # ─────────────────────────────────────────────
    try:
        print("\n[--] Starting Migration Service via Orb DAL")
        migrator = MongoDBDataMigrator(
            config,
            dest_uri,
            orb_api_url,
            orb_client_id,
            orb_client_secret
        )
        migrator.run()

    except KeyboardInterrupt:
        print("\n[^] Interrupted by user")

    except Exception:
        logging.exception("Fatal error during migration")
        sys.exit(1)


if __name__ == "__main__":
    main()
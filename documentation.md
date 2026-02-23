# Strategy State Management — Architecture Documentation

## Overview

This document describes how **strategy state** and **open position state** are persisted across runs using MongoDB. The system ensures that when a strategy restarts, it resumes from exactly where it left off — including parameter state, internal variables, and all open trades.

---

## 1. Strategy State Management

### 1.1 The Problem: Ephemeral Initialization

Without persistence, every time the strategy initializes, all variables are reset to their defaults:

```python
class NiftyOptionsStrategyFast(BaseStrategyFast):
    def __init__(self, strategy_id: str, config: dict):
        self.quantity = self.config.get('quantity', 75)
        self.stop_loss_pct = self.config.get('stop_loss_pct', 0.3)
        self.max_pe_count = self.config.get('max_pe_count', 5)
        self.max_ce_count = self.config.get('max_ce_count', 3)
        self.regime = None            # Always None on restart
        self.last_processed_ts = -1   # Always -1 on restart
```

This means state like `regime` (which might have been set to `"bullish"` during the last run) and `last_processed_ts` (the last bar processed) are lost. The strategy would reprocess old data and lose context.

---

### 1.2 The Solution: Parent Constructor with DB Load

By calling `super().__init__()` **after** defining the defaults, the parent class can detect previously saved state in MongoDB and override the defaults:

```python
class NiftyOptionsStrategyFast(BaseStrategyFast):
    def __init__(self, strategy_id: str, config: dict):
        # Step 1: Set defaults first
        self.quantity = self.config.get('quantity', 75)
        self.stop_loss_pct = self.config.get('stop_loss_pct', 0.3)
        self.max_pe_count = self.config.get('max_pe_count', 5)
        self.max_ce_count = self.config.get('max_ce_count', 3)
        self.regime = None
        self.last_processed_ts = -1

        # Step 2: Call parent — this triggers DB load and overrides defaults
        super().__init__(strategy_id, config)
```

> **Why this order matters:** The defaults must exist on the object *before* the parent constructor runs. The parent uses `get_state_attribute()` to discover which attributes to load — it reads the attribute names that are already defined on the child instance.

---

### 1.3 Parent Constructor Initialization Sequence

The parent class (`BaseStrategyFast`) runs a structured initialization sequence:

```python
class BaseStrategyFast:
    def __init__(self, strategy_id: str, config: dict):
        super().__init__(strategy_id, config)
        self._initialize()

    def _initialize(self):
        """Initialization sequence — can be overridden by child classes."""
        self._setup_state_defaults()    # Ensure base-level defaults exist
        self._load_state_from_db()      # Load & override with persisted state
```

#### Step-by-step flow:

| Step | Method | What it does |
|------|--------|--------------|
| 1 | `_setup_state_defaults()` | Sets up any base-class default attributes |
| 2 | `_load_state_from_db()` | Queries MongoDB `status_manager` collection for this `strategy_id`; if a document is found, it reads each persisted field using `get_state_attribute()` and sets it on `self` |

---

### 1.4 MongoDB Schema — `status_manager` Collection

Each strategy has one document in the `status_manager` collection:

```json
{
  "_id": "699320db8c6174e162bc489f",
  "strategy_id": "NIFTY_RSI_OPT_FAST_001",
  "last_processed_ts": 1704275940,
  "max_ce_count": 3,
  "max_pe_count": 3,
  "quantity": 75,
  "regime": "None",
  "stop_loss_pct": 0.3
}
```

**Field descriptions:**

| Field | Type | Description |
|-------|------|-------------|
| `strategy_id` | string | Unique identifier for the strategy instance |
| `last_processed_ts` | int (unix ts) | Timestamp of the last bar processed — prevents reprocessing |
| `quantity` | int | Lot size / quantity override |
| `stop_loss_pct` | float | Stop-loss threshold percentage |
| `max_pe_count` | int | Maximum allowed open PE positions |
| `max_ce_count` | int | Maximum allowed open CE positions |
| `regime` | string | Market regime detected (e.g., `"bullish"`, `"bearish"`, `"None"`) |

---

### 1.5 Saving State at End of Collection

After the full data collection (batch) is processed, the final strategy state is persisted back to MongoDB:

```python
# Called at end of each collection/batch
upload_state_to_db()
```

This ensures the next run starts from the latest known state, not from defaults.

---

## 2. Open Position State Management

### 2.1 The Problem

Open trades (positions currently held) must survive restarts. Without persistence, a restart would cause the strategy to "forget" it has open positions, leading to duplicate entries or missed exits.

---

### 2.2 Portfolio Initialization — Loading Open Positions

When the `Portfolio` object initializes, it connects to MongoDB and loads any previously saved open positions:

```python
class Portfolio:
    def __init__(self, ...):
        ...
        self._initialize_mongodb()
        self._load_open_positions_from_db()
```

The load function queries all documents in the `open_positions` collection and restores them into the portfolio's internal `open_traces_list`:

```python
def _load_open_positions_from_db(self):
    """
    Load all open positions from MongoDB and restore them to the portfolio.
    Enables resuming from a previous state with existing open trades.
    """
    if self._open_positions_collection is None:
        logger.warning("MongoDB not initialized, skipping open positions load")
        return

    open_positions_docs = list(self._open_positions_collection.find({}))
    # Restore each position into the portfolio's internal state
    ...
```

---

### 2.3 Saving Open Positions at End of Collection

At the end of each processed collection (batch), the current open positions are saved to MongoDB. The process:

1. **Deletes** all previously stored open position documents (stale state)
2. **Inserts** the current open positions (fresh state)

```python
# At the end of each collection
logger.info("[COLLECTION] Saving open positions to MongoDB...")
portfolio.save_all_open_positions_to_db()
```

This guarantees MongoDB always reflects the **actual current state** of open positions after each batch.

---

## 3. End-to-End State Flow Diagram

```
STARTUP
  │
  ├─ Child __init__() sets defaults
  │     quantity = 75, regime = None, last_processed_ts = -1, ...
  │
  ├─ super().__init__() called
  │     └─ _initialize()
  │           ├─ _setup_state_defaults()
  │           └─ _load_state_from_db()
  │                 └─ MongoDB status_manager → override defaults with saved state
  │
  ├─ Portfolio.__init__()
  │     ├─ _initialize_mongodb()
  │     └─ _load_open_positions_from_db()
  │           └─ MongoDB open_positions → restore open trades
  │
PROCESSING (each bar/tick)
  │
  ├─ Strategy runs on new data
  ├─ State mutates: regime, last_processed_ts, pe/ce counts, etc.
  └─ New trades open/close → portfolio updates open_traces_list
  │
END OF COLLECTION (batch complete)
  │
  ├─ upload_state_to_db()
  │     └─ Writes strategy state → MongoDB status_manager
  │
  └─ portfolio.save_all_open_positions_to_db()
        └─ Clears old open positions → Writes current open positions → MongoDB
```

---

## 4. Key Design Decisions

**Defaults before `super().__init__()`:** Child class must define all stateful attributes before calling the parent constructor, so the parent's `get_state_attribute()` can discover and override them.

**Single document per strategy:** The `status_manager` collection uses `strategy_id` as the logical key — one document per strategy instance — making lookups simple and atomic.

**Full replace on save:** Open positions are fully replaced (delete + insert) at the end of each collection rather than using partial updates. This avoids stale state from partially-closed positions.

**Graceful fallback:** If MongoDB is unavailable at startup, the strategy falls back to defaults and logs a warning rather than crashing — allowing dry-run or offline testing.

---

## 5. Summary

| Component | Persisted In | Loaded At | Saved At |
|-----------|-------------|-----------|----------|
| Strategy parameters & internal state | `status_manager` collection | Strategy `__init__` (via `_load_state_from_db`) | End of each collection (`upload_state_to_db`) |
| Open positions / trades | `open_positions` collection | Portfolio `__init__` (via `_load_open_positions_from_db`) | End of each collection (`save_all_open_positions_to_db`) |
"""
Base Strategy class (v6) - with automatic state override from DB
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Dict, Any, List, Union, Callable
from collections import defaultdict
import logging
import polars as pl # type: ignore
from pymongo import MongoClient
from system.interfaces import Position, IPortfolio

@dataclass
class Signal:
    strategy_id: str
    symbol: str
    action: str  # BUY, SELL, EXIT
    timestamp: datetime
    quantity: int
    metadata: Dict[str, Any]
    trade_id_to_close: Optional[str] = None


class BaseStrategy(ABC):
    def __init__(self, strategy_id: str, config: dict):
        self.strategy_id = strategy_id
        self.config = config
        self.state = defaultdict(dict)

        self.logger_factory: Optional[Callable[[str], logging.Logger]] = None

    def set_logger_factory(self, factory: Callable[[str], logging.Logger]):
        """Injects the logger factory for dynamic logging (strategy or symbol scoped)."""
        self.logger_factory = factory

    def log(self, message: str, symbol: Optional[str] = None, level: str = "INFO"):
        """
        Logs a message to the strategy-specific or symbol-specific log file.
        If symbol is provided, writes only to {symbol}_{strategy_id}.log.
        If symbol is None, writes to {strategy_id}.log.
        """
        if self.logger_factory:
            # Determine logger name based on whether symbol is provided
            # Symbol-scoped logs now include strategy_id for better isolation
            logger_name = f"{symbol}_{self.strategy_id}" if symbol else self.strategy_id
            logger = self.logger_factory(logger_name)
            
            # Prepend strategy ID for clarity
            formatted_message = f"[{self.strategy_id}] {message}"
            
            if level.upper() == "ERROR":
                logger.error(formatted_message)
            elif level.upper() == "WARNING":
                logger.warning(formatted_message)
            elif level.upper() == "DEBUG":
                logger.debug(formatted_message)
            else:
                logger.info(formatted_message)

    def set_portfolio(self, portfolio: IPortfolio):
        """Injects the portfolio instance for internal helper access."""
        self.portfolio = portfolio

    def get_positions(self, symbol: Optional[str] = None) -> List[Position]:
        """
        Get active positions for this strategy.
        If symbol is provided, returns positions for that symbol.
        If symbol is None, returns all active positions for the strategy.
        """
        if not hasattr(self, 'portfolio'):
             raise RuntimeError("Portfolio not injected into strategy.")
        return self.portfolio.get_active_positions(self.strategy_id, symbol)

    def get_positions_df(self, symbol: Optional[str] = None) -> Optional[pl.DataFrame]:
        """Get DataFrame view of open positions."""
        if not hasattr(self, 'portfolio'):
             raise RuntimeError("Portfolio not injected into strategy.")
        return self.portfolio.get_active_positions_df(self.strategy_id, symbol)

    def get_closed_positions(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Get closed positions for this strategy.
        If symbol is provided, returns closed positions for that symbol.
        """
        if not hasattr(self, 'portfolio'):
             raise RuntimeError("Portfolio not injected into strategy.")
        return self.portfolio.get_closed_positions(self.strategy_id, symbol)

    def get_closed_positions_df(self, symbol: Optional[str] = None) -> Optional[pl.DataFrame]:
        """
        Get DataFrame view of closed positions for this strategy.
        """
        if not hasattr(self, 'portfolio'):
             raise RuntimeError("Portfolio not injected into strategy.")
        return self.portfolio.get_closed_positions_df(self.strategy_id, symbol)

    @staticmethod
    def get_data_transform(df: pl.DataFrame, timeframe: str) -> pl.DataFrame:
        """
        Pure function to transform raw OHLCV data.
        Must be static to ensure multiprocessing compatibility.
        Strategies should override this to add indicators.
        """
        return df

    @staticmethod
    def get_global_transform(data_map: Dict[str, Dict[str, pl.DataFrame]]) -> Dict[str, Dict[str, pl.DataFrame]]:
        """
        Optional global hook.
        Receives the full dictionary of loaded DataFrames for the current batch.
        Format: { "SYMBOL": { "1m": df, "5m": df } }
        Returns: Modified dictionary (can include new synthetic symbols).
        
        Use this for multi-asset calculations (spreads, correlations) 
        that require visibility of the entire batch.
        """
        return data_map

    def create_signal(
        self,
        symbol: str,
        action: str,
        quantity: int,
        timestamp: datetime,
        reason: str,
        price: float,
        custom_metadata: Optional[Dict[str, Any]] = None,
        trade_id_to_close: Optional[str] = None
    ) -> Signal:
        """Factory method to create a new signal."""
        final_metadata = {"reason": reason, "trigger_price": price}
        if custom_metadata:
            final_metadata.update(custom_metadata)

        return Signal(
            strategy_id=self.strategy_id,
            symbol=symbol,
            action=action,
            timestamp=timestamp,
            quantity=quantity,
            metadata=final_metadata,
            trade_id_to_close=trade_id_to_close,
        )

    @abstractmethod
    def on_trigger(self, data: dict, execution_data: dict) -> Optional[Union[Signal, List[Signal]]]:
        """
        Processes a single data point for a specific symbol.
        
        Args:
            data (dict): The candle/tick data for the symbol.
            execution_data (dict): The pre-resolved execution map for the current tick.
                                 Format: { symbol: {c: price, ...} }
        """
        pass

class BaseStrategyFast(BaseStrategy):
    """
    Fast strategy base with automatic state management from MongoDB.
    
    Child classes only need to:
    1. Define instance attributes they want persisted (e.g., self.regime, self.max_pe_count)
    2. Override _get_state_attributes() to specify which attributes to persist
    3. States are automatically loaded from DB and saved back
    """

    def __init__(self, strategy_id: str, config: dict):
        super().__init__(strategy_id, config)
        
        # Initialize DB connection
        self.client = MongoClient('mongodb://admin:mudraksh123@101.53.132.105:27017/')
        self.db = self.client["status_manager"]
        self.state_collection = self.db["prev_state"]

        # Run initialization sequence
        self._initialize()

    def _initialize(self):
        """Initialization sequence - can be overridden by child classes."""
        self._setup_state_defaults()
        self._load_state_from_db()

    def _setup_state_defaults(self):
        """
        Override this method in child classes to set default values for state attributes.
        This is called BEFORE loading from DB, so DB values will override these defaults.
        """
        pass

    def _get_state_attributes(self) -> List[str]:
        excluded_attrs = {
            'config', 'state', 'portfolio', 'logger_factory', 
            'client', 'db', 'state_collection', 'strategy_id'
        }

        return [
            attr for attr in self.__dict__.keys()
            if not attr.startswith('_')
            and attr not in excluded_attrs
        ]


    def _load_state_from_db(self):
        """
        Automatically loads state from DB and overrides instance attributes.
        Uses _get_state_attributes() to determine which attributes to load.
        """
        state_doc = self.state_collection.find_one(
            {"strategy_id": self.strategy_id}
        )
        
        if state_doc:
            state_attrs = self._get_state_attributes()

            # Override instance attributes with DB values
            for attr_name in state_attrs:
                if attr_name in state_doc:
                    setattr(self, attr_name, state_doc[attr_name])
                    self.log(f"Loaded state from DB: {attr_name} = {state_doc[attr_name]}", level="INFO")
            
            self.log(f"State loaded successfully from DB for strategy {self.strategy_id}", level="INFO")
        else:
            self.log(f"No previous state found in DB for strategy {self.strategy_id}, using defaults", level="INFO")

    def save_state_to_db(self):
        """
        Saves current state to DB.
        Automatically collects values from instance attributes specified in _get_state_attributes().
        """
        state_attrs = self._get_state_attributes()
        
        # Build state document from current instance attributes
        state_doc = {"strategy_id": self.strategy_id}
        
        for attr_name in state_attrs:
            if hasattr(self, attr_name):
                state_doc[attr_name] = getattr(self, attr_name)
        
        # Upsert to DB
        self.state_collection.update_one(
            {"strategy_id": self.strategy_id},
            {"$set": state_doc},
            upsert=True
        )
        
        self.log(f"State saved to DB: {state_doc}", level="DEBUG")

    @abstractmethod
    def on_packet(self, packet: dict, execution_data: dict) -> List[Signal]:
        """
        Receives the raw nested packet from the DataProvider.
        Structure:
        {
            "timestamp": int,
            "timeframe": str,
            "current_data": { "BTC": {...}, "ETH": {...} }
        }
        
        Args:
            packet (dict): The market data packet.
            execution_data (dict): The pre-resolved execution map for the current tick.
                                 Format: { symbol: {c: price, ...} }
        """
        pass

    def on_trigger(self, data: dict, execution_data: dict) -> Optional[Union[Signal, List[Signal]]]:
        """Not used in Fast mode, but required by ABC."""
        return None
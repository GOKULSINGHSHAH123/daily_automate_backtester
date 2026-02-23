"""
Template for BaseStrategy implementations.
Standard strategies process one symbol at a time.
"""

import polars as pl # type: ignore
from datetime import datetime
from typing import List, Optional, Union, Dict
from system.strategy import BaseStrategy, Signal
from system.interfaces import IPortfolio, Position

class MyCustomStrategy(BaseStrategy):
    """
    A template for a standard strategy that processes one symbol at a time.
    Best for: Trend Following, Indicator-based logic, Multi-Timeframe analysis.
    """
    
    def __init__(self, strategy_id: str, config: dict):
        super().__init__(strategy_id, config)
        # Parse configuration parameters from the YAML config
        self.param_a = config.get("param_a", 14)

    @staticmethod
    def get_data_transform(df: pl.DataFrame, timeframe: str) -> pl.DataFrame:
        """
        Pre-compute indicators here using Polars for high performance.
        This runs ONCE per symbol during initialization in parallel.
        """
        # Example: Calculate a Simple Moving Average (SMA) using Polars
        # return df.with_columns(
        #     pl.col("c").rolling_mean(window_size=20).alias("sma_20")
        # )
        return df

    def on_trigger(self, data: dict, execution_data: dict) -> Optional[Union[Signal, List[Signal]]]:
        """
        Called for EACH symbol in EACH active timeframe candle.
        
        Note: The system automatically unpacks the multi-timeframe packet and calls this method 
        sequentially for every symbol update. You receive a flat dictionary.
        
        Args:
            data (dict): The candle data for this specific symbol (o, h, l, c, v, ...).
            execution_data (dict): Pre-resolved execution map for the current tick.
                                 Format: { symbol: {c: price, ...} }

        Returns:
            Optional[Union[Signal, List[Signal]]]: One or more trade signals, or None.
        """

        symbol = data.get("symbol", "")
        close_price = data.get("c")
        timestamp = datetime.fromtimestamp(data.get("timestamp")) # Assuming 'timestamp' is provided
        
        # BEST PRACTICE: Use self.get_positions() instead of self.portfolio directly.
        # This ensures strategy-level abstraction and allows the framework to handle state caching.
        open_positions = self.get_positions(symbol)

        # 1. Check Entry Conditions
        if not open_positions:
            # Example Logic:
            # if close_price > data.get('sma_20'):
            #     self.log(f"Entry signal for {symbol} at {close_price}")
            #     return self.create_signal(
            #         symbol=symbol,
            #         action="BUY",
            #         quantity=10,
            #         timestamp=timestamp,
            #         reason="SMA_CROSSOVER",
            #         price=close_price
            #     )
            pass

        # 2. Check Exit Conditions
        else:
            # Handle multiple positions if necessary
            for pos in open_positions:
                
                # Use pos.direction for clearer intent (LONG/SHORT)
                if pos.direction == "LONG":
                    # if close_price < data.get('sma_20'):
                    #     return self.create_signal(
                    #         symbol=symbol,
                    #         action="EXIT",
                    #         quantity=pos.quantity,
                    #         timestamp=timestamp,
                    #         reason="TREND_REVERSAL",
                    #         price=close_price,
                    #         trade_id_to_close=pos.trade_id
                    #     )
                    pass
            
        return None
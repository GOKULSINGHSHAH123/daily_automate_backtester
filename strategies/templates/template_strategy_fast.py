"""
Template for BaseStrategyFast implementations.
Fast strategies receive the raw data packet for ALL symbols at once.
"""

import polars as pl # type: ignore
from datetime import datetime
from typing import List, Dict, Any
from system.strategy import BaseStrategyFast, Signal
from system.interfaces import IPortfolio, Position

class MyFastStrategy(BaseStrategyFast):
    """
    A template for a High-Performance strategy.
    Best for: Arbitrage, HFT, Options/Derivatives, Grid Trading.
    
    'Fast' strategies receive the raw data packet for ALL symbols at a specific timestamp.
    This allows you to loop through symbols yourself, which is significantly faster 
    than the framework calling 'on_trigger' for every single symbol.
    """
    
    def __init__(self, strategy_id: str, config: dict):
        super().__init__(strategy_id, config)
        self.quantity = config.get("quantity", 100)

    @staticmethod
    def get_data_transform(df: pl.DataFrame, timeframe: str) -> pl.DataFrame:
        """
        Pre-compute indicators here using Polars.
        This runs ONCE at startup in parallel processes.
        """
        # Example: Calculate EMA
        # return df.with_columns(
        #     pl.col("c").ewm_mean(span=20).alias("ema_20")
        # )
        return df

    def on_packet(self, packet: dict, execution_data: dict) -> List[Signal]:
        """
        Called once per timestamp with data for ALL symbols across ALL timeframes.

        Args:
            packet (dict): Contains the current market snapshot.
                Structure:
                {
                    "timestamp": 1704099000,
                    "1m": {
                        "current_data": {
                            "NIFTY 50": {"o": 21000, "h": 21050, "l": 20950, "c": 21025, ...},
                            ...
                        }
                    },
                    "5m": {
                        "current_data": { ... }
                    }
                }
            execution_data (dict): Pre-resolved execution map for the current tick.
                                 Format: { symbol: {c: price, ...} }

        Returns:
            List[Signal]: A list of signals generated for this timestamp.
        """
        signals = []
        
        timestamp_int = packet["timestamp"]
        timestamp_dt = datetime.fromtimestamp(timestamp_int)
        
        # BEST PRACTICE: Retrieve all active positions once per packet.
        # Using self.get_positions() instead of direct portfolio access.
        all_positions = self.get_positions()
        
        # --- Efficiently Loop Through Market Data ---
        # You can iterate through all timeframes or pick specific ones
        
        # Example 1: Iterate all timeframes
        for timeframe, content in packet.items():
            if timeframe == 'timestamp': continue
            
            current_data = content.get('current_data', {})
            
            for symbol, candle in current_data.items():
                # 1. Access Indicators (pre-calculated in get_data_transform)
                # close_price = candle.get("c")
                
                # 2. Logic Example
                # if some_logic:
                #     self.log(f"Fast Signal for {symbol} on {timeframe}", level="INFO")
                #     signals.append(self.create_signal(
                #         symbol=symbol,
                #         action="BUY",
                #         quantity=self.quantity,
                #         timestamp=timestamp_dt,
                #         reason="FAST_ENTRY",
                #         price=candle["c"]
                #     ))
                pass

        # Example 2: Target specific timeframe
        # tf_1m = packet.get('1m', {}).get('current_data', {})
        # if 'NIFTY 50' in tf_1m:
        #     ... logic ...
            
        return signals
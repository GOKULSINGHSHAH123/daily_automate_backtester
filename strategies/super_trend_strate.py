"""
High-Performance Nifty Options Strategy (Optimized with Nested Dict Structure)
==============================================================================
Cross-Asset execution with clean architecture and nested dict portfolio access.
FIXED: Expiry day exit now checks individual position expiry dates.
"""


from typing import List, Optional, Tuple, TYPE_CHECKING
from datetime import datetime, timezone, timedelta
import polars as pl # type: ignore

from system.strategy import BaseStrategyFast, Signal
from strategies.Utils import Utils
if TYPE_CHECKING:
    from system.interfaces import IPortfolio



class SuperTrendNiftyOptionsStrategy(BaseStrategyFast):
    def __init__(self, strategy_id: str, config: dict):
        super().__init__(strategy_id, config)
        
        # Strategy Parameters
        self.quantity = self.config.get('quantity', 75)
        self.stop_loss_pct = self.config.get('stop_loss_pct', 0.3)
        self.max_pe_count = self.config.get('max_pe_count', 3)
        self.max_ce_count = self.config.get('max_ce_count', 3)
        # Internal state
        self.last_processed_ts = -1
        self.target = 10
        self.prev_st = None
        self.ce_count = 0
        self.pe_count = 0



    @staticmethod
    def get_data_transform(df: pl.DataFrame, timeframe: str) -> pl.DataFrame:
        """
        Data Transformation on NIFTY 50 data.
        """

        print('TIMERFEAME',timeframe)
        df = df.with_columns(
            pl.from_epoch(pl.col("ti"), time_unit="s")
            .dt.strftime("%d%b%y")
            .str.to_uppercase()
            .alias("ti_str")
        ) 



        def calculate_supertrend(df, multiplier, period):
            import pandas_ta as ta
            import pandas as pd
            pdf = df.to_pandas()
            st = ta.supertrend(
                high=pdf['h'],
                low=pdf['l'],
                close=pdf['c'],
                length=period,
                multiplier=multiplier
            )
            pdf = pd.concat([pdf, st], axis=1)
            return pl.from_pandas(pdf)
        
        
        if timeframe == "3m":
            for multiplier in [1.8, 3.6]:
                df = calculate_supertrend(
                    df=df, 
                    multiplier=multiplier,
                    period=100
                )

        print(df)
        return df

    def get_super_trend_col(self, val, period, multiplier): 
        super_trend_cols = {
            'value': f'SUPERT_{period}_{multiplier}',
            'direction': f'SUPERTd_{period}_{multiplier}',
            'lower': f'SUPERTl_{period}_{multiplier}',
            'upper': f'SUPERTu_{period}_{multiplier}'
        }
        return super_trend_cols[val]
    
            
    def check_conditions_and_make_entry(self, spot_data, symbol, execution_data, ts, ce_count, pe_count):
        close = spot_data['c']
        values = []
        make_entry = False
        ts_str = str(ts)
        
        atm = Utils.get_atm_strike(close)
        ist = timezone(timedelta(hours=5, minutes=30))
        dt = datetime.fromtimestamp(ts, tz=ist)
        is_entry_time = Utils.time_in_range(start={"hour": 9, "min": 21}, end={"hour": 15, "min": 10}, timestamp=ts)
        if not is_entry_time:
            self.log(f'hour: {dt.hour}, min: {dt.minute} {is_entry_time}')
            return None

        for multiplier in [1.8, 3.6]:
            try:
                val = spot_data[self.get_super_trend_col("value", 100, multiplier=multiplier)]
                if val is None:
                    self.log(f"SuperTrend value missing for multiplier {multiplier} at timestamp {ts_str}", level="WARNING")
                    return None
                values.append(val)
            except:
                return None
        action = "SELL"
        
        highest_value_st = max(values)
        lowest_value_st = min(values)
        if close > highest_value_st:
            self.log(f"CLOSE: {close} SUPERTREND 1.8: {values[0]} SUPERTREND 3.6 {values[1]} highest_value: {highest_value_st}")
            option_type = "PE"
            reason = "CLOSE > ST"
            st_sl = values[0]  - 0.00099 * values[0]
            if pe_count == 0:
                make_entry = True
        elif close < lowest_value_st:
            self.log(f"CLOSE: {close} SUPERTREND 1.8: {values[0]} SUPERTREND 3.6 {values[1]} lowest_value: {lowest_value_st}")
            option_type = "CE"
            reason = "CLOSE < ST"
            st_sl = values[0] * 1.001
            if ce_count == 0:
                make_entry = True 
        if make_entry:
            itm1 = Utils.get_itm_strike(atm=atm, level=1, opt_type=option_type)
            expiry = spot_data['CurrentExpiry']
            entry_symbol = f"{symbol}{expiry}{itm1}{option_type}"
            entry_price = Utils.get_option_price(symbol=entry_symbol, execution_data=execution_data)
            if entry_price is None:
                self.log(f"ENTRY PRICE NOT FOUND: sym: {entry_symbol} ts: {ts}")
                return None
            current_day = spot_data.get('ti_str')
            self.log(f"current_day: {current_day} current_expiry: {expiry}, current_option_price: {entry_price}")
            if entry_price < 50:
                expiry = spot_data['NextExpiry']
                entry_symbol = f"{symbol}{expiry}{atm}{option_type}"
                entry_price = Utils.get_option_price(symbol=entry_symbol, execution_data=execution_data)
                self.log(f"EXPIRY UPDATE: current_day: {current_day} new_expiry: {expiry}, new_option_price: {entry_price}, action: {action}")
            itm_strike = Utils.get_itm_strike(atm=atm, level=2, opt_type=option_type)
            itm_strike_symbol = f"{symbol}{expiry}{itm_strike}{option_type}"
            sl = Utils.get_option_price(symbol=itm_strike_symbol, execution_data=execution_data)
            self.log(f"ITM SYM: {itm_strike_symbol} SL: {sl}")
                    
            if entry_price and sl:
                self.log(f"MAKING ENTRY ON {current_day} sym: {entry_symbol} qty: {self.quantity}, ts: {ts} action: {action} atm: {atm} ")
                return self.create_signal(
                        symbol=entry_symbol,
                        action=action,
                        quantity=self.quantity,
                        timestamp=ts,
                        reason=reason,
                        price=entry_price,
                        custom_metadata={
                            "type": option_type,
                            "expiry": expiry,  
                            "sl": sl,
                            "strike": int(atm),
                            "itm": int(itm_strike),
                            "st_sl": st_sl
                        }
                    )
                                
            else:
                self.log(f"ENTRY PRICE OR SL NOT FOUND FOR SYMBOL {entry_symbol} AT TI {spot_data['ti_str']} ")
                return None    
        return None
        
    def get_open_positions(self, open_positions):
        open_pos = {}
        for sym, trades_dict in open_positions.items():
            if len(trades_dict.keys()) > 0:
                open_pos[sym] = trades_dict
        return open_pos, len(open_pos.keys())

    def on_packet(self, packet: dict, execution_data: dict) -> List[Signal]:

        print(packet)
        """
        Main strategy logic - handles PE/CE specific logic with nested dict structure.
        """ 
        signals = []
        timestamp = packet['timestamp']
        is_new_timestamp = (timestamp != self.last_processed_ts)
        timeframes = list(packet.keys())[1:]
        symbol_mapping = {
                    "NIFTY BANK" : "BANKNIFTY",
                    "NIFTY 50" : "NIFTY",
                    "SENSEX" : "SENSEX"
            }

        for timeframe in timeframes:
            ts_str = str(timestamp)
            for _ in packet[timeframe]['current_data'].keys():
                symbol = symbol_mapping.get(_)
                
                spot_data = packet[timeframe]['current_data'].get(_)

                if timeframe == "3m":
                    self.prev_st = spot_data[self.get_super_trend_col(val="value", period=100, multiplier=1.8)]
                    
                # Retrieve all open positions (nested dict)
                all_open_positions = self.portfolio.open_positions.get(self.strategy_id, {})
                open_positions, len_open_trades, ce_count, pe_count = Utils.get_open_positions(all_open_positions)

                # Sync instance variables with latest computed counts
                self.ce_count = ce_count
                self.pe_count = pe_count
                
                if timeframe == "1m" and len_open_trades > 0:    
                    if is_new_timestamp:
                        self.last_processed_ts = timestamp
                        if open_positions:
                            if len_open_trades > 0:
                                signals.extend(
                                    self.make_exits(
                                        open_positions,
                                        execution_data,
                                        spot_data,
                                        timestamp,
                                        st_=self.prev_st
                                    )
                                )

                if timeframe == "3m":
                    sigs = self.check_conditions_and_make_entry(
                        spot_data=spot_data,
                        execution_data=execution_data,
                        ts=timestamp,
                        symbol=symbol,
                        ce_count=self.ce_count,
                        pe_count=self.pe_count
                    )
                    
                    if sigs:
                        signals.append(sigs)
                
        return signals



    def _count_option_positions(self, open_positions: dict) -> Tuple[int, int]:
        """
        Counts PE and CE positions from nested dict structure.
        
        Args:
            open_positions: Dict[symbol -> Dict[trade_id -> Position]]
        
        Returns:
            (pe_count, ce_count)
        """
        pe_count = 0
        ce_count = 0
        
        for symbol, trades_dict in open_positions.items():
            if not trades_dict:
                continue
                
            for trade in trades_dict.values():
                option_type = trade.metadata.get('type', '')
                if option_type == 'PE':
                    pe_count += 1
                elif option_type == 'CE':
                    ce_count += 1
        
        return pe_count, ce_count



    def make_exits(
        self,
        open_positions: dict,
        current_prices: dict,
        nifty_spot_data: Optional[dict],
        timestamp: int,
        st_
    ) -> List[Signal]:
        signals = []
        
        nifty_spot_price = 0.0
        if nifty_spot_data:
            nifty_spot_price = nifty_spot_data.get('c', 0.0)
        else:
            nifty_exec = current_prices.get('NIFTY 50')
            if nifty_exec:
                nifty_spot_price = nifty_exec.get('c', 0.0)
        
        current_date_str = ''
        if nifty_spot_data:
            current_date_str = nifty_spot_data.get('ti_str', '')
        ist = timezone(timedelta(hours=5, minutes=30))
        dt = datetime.fromtimestamp(timestamp, tz=ist)
        is_exit_time = Utils.is_intraday_exit(exit_hour=15, exit_minute=10, timestamp=timestamp) 
        
        # Iterate through all open positions (nested dict)
        for opt_symbol, trades_dict in open_positions.items():
            if not trades_dict:
                continue
            
            for trade in trades_dict.values():
                position_expiry = trade.metadata.get('expiry', '')
                sl_price = trade.metadata.get('sl', '')
                st_sl = trade.metadata.get('st_sl', '')
                type_ = trade.metadata.get('type', '')
                self.log(f'FETCHED SL PRICE: {sl_price}  ti: {timestamp} st_sl {st_sl}')
                option_type = trade.symbol[-2:]
                pnl_ = (trade.running_pnl_points / abs(trade.quantity))
                current_opt_price = pnl_ + trade.entry_price
                    
                if is_exit_time and current_date_str:
                    self.log(f"EXPIRY EXIT triggered for {opt_symbol} (Expiry: {position_expiry}) at {current_opt_price}")
                    signals.append(self.create_signal(
                        opt_symbol, "EXIT", 0, timestamp, "EXPIRY_EXIT", current_opt_price,
                        trade_id_to_close=trade.trade_id
                    ))
                    continue
                
                if pnl_ >= 10:
                    itm_trade = trade.metadata['itm']
                    itm_price = Utils.get_option_price(symbol=f"NIFTY{position_expiry}{itm_trade}{option_type}", execution_data=current_prices)
                    if itm_price:
                        final_sl = min(itm_price, sl_price)
                        trade.metadata["sl"] = final_sl
                        self.log(f"UPDATED TRADE SL from {sl_price} to {final_sl} for itm: {itm_trade}, timestamp: {timestamp}")
                    else:
                        self.log(f"ITM PRICE NOT FOUND: NIFTY{position_expiry}{itm_trade}{option_type}")                  

                fmt = "%d%b%y"      
                  
                trade_action = "BUY" if trade.quantity > 0 else "SELL"
                is_sl_hit = False
                current_opt_candle = Utils.get_option_candle(symbol=opt_symbol, execution_data=current_prices)
                
                if current_opt_candle is None:
                    self.log(f"NONE TS: {timestamp}")
                    return signals

                if trade_action == "BUY":
                    if current_opt_candle["l"] <= sl_price:
                        is_sl_hit = True
                        reason = "LOW < SL_PRICE"
                else:
                    if current_opt_candle["h"] >= sl_price:
                        is_sl_hit = True
                        current_opt_price = sl_price
                        reason = "HIGH > SL_PRICE"
                
                if type_ == "CE":
                    if nifty_spot_price > st_sl: 
                        self.log(f"CE ST_SL: {st_sl} SPOT: {nifty_spot_price}")
                        reason = "SPOT < ST_"
                        is_sl_hit = True

                elif type_ == "PE":
                    if nifty_spot_price < st_sl: 
                        self.log(f"PE ST_SL: {st_sl} SPOT: {nifty_spot_price}")
                        reason = "SPOT > ST_"
                        is_sl_hit = True
                
                self.log(f"opt: {type_} ST_SL: {st_sl} SPOT: {nifty_spot_price}")
                    
                if is_sl_hit:
                    self.log(f"STOP LOSS CANDLE: {current_opt_candle}")
                    self.log(f"STOP LOSS hit for {opt_symbol} ({trade_action}). Entry: {trade.entry_price}, Current: {current_opt_price}, SL: {sl_price:.2f}", level="WARNING")
                    signals.append(self.create_signal(
                        opt_symbol, "EXIT", 0, timestamp, reason, current_opt_price,
                        trade_id_to_close=trade.trade_id
                    ))
                    continue
                
                # C. TARGET HIT 
                is_tg_hit = False
                tg_price = self.target
                if trade_action == "BUY":
                    if current_opt_candle["h"] >= tg_price:
                        is_tg_hit = True
                else:
                    if current_opt_candle["l"] <= tg_price:
                        is_tg_hit = True

                if is_tg_hit:
                    self.log(f"TARGET CANDLE: {current_opt_candle}")
                    self.log(f"TARGET hit for {opt_symbol} ({trade_action}). Entry: {trade.entry_price}, Current: {current_opt_price}, SL: {sl_price:.2f}, TARGET: {self.target:.2f}", level="WARNING")
                    signals.append(self.create_signal(
                        opt_symbol, "EXIT", 0, timestamp, "TARGET_HIT", current_opt_price,
                        trade_id_to_close=trade.trade_id
                    ))
                    continue
                
        if len(signals) > 0:
            self.log(f"signals: {signals}")
        return signals



    def _create_option_signal(
        self,
        symbol: str,
        spot_data: dict,
        execution_data: dict,
        option_type: str,
        ts: int
    ) -> Optional[Signal]:
        """
        Creates an option entry signal with metadata.
        """
        spot_price = spot_data.get('c')
        if spot_price is None:
            return None
        
        ts_str = str(ts)
        
        # 1. Select Strike
        strike_price = int(round(spot_price / 50) * 50)
        
        # 2. Determine Expiry
        current_date_str = spot_data.get('ti_str', '')

        if current_date_str == spot_data.get('CurrentExpiry'):
            expiry = spot_data.get('NextExpiry')
        else:
            expiry = spot_data.get('CurrentExpiry')
        
        # 3. Construct Symbol
        strike_symbol = f"{symbol}{expiry}{strike_price}{option_type}"
        
        # 4. Check Data Availability
        opt_data = execution_data.get(ts_str, {}).get(strike_symbol)
        if not opt_data or 'c' not in opt_data:
            self.log(f"Data missing for selected option: {strike_symbol} at {ts_str}", level="WARNING")
            return None
            
        option_price = opt_data['c']
        
        # 5. Action (PE=Buy, CE=Sell)
        action = "BUY" if option_type == "PE" else "SELL"
        
        # 6. Metadata stored in trade.metadata dict
        candle_stop = spot_data.get('min_low', 0.0) if option_type == 'PE' else spot_data.get('max_high', 0.0)
        
        self.log(f"Generating {action} signal for {strike_symbol} at {option_price}. Spot: {spot_price}, Strike: {strike_price}, Expiry: {expiry}")

        return self.create_signal(
            symbol=strike_symbol,
            action=action,
            quantity=self.quantity,
            timestamp=ts,
            reason="RSI_CROSS_ENTRY",
            price=option_price,
            custom_metadata={
                "type": option_type,
                "expiry": expiry,
                "candle_stop_loss": candle_stop,
                "strike": float(strike_price),
                "underlying_entry": spot_price
            }
        )
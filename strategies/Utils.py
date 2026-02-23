import pandas as pd 
import polars as pl
import numpy as np
import talib

class Utils:
    @staticmethod
    def create_option_symbol(spot, strike, expiry, option_type):
        spot = Utils.get_option_symbol(underlying=spot)
        return f"{spot}{expiry}{strike}{option_type}"
    
    @staticmethod
    def get_strike_distance(underlying):
        STRIKE_DISTANCE_MAP ={
            "NIFTY BANK": 100, 
            "BANKNIFTY": 100,
            "NIFTY 50": 50,
            "NIFTY": 50
        }
        return STRIKE_DISTANCE_MAP[underlying]
    
    
    
    @staticmethod
    def get_strike_between_price_range(execution_data, atm, expiry, price_range=[300, 400], opt_type="CE", underlying="NIFTY 50", levels=6):
        strikes = []
        strike_distance = Utils.get_strike_distance(underlying=underlying)
        for x in range(1, levels):
            strikes.append(atm - (x * strike_distance))
            strikes.append(atm + (x * strike_distance))
        for s in strikes:
            opt_symbol = Utils.create_option_symbol(spot=underlying, strike=s, expiry=expiry, option_type=opt_type)
            price = Utils.get_option_price(symbol=opt_symbol, execution_data=execution_data)
            if price is None:
                continue
            if price > price_range[0] and price < price_range[1]:
                print(opt_symbol, price)
                return s

        
    @staticmethod
    def get_atm_strike(close, strike_distance=50):
        val = close % strike_distance
        strike = close - val
        if val > (strike_distance / 2):
            return int(strike + strike_distance)
        return int(strike)
    
    @staticmethod
    def get_itm_strike(atm, level, opt_type, strike_distance=50):
        if level == 0:
            return atm
        if opt_type == 'PE':
            return int(atm + strike_distance * level)
        return int(atm - strike_distance * level)
    
    @staticmethod
    def get_otm_strike(atm, level, opt_type, strike_distance=50):
        if level == 0:
            return atm
        if opt_type == 'PE':
            return int(atm - strike_distance * level)
        return int(atm + strike_distance * level)
    
    @staticmethod
    def get_option_price(symbol, execution_data):
        opt_data = execution_data.get(symbol)
        # print(opt_data)
        if not opt_data or 'c' not in opt_data:
            return None
        return opt_data['c']

    @staticmethod
    def get_option_candle(symbol, execution_data):
        opt_data = execution_data.get(symbol)
        # print(opt_data)
        if not opt_data or 'c' not in opt_data:
            return None
        return opt_data

    @staticmethod
    def get_dt_obj(timestamp):
        from datetime import datetime, timezone, timedelta, time
        ist = timezone(timedelta(hours=5, minutes=30))
        return datetime.fromtimestamp(timestamp, tz=ist)

    @staticmethod
    def time_in_range(start: dict, end: dict, timestamp):
        from datetime import time
        dt = Utils.get_dt_obj(timestamp=timestamp)

        start_t = time(start['hour'], start['min'])
        end_t = time(end['hour'], end['min'])
        current = dt.time()

        # Normal range (same day)
        if start_t <= end_t:
            return start_t <= current <= end_t

        # Overnight range (crosses midnight)
        return current >= start_t or current <= end_t

    
    @staticmethod
    def is_intraday_exit(timestamp, exit_minute=25, exit_hour=15):
        start = {
            'hour': exit_hour,
            'min': exit_minute
        }
        end = {
            'hour': 23,
            'min': 59
        }
        return Utils.time_in_range(start, end, timestamp)
    
    @staticmethod
    def generate_id(prefix):
        import time
        import random
        import string
        ts = int(time.time() * 1000)   # ms timestamp
        rand = ''.join(random.choices(string.ascii_uppercase + string.digits, k=5))
        return f"{prefix}_{ts}_{rand}"

    @staticmethod
    def is_expiry_exit(timestamp, expiry, current_date_str):
        from datetime import datetime
        intraday_exit = Utils.is_intraday_exit(timestamp, exit_minute=15, exit_hour=15)
        fmt = "%d%b%y"  
        is_expiry_day = False
        current_dt = datetime.strptime(current_date_str, fmt)
        expiry_dt  = datetime.strptime(expiry, fmt)
        if current_dt == expiry_dt:
            is_expiry_day = True
            if intraday_exit:
                return True   
        elif (current_dt > expiry_dt):
            return True
        return False

    @staticmethod
    def is_expiry_day(expiry, current_date_str):
        from datetime import datetime
        fmt = "%d%b%y"  
        current_dt = datetime.strptime(current_date_str, fmt)
        expiry_dt  = datetime.strptime(expiry, fmt)
        if current_dt == expiry_dt:
            return True   
        return False
    
    @staticmethod
    def get_lowest_low(df, n=2):
        df = Utils.get_prev_candles_in_packet(df, n=n-1)
        df = df.to_pandas()
        xcols = ["l"]
        for x in range(1, n):
            xcols.append(f"l_{x}")
        df[f"ll_{n}"] = df[xcols].min(axis=1)
        return pl.from_pandas(df)
    
    
    @staticmethod
    def get_highest_high(df, n=2):   
        df = Utils.get_prev_candles_in_packet(df, n=n-1)
        df = df.to_pandas()
        xcols = ["h"]
        for x in range(1, n):
            xcols.append(f"h_{x}")
        df[f"hh_{n}"] = df[xcols].max(axis=1)
        return pl.from_pandas(df)     
    
    @staticmethod
    def get_prev_candles_in_packet(df, n=1):
        print(f'prev candles: {type(df)}')
        df = df.to_pandas()
        for col in ['o', 'h', 'l', 'c']:
            for x in range(1, n+1):
                df[f'{col}_{x}'] = df[col].shift(x)
        df.dropna(inplace=True)    
        return pl.from_pandas(df)
    
    @staticmethod
    def get_ratio_strike(execution_data, expiry, atm, spot, option_type, ratio, current_price):
        otm_strikes = [Utils.get_otm_strike(level=k, atm=atm, opt_type=option_type) for k in range(1, 11)]
        otm_syms = [Utils.create_option_symbol(spot=spot, strike=k, expiry=expiry, option_type=option_type) for k in otm_strikes]
        option_prices = [Utils.get_option_price(symbol=sym, execution_data=execution_data) for sym in otm_syms]
        rat = current_price / ratio 
        for i, price in enumerate(option_prices):
            if price < rat:
                print(atm)
                print(price, rat)
                print(otm_strikes)
                print(option_prices)
                print(otm_strikes[i])
                return otm_strikes[i]
    @staticmethod    
    def get_open_positions(open_positions):
        open_pos = {}
        ce_pos = 0
        pe_pos = 0
        count = 0
        for sym, trades_dict in open_positions.items():
            # print(sym[-2:])
            len_td = len(trades_dict.keys()) 
            if len_td > 0:
                count += len_td
                open_pos[sym] = trades_dict
                
                if sym[-2:] == "CE":
                    ce_pos += len_td
                elif sym[-2:] == "PE":
                    pe_pos += len_td
        # print(count)
        return open_pos, count, ce_pos, pe_pos
    
    @staticmethod    
    def get_open_positions_for_underlying(open_positions, underlying):
        open_pos = {underlying: {}}
        ce_pos = 0
        pe_pos = 0
        count = 0
        for sym, trades_dict in open_positions.items():
            # print(sym[-2:])
            len_td = len(trades_dict.keys()) 
            if len_td > 0:
            
                for k, v in trades_dict.items():
                    t_underlying = v.metadata.get('underlying', None)
                    if t_underlying is None:
                        print("sym: ", sym)
                        print("trades: ", trades_dict)
                        print("NO META DATA FOUND")

                    if underlying == t_underlying:
                        count += len_td
                        
                        open_pos[underlying].update(trades_dict)
                        
                        if sym[-2:] == "CE":
                            ce_pos += len_td
                        elif sym[-2:] == "PE":
                            pe_pos += len_td
                    break     
        return open_pos, count, ce_pos, pe_pos
    
    @staticmethod
    def _count_option_positions(open_positions: dict) -> tuple[int, int]:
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
    
    @staticmethod
    def get_option_symbol(underlying):    
        UNDERLYING_OPTION_SYMBOL_MAP = {
            "NIFTY 50": "NIFTY",
            "NIFTY": "NIFTY",

            "NIFTY BANK": "BANKNIFTY",
            "BANKNIFTY": "BANKNIFTY",

            "FIN NIFTY": "FINNIFTY",
            "FINNIFTY": "FINNIFTY",

            "MIDCAP NIFTY": "MIDCPNIFTY",
            "MIDCPNIFTY": "MIDCPNIFTY",

            "SENSEX": "SENSEX",

            "RELIANCE": "RELIANCE",
            "TCS": "TCS",
            "INFY": "INFY",
            "HDFCBANK": "HDFCBANK",
            "ICICIBANK": "ICICIBANK",
            "SBIN": "SBIN",
            "ADANIENT": "ADANIENT",
            "MARUTI": "MARUTI",
            "TECHM": "TECHM",
            "LT": "LT",
            "ITC": "ITC",
            "CRUDE OIL": "CRUDEOIL",
            "CRUDEOIL": "CRUDEOIL",
            "HINDUNILVR": "HINDUNILVR",
            "BHARTIARTL": "BHARTIARTL",
            "GOLD": "GOLD",
            "SILVER": "SILVER",
            "BAJFINANCE": "BAJFINANCE"
        }
        return UNDERLYING_OPTION_SYMBOL_MAP[underlying]


    
class ChartUtils:
    @staticmethod
    def get_renko_chart(df, brick_size):
        import pandas as pd
        import polars as pl
        from stocktrends import Renko

        df_pandas = df.to_pandas()
        
        # Convert epoch -> datetime (MANDATORY)
        df_pandas["date"] = pd.to_datetime(df_pandas["ti"], unit="s")
        
        # Rename OHLC columns
        df_pandas.rename(
            columns={"o": "open", "h": "high", "l": "low", "c": "close"},
            inplace=True
        )
        
        # Keep ONLY required columns and order matters
        df_pandas = df_pandas[["ti", "date", "open", "high", "low", "close"]]
        
        # Sort by date (VERY IMPORTANT)
        df_pandas = df_pandas.sort_values("date")
        df_pandas = df_pandas.reset_index(drop=True)
        
        renko = Renko(df_pandas)
        renko.brick_size = brick_size
        
        renko_df = renko.get_ohlc_data()
        
        # Convert Renko date → epoch seconds
        renko_df["ti"] = (
            pd.to_datetime(renko_df["date"], errors="coerce")
            .astype("int64") // 10**9
        )
        
        # Rename columns
        renko_df = renko_df.rename(columns={
            'open': 'renko_o',
            'high': 'renko_h',
            'low': 'renko_l',
            'close': 'renko_c'
        })
        
        # Convert to polars
        renko_df = pl.from_pandas(renko_df)
        return renko_df
    
    @staticmethod
    def line_break_polars(df, line_num: int = 3):
        """
        Pure Polars Line Break chart.
        Keeps ti as confirmation timestamp.
        """
        import polars as pl
        try:
            df = df.sort("ti")

            closes = df["c"].to_list()
            tis = df["ti"].to_list()

            lb_rows = []

            for i, (price, ti) in enumerate(zip(closes, tis)):

                # Bootstrap
                if len(lb_rows) < line_num:
                    lb_rows.append({
                        "ti": ti,
                        "o": price,
                        "h": price,
                        "l": price,
                        "c": price,
                        "dir": 0
                    })
                    continue

                last_n = lb_rows[-line_num:]
                max_high = max(r["h"] for r in last_n)
                min_low  = min(r["l"] for r in last_n)

                # Bullish break
                if price > max_high:
                    lb_rows.append({
                        "ti": ti,
                        "o": max_high,
                        "h": price,
                        "l": max_high,
                        "c": price,
                        "dir": 1
                    })

                # Bearish break
                elif price < min_low:
                    lb_rows.append({
                        "ti": ti,
                        "o": min_low,
                        "h": min_low,
                        "l": price,
                        "c": price,
                        "dir": -1
                    })
            # print(lb_rows)
        except Exception as e:
            print(f"error: {e}")
        lb_df = pl.DataFrame(lb_rows)
        lb_df.rename({
                "o": "lb_o",
                "h": "lb_h",
                "l": "lb_l",
                "c": "lb_c"
            }).sort("ti")
        return lb_df 
    
    @staticmethod
    def chart_map():
        return {
            "renko": ChartUtils.get_renko_chart,
            "linebreak": ChartUtils.line_break_polars
        }


class EntryExitUtils:
    # @staticmethod
    # def trail_sl(sl, levels, pnl_pct):

        
    @staticmethod
    def make_entry(strat_obj, tid, list_entry_dict, timestamp, execution_data, tp, sl, **kwargs):
        error = False
        signals = [] 
        for i, d in enumerate(list_entry_dict):
            custom_metadata = d['custom_metadata']
            for k, v in kwargs.items():
                custom_metadata[k] = v
            custom_metadata['id'] = tid
            custom_metadata['sl'] = sl
            custom_metadata['tp'] = tp
            if i == 0:
                custom_metadata["check_exit"] = True
            entry_price = Utils.get_option_price(symbol=d['entry_symbol'], execution_data=execution_data)
            if entry_price is None:
                strat_obj.log(f"ENTRY PRICE NOT FOUND FOR SYMBOL: {d['entry_symbol']} at ti: {timestamp} HENCE ERROR")
                error = True
            strat_obj.entry_log(reason=d['reason'], symbol=d['entry_symbol'], price=entry_price, sl=custom_metadata.get("sl"), tp=custom_metadata.get("tp"), timestamp=timestamp, action=d['action'], id=custom_metadata.get('id'))
            signals.append(strat_obj.create_signal (
                symbol=d['entry_symbol'],
                action=d['action'],
                quantity=d['quantity'],
                timestamp=timestamp,
                reason=d['reason'],
                price=entry_price,
                custom_metadata= custom_metadata
                ))
        if error:
            return []
        # print(signals)
        return signals 
    
    @staticmethod
    def exit_options_position(strat_obj, tid, syms, open_positions, reason, log_message, execution_data, timestamp):
        signals = []
        for sym in syms:
            # print(open_positions)
            # print(sym)
            open_p = open_positions.get(sym)
            # print(open_p)
            corres_sym_price = Utils.get_option_price(symbol=sym, execution_data=execution_data)
            for t in open_p.values():
                uid = t.metadata.get('id')
                if uid == tid:
                    strat_obj.log(f"current trade: {t} ")
                    strat_obj.log(f"MAKING EXIT  AT {timestamp}  on SYMBOL {sym} at price {corres_sym_price} coz {reason}")    
                    strat_obj.log(log_message, level="WARNING")
                    signals.append(strat_obj.create_signal(
                        sym, "EXIT", 0, timestamp, reason, corres_sym_price,
                        trade_id_to_close=t.trade_id
                    ))
        # print("EXITED", len(signals))
        return signals
    
    
    @staticmethod
    def get_net_value(corres_syms, execution_data, actions, low=False, high=False):
        
        if len(actions) != len(corres_syms):
            raise ValueError("ACTIONS AND SYMS SHOULD BE EQUAL")
        net = 0
        for i, sym in enumerate(corres_syms):
            opt_candle = Utils.get_option_candle(symbol=sym, execution_data=execution_data)
            if opt_candle:
                if low == True:
                    opt_price = opt_candle['l']
                elif high == True:
                    opt_price = opt_candle['h']
                else:
                    opt_price = opt_candle['c']
                if actions[i] == 1:
                    net += (opt_price * -1)
                else:
                    net += opt_price
            else:
                return None
        return net
    
    @staticmethod 
    def get_sl_tp(net_value, RiskReward, tp_pct, sl_pct):
        tp = 0 
        sl = 0 
        if sl_pct is None:
            sl_pct = tp_pct * RiskReward
        # print(RiskReward)
        entry = abs(net_value)
        tp = entry * ((tp_pct) / 100)
        sl = -(entry * ((sl_pct) / 100))
        # print(sl, tp, tp_pct, sl_pct)
        return sl, tp

    
    @staticmethod
    def get_actions(entry_list):
        actions = []
        for entry in entry_list:
            if entry["action"] == "BUY":
                actions.append(1)
            elif entry["action"] == "SELL":
                actions.append(-1)
        return actions
                
                
    @staticmethod
    def trail_sl(pnl_pct, entry_price, side):
        entry_price = abs(entry_price)
        if side == "SELL":
            if pnl_pct > 30:
                sl =  0
                if pnl_pct > 50:
                    # print(pnl_pct)
                    pnl_pct = pnl_pct - (pnl_pct % 10)
                    sl = entry_price * (pnl_pct - 10)/100
                    # print(pnl_pct)
                    # print(sl)
                return sl
        
        elif side == "BUY":
            if pnl_pct > 30:
                sl =  entry_price
                if pnl_pct > 50:
                    # print(pnl_pct)
                    pnl_pct = pnl_pct - (pnl_pct % 10)
                    pnl_pct -= 10
                    sl = entry_price * (1 + (pnl_pct / 100))
                    # print(pnl_pct)
                    # print(sl)
                return sl
        

import pandas as pd
from pymongo import MongoClient
from strategyTools.dataLogger import logData
from configparser import ConfigParser
from strategyTools import getclientData
from math import floor
from datetime import datetime, time, timedelta
from strategyTools import get_latest_candle_time
import logging
import numpy as np

def getSym(symSide,baseSym,priceReq, conn = None):
    logData(f'Price find inputs {symSide,baseSym,priceReq}')
    conn = getclientData()
    try:
        fetchDataDb = conn[f'InstrumentData']
        pricesData = fetchDataDb['LastTradedPrices'].find({'$and':[{'baseSym':baseSym}, {'symSide':symSide},{'LastTradedPrice':{'$lte':priceReq}},
                            {'LastTradedPrice':{'$ne':0}}]})
        df = pd.DataFrame(list(pricesData))
        df.sort_values(by = ['LastTradedPrice'],ascending=False,inplace = True)
        logData(f'Found df {df.to_string()}')
        if df['LastTradedPrice'].iloc[0]<(priceReq*1.1):
            return df['symbolName'].iloc[0]
        else:
            return 'NotFound'

    except Exception as e:
        logData(e,'exception')
        return 'NotFound'
    
def symbolFinder(itm_fac, call_put, gapFac, indexPrice, expiry):
    indexPrice = floor(indexPrice)

    itm_fac= int(itm_fac)
    gap = indexPrice % gapFac
    
    if call_put == 'PE': 
        if gap > gapFac * 0.5: strikePrice = (indexPrice - gap) + gapFac
        else: strikePrice = indexPrice - gap
        symbol = expiry + str(strikePrice + itm_fac) + 'PE'
        strikePrice = strikePrice + itm_fac
    elif call_put == 'CE': 
        if gap > gapFac * 0.5: strikePrice = (indexPrice - gap) + gapFac
        else: strikePrice = indexPrice - gap
        symbol = expiry + str(strikePrice - itm_fac) + 'CE'
        strikePrice = strikePrice - itm_fac

    return symbol, strikePrice

def get_candle_data(symbol, startDateTime, timeframe):
    if isinstance(startDateTime, (int, float)):
        startEpoch = startDateTime
    elif isinstance(startDateTime, datetime):
        startEpoch = startDateTime.timestamp()
    else:
        print("The variable is neither an epoch nor a datetime object.")
    
    conn = getclientData()
    
    db = conn[f"CandleData"]
    if not timeframe == 'd':
        collec_name = f"OHLC_MINUTE_{timeframe}"
    else:
        collec_name = f"OHLC_DAY_1"
    collection = db[collec_name]

    rec = collection.find({"Symbol":symbol,"LastTradeTime": {'$gte': startEpoch}})

    rec = list(rec)
    if rec:
        df = pd.DataFrame(rec)
        df.drop_duplicates(subset="LastTradeTime", inplace=True)
        df.sort_values(by=["LastTradeTime"], inplace=True, ascending=True)
        df.dropna(inplace=True)
        df.set_index("LastTradeTime", inplace=True)

        df["date"] = pd.to_datetime(df.index - 19800, unit='s')
        df = (df.reset_index().drop_duplicates(subset='LastTradeTime', keep='last').set_index('LastTradeTime').sort_index())

        return df
    else: 
        raise Exception(f'Data not found for {symbol}')

def get_epoch(time_to_convert):
        current_date = datetime.now().date()
        time_915 = time(time_to_convert[0], time_to_convert[1])
        datetime_915 = datetime.combine(current_date, time_915)
        epoch_timestamp = int(datetime_915.timestamp())

        return epoch_timestamp

def checkLastCandleData(symbol, timeframe, last_candle_time, strategyLogger, last_day_candle = False):
    try:
        first_can_time = get_epoch([9,15])
        tempTi = int(datetime.now().timestamp())
        if not timeframe == 'd':
            interval = timeframe * 60
            diff_in_time = tempTi - first_can_time
            remainder = diff_in_time % interval
            currTi = (tempTi - remainder) - interval
        else:
            currTi = get_latest_candle_time(symbol, timeframe)
            if currTi:
                strategyLogger.info(f"Check Passed for {symbol} at {datetime.fromtimestamp(currTi)}")
                last_candle_time = currTi
                return True, last_candle_time
            else:
                strategyLogger.warning(
                f"UTC latest_candle_time Not found {symbol} at {datetime.fromtimestamp(currTi)}")
                return False, last_candle_time
            
        
        if currTi == last_candle_time:
            return False, last_candle_time

        if last_day_candle:
            first_can_time = get_epoch([9,15])
            if currTi < first_can_time:
                strategyLogger.info(f"Check Passed for {symbol} at {datetime.fromtimestamp(currTi)}")
                last_candle_time = currTi
                return True, last_candle_time

        latest_candle_time = get_latest_candle_time(symbol, timeframe)
        if not latest_candle_time:
            strategyLogger.warning(
                f"UTC latest_candle_time Not found {symbol} at {datetime.fromtimestamp(currTi)}")
            return False, last_candle_time
        elif latest_candle_time == currTi:
            strategyLogger.info(
                f"Check Passed for {symbol} at {datetime.fromtimestamp(currTi)}")
            last_candle_time = currTi
            return True, last_candle_time
        else:
            return False, last_candle_time

    except Exception as e:
        strategyLogger.exception(e)
        return False, last_candle_time
    

def OHLCDataFetch(symbol, startDateTime, last_candle_time, timeframe, day_buffer, OHLCMain, logger = None, last_day_candle = False):
    if not logger:
        logger = logging
    candle_flag, last_candle_time = checkLastCandleData(symbol, timeframe, last_candle_time, logger,last_day_candle)

    oneDay = 86400
    if candle_flag or not isinstance(OHLCMain, pd.DataFrame):
        OHLCMain = get_candle_data(symbol, startDateTime-(oneDay*day_buffer), timeframe)
    return OHLCMain,candle_flag,last_candle_time


def resample_data(df, interval):
    df.index = pd.to_datetime(df.index, unit='s')
    df.index = df.index + timedelta(hours=5, minutes=30)
    df = df.between_time('09:15:00', '15:29:00')

    df_resample = df.resample(interval).agg({
        'Symbol':'first',
        'Open': 'first',
        'High': 'max',
        'Low': 'min',
        'Close': 'last',
        'Volume': 'sum',
    })

    df_resample.index = (df_resample.index.values.astype(
        np.int64) // 10 ** 9) - 19800
    df_resample.dropna(inplace=True)
    return df_resample

if __name__ == '__main__':
    
    print(getSym('PE','BANKNIFTY19MAY22',100))
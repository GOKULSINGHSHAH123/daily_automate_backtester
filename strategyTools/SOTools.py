import pandas as pd
import requests
import time
import datetime
import json
import os
from strategyTools import clientRedis, subscribe_url

chain_range = 5
bid_ask_spread = 0.02
interval_trade_check = 60
min_traded_lots = 10

def dataListReq(id_list,code,segment):
    url = f'{subscribe_url}/subscribe'
    body = {
        'id_list': id_list,
        'segment': segment,
        'code': code
    }
    headers= {"Content-Type":"application/json"}
    res = requests.post(url,headers=headers,data=json.dumps(body),timeout=5)
    if res.status_code!=200:
        print(res.content)
    return res.json()

def getOptChain(stock:str, range:int)->pd.DataFrame:
    url = f'{subscribe_url}/optchain/{stock}/{range}'
    headers= {"Content-Type":"application/json"}
    res = requests.get(url,headers=headers,timeout=5)
    if res.status_code!=200:
        return pd.DataFrame()
    
    return pd.DataFrame(res.json())


def bid_ask_check(opt_chain:pd.DataFrame,valid_spread:float)->pd.DataFrame:
    opt_chain['ltp'] = opt_chain['Price'].apply(lambda x: x.get('LastTradedPrice'))

    opt_chain['bid'] = opt_chain['Price'].apply(lambda x: x.get('BidInfo')).apply(lambda x: x.get('Price'))
    opt_chain['ask'] = opt_chain['Price'].apply(lambda x: x.get('AskInfo')).apply(lambda x: x.get('Price'))
    opt_chain['spread'] = round(abs(opt_chain['ask'] - opt_chain['bid']),2)
    filtered_chain = opt_chain[(opt_chain['spread'] <= opt_chain['ltp'] * valid_spread) | 
                               (opt_chain['spread'] <= 0.1)]
    return filtered_chain


def last_trade_time_check(opt_chain:pd.DataFrame,valid_interval:float)->pd.DataFrame:
    extra = datetime.datetime(1980, 1, 1, 0, 0, 0) - \
            datetime.datetime(1970, 1, 1, 0, 0, 0)
    extraSecs = extra.total_seconds() - 19800
    opt_chain['ltt'] = opt_chain['Price'].apply(lambda x: x.get('LastTradedTime')) + extraSecs
    filtered_chain = opt_chain[time.time() - opt_chain['ltt'] <= valid_interval]
    return filtered_chain


def get_candles(sym_id:int, candle_count:int, timeframe:int)->pd.DataFrame:
    url = 'http://172.16.162.73:4350/ohlc'
    payload = {
        'sym_id': sym_id,
        'candle_count': candle_count,
        'timeframe': timeframe
    }
    headers= {"Content-Type":"application/json"}
    res = requests.post(url,headers=headers,timeout=5, data=json.dumps(payload))
    if res.status_code!=200:
        return pd.DataFrame()
    return pd.DataFrame(res.json())


def get_lot_size(symbol:str)->int:
    lot_size = int(clientRedis.get(f'{symbol}_lotsize'))
    return lot_size


def volume_check(opt_chain:pd.DataFrame, underlying:str):
    opt_chain['VolumeMean'] = 0
    for index, row in opt_chain.iterrows():
        can_data = get_candles(row['SymID'], 30, 1)
        lot_size = row['LotSize']
        can_data['volume'] = pd.to_numeric(can_data['volume'], errors='coerce')
        vol_mean = can_data['volume'].mean()
        lots_traded = round(vol_mean/lot_size)
        opt_chain.at[index, 'VolumeMean'] = lots_traded
    opt_chain = opt_chain[opt_chain['VolumeMean'] >= min_traded_lots]
    return opt_chain


def get_closest_ATM(opt_chain:pd.DataFrame, spot_price:float):
    opt_chain['Strike'] = pd.to_numeric(opt_chain['Strike'], errors='coerce')
    differences = (opt_chain['Strike'] - spot_price).abs()
    if not differences.empty:
        idx_min = differences.idxmin()
        return opt_chain.loc[idx_min].to_dict()
    else:
        return None


def option_health(symbol:str,call_put:str,spot_price:float):
    opt_chain = getOptChain(symbol,chain_range)
    if not opt_chain.empty:
        opt_chain = opt_chain[opt_chain['OptType'] == call_put]
        opt_chain['OI_value'] = opt_chain['OI'].apply(lambda x: x.get('OpenInterest'))
        
        filtered_chain = bid_ask_check(opt_chain,bid_ask_spread)
        
        filtered_chain = last_trade_time_check(filtered_chain,interval_trade_check)
        filtered_chain = volume_check(filtered_chain, symbol)
        
        final_symbol = get_closest_ATM(filtered_chain, spot_price)
        if final_symbol:
            option_data = {
                'Strike':final_symbol['Strike'],
                'Symbol':final_symbol['Symbol'],
                'SymID':final_symbol['SymID'],
                'Price':final_symbol['ltp'],
                'OI':final_symbol['OI_value'],
                'LotSize':final_symbol['LotSize'],
                'bid':final_symbol['bid'],
                'ask':final_symbol['ask'],
                'spread':final_symbol['spread'],
                'ltt':final_symbol['ltt'],
                'VolumeMean':final_symbol['VolumeMean']
            }
        else: return None

        return option_data
    else:
        return None
    

if __name__ == '__main__':
    print('started')
    option_data = option_health('KOTAKBANK','PE',1821)
    print(option_data)
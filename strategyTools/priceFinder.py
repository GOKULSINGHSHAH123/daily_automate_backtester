
import pandas as pd
from pymongo import MongoClient
from strategyTools.dataLogger import logData
from configparser import ConfigParser

def getSym(symSide,baseSym,priceReq, conn):
    logData(f'Price find inputs {symSide,baseSym,priceReq}')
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


if __name__ == '__main__':
    
    print(getSym('PE','BANKNIFTY19MAY22',100))
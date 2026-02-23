import datetime
from redis import Redis
from pymongo import MongoClient
import logging
from configparser import ConfigParser

configfile = '/root/baseBacktester/backtester/RMS-git/config.ini'
config = ConfigParser()
config.read(configfile)



mongoNameData, mongoPortData = config['MongoAuth']['symusername'] , config['ports']['symmongo']
mongoHostData, mongoPassData = config['getIPs']['symmongoip'] , config['MongoAuth']['sympassword']

redisHostData, redisPassData = config['getIPs']['symredisip'] , config['RedisAuth']['sympassword']

mongoHost,redisHost  = config['getIPs']['mongoip'] , config['getIPs']['redisip']
mongoPass, redisPass = config['MongoAuth']['password'] , config['RedisAuth']['password']
mongoName, mongoPort = config['MongoAuth']['username'] , config['ports']['mongo']

subscribe_url = config['syncTrade']['validate_url']
subscribe_url = subscribe_url.replace('/validate', '')

client = MongoClient(host = mongoHost,  port = int(mongoPort), username = mongoName, password = mongoPass)
algoConn = Redis(host = redisHost, db = 8, password = redisPass)
pingConn = Redis(host = redisHost, db = 9, password = redisPass)
clientRedis = Redis(host = redisHost, db = 12, password = redisPass)
expiryRedisConn = Redis(host = redisHostData, db = 9, password = redisPassData)
dataRedisConn = Redis(host = redisHostData, password = redisPassData)

def getclientData():
   clientData = MongoClient(host = mongoHostData,  port = int(mongoPortData), username = mongoNameData, password = mongoPassData,directConnection=True)           
   return clientData

def getCandleCount(symbol,period):
    count = expiryRedisConn.get(f'{symbol}_{period}')
    if not count:
        return f'Not found count for {symbol} for {period} timeframe'
    return int(count.decode())

def get_latest_candle_time(symbol,period):
    timestamp = expiryRedisConn.get(f'{symbol}_{period}')
    if not timestamp:
        return None
    return int(float(timestamp.decode()))

def dataFetcher(symList):
    finalDict = {}
    data = dataRedisConn.mget(symList)
    for i in range(len(data)):
        try:
            finalDict[symList[i]] = float(data[i])
        except Exception as e:
            logging.error(f'Failed to recv data for {symList[i]}, error {e}')
            print(f'Failed to recv data for {symList[i]}, error {e}')
            continue
    return finalDict


def symphonyIdFetcher(symList):
    data = dataRedisConn.mget(symList)
    symIds = {}
    for i in range(len(data)):
        try:
            symIds[symList[i]] = int(data[i])
        except Exception as e:
            logging.error(f'Failed to find id for {symList[i]}, error {e}')
            print(f'Failed to find id for {symList[i]}, error {e}')
            continue
    return symIds


def reconnect(idMap, symbolList):
    if not isinstance(symbolList, (list)):
        symbolList = [symbolList]

    if symbolList:
        if 'SENSEX' in symbolList:
            idMap.update({'SENSEX': 'SENSEX'})
            symbolList.remove('SENSEX')
        if 'NIFTY 50' in symbolList:
            idMap.update({'NIFTY 50': 'NIFTY 50'})
            symbolList.remove('NIFTY 50')
        if 'NIFTY BANK' in symbolList:
            idMap.update({'NIFTY BANK': 'NIFTY BANK'})
            symbolList.remove('NIFTY BANK')
        if 'NIFTY FIN SERVICE' in symbolList:
            idMap.update({'NIFTY FIN SERVICE': 'NIFTY FIN SERVICE'})
            symbolList.remove('NIFTY FIN SERVICE')
        newIds = symphonyIdFetcher(symbolList)
        idMap.update(newIds)

    symList = list(idMap.values())
    data = dataFetcher(symList)
    return data, idMap, symList

def findSymWithCondition(dbName, valueToFind, attrName, greaterThanCheck, lessThanCheck, conn=None):
    if not conn:
        conn = MongoClient(host='192.168.0.102')
    db = conn[dbName]
    data = db['Greeks'].find()
    diff = 100000
    symbol = None
    symId = None
    if greaterThanCheck and lessThanCheck:
        raise Exception(
            f'{attrName} cannot be greater than and less than at the same time!')
    if data:
        for sym in data:
            goAhead = True
            if greaterThanCheck:
                if abs(sym[attrName]) < valueToFind:
                    goAhead = False
            if lessThanCheck:
                if abs(sym[attrName]) > valueToFind:
                    goAhead = False
            if goAhead:
                newDiff = abs(valueToFind-abs(sym[attrName]))
                if newDiff < diff:
                    symbol = sym['symbolName']
                    symId = sym['_id']
                    diff = newDiff

    return symbol, symId

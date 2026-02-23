import logging
import datetime
import os
import json
from strategyTools import (clientRedis, expiryRedisConn)


tradeCount = 0

def postOrderToDbLIMIT(isLive, algoName, exchangeSegment, exchangeInstrumentID, orderSide,
                       orderQuantity, limitPrice, upperPriceLimit, lowerPriceLimit,
                       timePeriod, extraPercent, algoPrice=None, algoTime=None):
    if isLive:
        global tradeCount
        tradeCount = tradeCount + 1
        if algoPrice is None:
            algoPrice = limitPrice
        
        if algoTime is None:
            algoTime=float(datetime.datetime.now().timestamp())

        print(tradeCount)
        algoOrderNum = (os.getpid()*10) + tradeCount
        postData = {'exchangeSegment': exchangeSegment, 'exchangeInstrumentID': exchangeInstrumentID,
                    'productType': 'NRML', 'orderType': 'LIMIT', 'orderSide': orderSide,
                    'timeInForce': 'DAY', 'disclosedQuantity': 0,
                    'orderQuantity': orderQuantity, 'limitPrice': limitPrice, 'stopPrice': 0,
                    'upperPriceLimit': upperPriceLimit,
                    'lowerPriceLimit': lowerPriceLimit,
                    'algoOrderNum': algoOrderNum,
                    'timePeriod': timePeriod,
                    'extraPercent': extraPercent,
                    'algoName': algoName,
                    'algoPrice': algoPrice,
                    'algoTime': algoTime,
                    }

        # Order publish to the channel - "<algoName>_<authenticationKey>"
        # status = clientRedis.publish(f'{algoName}', json.dumps(postData))
        clientRedis.xadd("Algo_Signal", postData)
        print(algoName)
        # logging.info(f'Limit order publish status is {status}')

def postOrderToDbLIMITStock(isLive, algoName, exchangeSegment, exchangeInstrumentID, orderSide,
                            orderQuantity, limitPrice, upperPriceLimit, lowerPriceLimit,
                            timePeriod, extraPercent, productType, algoPrice=None, algoTime=None):
    if algoPrice is None:
        algoPrice = limitPrice
    
    if algoTime is None:
        algoTime=int(datetime.datetime.now().timestamp())

    if isLive:
        global tradeCount
        tradeCount = tradeCount + 1
        print(tradeCount)
        algoOrderNum = (os.getpid()*10) + tradeCount
        postData = {'exchangeSegment': exchangeSegment, 'exchangeInstrumentID': exchangeInstrumentID,
                    'productType': productType, 'orderType': 'LIMIT', 'orderSide': orderSide,
                    'timeInForce': 'DAY', 'disclosedQuantity': 0,
                    'orderQuantity': orderQuantity, 'limitPrice': limitPrice, 'stopPrice': 0,
                    'upperPriceLimit': upperPriceLimit,
                    'lowerPriceLimit': lowerPriceLimit,
                    'algoOrderNum': algoOrderNum,
                    'timePeriod': timePeriod,
                    'extraPercent': extraPercent,
                    'algoName': algoName,
                    'algoPrice': algoPrice,
                    'algoTime': algoTime
                    }

        # Order publish to the channel - "<algoName>_<authenticationKey>"
        clientRedis.xadd("Algo_Signal", postData)
        print(algoName)

def postOrderToDbSpread(isLive, algoName, exchangeSegment, exchangeInstrumentID, orderSide,
                        orderQuantity, limitPrice, upperPriceLimit, lowerPriceLimit,
                        timePeriod, extraPercent, exchangeInstrumentIDSell, algoPrice=None, algoTime=None):
    if algoPrice is None:
        algoPrice = limitPrice

    if algoTime is None:
        algoTime=int(datetime.datetime.now().timestamp())

    if isLive:
        global tradeCount
        tradeCount = tradeCount + 1
        algoOrderNum = (os.getpid()*10) + tradeCount
        postData = {'exchangeSegment': exchangeSegment, 'exchangeInstrumentID': exchangeInstrumentID,
                    'productType': 'NRML', 'orderType': 'BuyThenSell', 'orderSide': orderSide,
                    'timeInForce': 'DAY', 'disclosedQuantity': 0,
                    'orderQuantity': orderQuantity, 'limitPrice': limitPrice, 'stopPrice': 0,
                    'upperPriceLimit': upperPriceLimit,
                    'lowerPriceLimit': lowerPriceLimit,
                    'algoOrderNum': algoOrderNum,
                    'timePeriod': timePeriod,
                    'extraPercent': extraPercent,
                    'exchangeInstrumentIDSell': exchangeInstrumentIDSell,
                    'algoName': algoName,
                    'algoPrice': algoPrice,
                    'algoTime': algoTime
                    }

        # Order publish to the channel - "<algoName>_<authenticationKey>"
        clientRedis.xadd("Algo_Signal", postData)
        print(algoName)


def getBuyLimitPrice(ltp, extraPer):
    limitPriceExtra = round(ltp*extraPer, 1)
    limitPrice = limitPriceExtra + ltp
    return round(limitPrice, 1)


def getSellLimitPrice(ltp, extraPer):
    limitPriceExtra = round(ltp*extraPer, 1)
    limitPrice = ltp - limitPriceExtra
    return round(limitPrice, 1)


def getCurrentExpiry(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    CurrentExpiry = response["CurrentExpiry"]
    return CurrentExpiry


def getNextExpiry(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    NextExpiry = response["NextExpiry"]
    return NextExpiry


def getMonthlyExpiry(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    MonthlyExpiry = response["MonthlyExpiry"]
    return MonthlyExpiry


def getCurrentFutureExpiry(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    CurrentFutureExpiry = response["CurrentFutureExpiry"]
    return CurrentFutureExpiry


def getNextFutureExpiry(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    NextFutureExpiry = response["NextFutureExpiry"]
    return NextFutureExpiry


def getExpiryMap(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    ExpiryMap = response["ExpiryMap"]
    return ExpiryMap


def expiry_data(baseSym):
    key = baseSym + "_Expiry"
    response = json.loads(expiryRedisConn.get(key))
    return response

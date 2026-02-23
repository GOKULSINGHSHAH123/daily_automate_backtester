import json
import time
import datetime
import multiprocessing as mp
from strategyTools import (algoConn, pingConn, client)
import pandas as pd


def statusMessage(mongo=client, redis=pingConn, algoName='', action='',):
    if mongo != None:
        livedb = mongo['algo_status']['algo_status']
        statusdb = mongo['algo_status']['algo_message']
        if redis != None:
            if algoName != '':
                if action != '':
                    if action in ['Start', 'Stop']:
                        status = 'On' if action == 'Start' else 'Off'
                        try:
                            livedb.update_one({'algoName': algoName}, {
                                              '$set': {'status': status}})
                            # redis.set(algoName, json.dumps({'action':action}))
                            statusdb.insert_one({'algoName': algoName, 'type': 'status', 'message': f'status changed to {status}', 'time_stamp': str(
                                datetime.datetime.now())})
                            redis.set('lastOrderUpdated',
                                      json.loads(str(time.time())))
                            redis.rpush('alarms-0', 'monitor'.encode('utf-8'))
                            return f'{algoName},status changes to {status}'
                        except Exception as error:
                            return f'{error} in {algoName},{action} request'
                else:
                    return f'error : action should not be NoneType'
            else:
                return f'error: algoName should not be NoneType'
        else:
            return f'error: redis should not be NoneType'
    else:
        return f'error: mongo should not be NoneType'


def infoMessage(mongo=client, redis=pingConn, message='', algoName=''):

    if mongo != None:
        statusdb = mongo['algo_status']['algo_message']
        if algoName != '':
            try:
                statusdb.insert_one({'algoName': algoName, 'type': 'info',
                                    'message': message, 'time_stamp': str(datetime.datetime.now())})
                redis.set('lastOrderUpdated', json.loads(str(time.time())))
                redis.rpush('alarms-0', 'monitor'.encode('utf-8'))
                return True
            except Exception as error:
                return f'{error} in {algoName},{message} request'
        else:
            return f'error: algoName should not be NoneType'
    else:
        return f'error: mongo should not be NoneType'


def errorMessage(mongo=client, redis=pingConn, algoName='', message=''):
    if mongo != None:
        algoConn.set(algoName, json.dumps({'action': 'Stop'}))
        livedb = mongo['algo_status']['algo_status']
        statusdb = mongo['algo_status']['algo_message']
        if redis != None:
            if algoName != '':

                try:
                    livedb.update_one({'algoName': algoName}, {
                                      '$set': {'status': 'Off'}})
                    statusdb.insert_one({'algoName': algoName, 'type': 'error',
                                        'message': message, 'time_stamp': str(datetime.datetime.now())})
                    redis.set('lastOrderUpdated', json.loads(str(time.time())))
                    redis.rpush('alarms-0', 'algo-stop'.encode('utf-8'))
                    return True
                except Exception as error:
                    return f'{error} in {algoName},{message} request'

            else:
                return f'error: algoName should not be NoneType'
        else:
            return f'error: redis should not be NoneType'
    else:
        return f'error: mongo should not be NoneType'


def recordTradeOnExit(row: pd.Series, algoName, mongo=client):
    columns = ["Key", "ExitTime", "Symbol", "EntryPrice",
               "ExitPrice", "Quantity", "PositionStatus", "Pnl", "ExitType"]
    for col in row.keys():
        if col not in columns:
            del row[col]

    row['Pnl'] = round(row['Pnl'], 2)
    row['algoName'] = algoName

    posUpdateDB = mongo['algo_trade_record']['algo_positions']
    posUpdateDB.insert_one(row)


def positionUpdator(df, mpName, algoName, mongo=client):
    posUpdateDB = mongo['algo_status']['algo_positions']
    # Delete documents that match the query
    query = {}
    query['mpName'] = mpName
    query['AlgoName'] = algoName
    result = posUpdateDB.delete_many(query)
    if not df.empty:
        # Add documents that are in the DF
        df['mpName'] = mpName
        df['AlgoName'] = algoName
        df['Pnl'] = pd.to_numeric(df['Pnl'], errors='coerce').round(2)
        finalDF = df[['Symbol', 'EntryPrice', 'CurrentPrice', 'Quantity',
                      'PositionStatus', 'Pnl', 'EntryTime', 'mpName', 'AlgoName']]
        data_dict = finalDF.to_dict(orient='records')
        result = posUpdateDB.insert_many(data_dict)


def statusManager(algoName, inputParams, stratObj, processList):
    if mp.get_start_method() != 'spawn':
        mp.set_start_method('spawn', force=True)
    action = 'Start'
    algoConn.set(algoName, json.dumps({'action': action}))

    livedb = client['algo_status']['algo_status']
    livedb.delete_one({'algoName': algoName})
    livedb.insert_one({'algoName': algoName, 'status': 'Off'})

    p = []
    for item in processList:
        inputParams['mpName'] = item
        process = mp.Process(target=stratObj.mainLogic, kwargs=inputParams)
        p.append(process)

    while True:
        time.sleep(1)
        while algoConn.get(algoName) != None:

            update = json.loads(algoConn.get(algoName))
            algoConn.delete(algoName)
            print(update)
            action = update['action']
            if action == 'Start':
                try:
                    for processes in p:
                        processes.terminate()
                except:
                    pass
                p = []
                for item in processList:

                    inputParams['mpName'] = item
                    process = mp.Process(
                        target=stratObj.mainLogic, kwargs=inputParams)
                    p.append(process)
                    process.start()
                    print('start')

                statusMessage(algoName=algoName, action='Start',)

            elif action == 'Stop':
                for processes in p:
                    processes.terminate()
                p = []
                statusMessage(algoName=algoName, action='Stop',)

            else:
                infoMessage(algoName=algoName,
                            message=f'incorrect action {action}')

import requests
import json
from redis import Redis
from configparser import ConfigParser
from threading import Thread
import datetime
import pandas as pd
from pymongo.collection import Collection
from pymongo import ASCENDING

fno_header = 'ExchangeSegment|ExchangeInstrumentID|InstrumentType|Name|Description|Series|NameWithSeries|InstrumentID|PriceBand.High|PriceBand.Low|FreezeQty|TickSize|LotSize|Multiplier|UnderlyingInstrumentId|UnderlyingIndexName|ContractExpiration|StrikePrice|OptionType|DisplayName|PriceNumerator|PriceDenominator|DetailedDescription'
fno_header = fno_header.split('|')

eq_header = 'ExchangeSegment|ExchangeInstrumentID|InstrumentType|Name|Description|Series|NameWithSeries|InstrumentID|PriceBand.High|PriceBand.Low|FreezeQty|TickSize|LotSize|Multiplier|DisplayName|ISIN|PriceNumerator|PriceDenominator|DetailedDescription'
eq_header = eq_header.split('|')

mcxfo_header = 'ExchangeSegment|ExchangeInstrumentID|InstrumentType|Name|Description|Series| NameWithSeries|InstrumentID|PriceBand.High|PriceBand.Low|FreezeQty|TickSize| Multiplier|LotSize|UnderlyingInstrumentId|UnderlyingIndexName|ContractExpiration|StrikePrice|OptionType|DisplayName|PriceNumerator|pricedenominotor|Description'
mcxfo_header = mcxfo_header.split('|')

mcxcm_header = 'ExchangeSegment|ExchangeInstrumentID|InstrumentType|Name|Description|Series| NameWithSeries|InstrumentID|PriceBand.High|PriceBand.Low|FreezeQty|TickSize| Multiplier|LotSize|UnderlyingInstrumentId|UnderlyingIndexName|ContractExpiration|DisplayName|PriceNumerator|pricedenominotor|Description'
mcxcm_header = mcxcm_header.split('|')
    
def fetchData(configReader:ConfigParser,segment):
    
    url = configReader.get('SymbolMappings', r'url')
    print(url)
    payload = json.dumps({"exchangeSegmentList": [segment]})
    
    headers = {
                'Content-Type': 'application/json'
            }
    try:
   
        response = requests.request("POST", url, headers=headers, data=payload)
        if response.status_code not in [200,404]: print(response.json())
        return response.json()["result"]

    except Exception as e:
        raise Exception(e)


def nseOptionMappingHandler(redisConn:Redis, masterConn:Redis, configReader:ConfigParser):
    try:
        needed_data = fetchData(configReader,'NSEFO')
        print(f'Master File for Options dowloaded on {datetime.datetime.now()}')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    redisConn.flushdb()
    optionMap = {}
    with open('master.txt', 'w') as f:
        json.dump(needed_data, f)
    if needed_data:
        expiryMapAll = json.loads(configReader.get('ForRedis', r'redisdata'))['ExpiryMap']
        print(expiryMapAll)
        # expiryMap = json.loads(configReader.get('SymbolMappings', r'expiryMap'))
        # expiryMapTue = json.loads(configReader.get('SymbolMappings', r'expiryMapTue'))
        # expiryList = list(expiryMap.values())
        # redisConn.set('mapExpiry',json.dumps(expiryList))
        # redisConn.set('mapExpiryDict',json.dumps(expiryMap))
        # redisConn.set('mapExpiryTueDict',json.dumps(expiryMapTue))
        optionUnderlyings = []
        # if (configReader['operations']['stockOptionMap']) == "True" :
        #     optionUnderlyings = json.loads(configReader['stockSymbols']['stocklist'])
        optionUnderlyings += ['NIFTY','BANKNIFTY','FINNIFTY']
        # optionUnderlyings += [item['base'].upper() for item in json.loads(configReader.get('operations', r'baseStrikeDists'))]
        needed_data = needed_data.split('\n')
        # testlist = []
        # print(needed_data)
        for i in needed_data:
            # print(i)
            i = i.split('|')
            if i[0] == 'NSEFO' and i[2] == '2':
                if i[3] in optionUnderlyings:
                    if i[3] in expiryMapAll.keys():
                        # if i[3] == 'BANKNIFTY': testlist.append(i)
                        for expiry in expiryMapAll[i[3]].keys():
                            if expiry in i[4]:
                                changedSym = i[4].replace(expiry, expiryMapAll[i[3]][expiry])
                                redisConn.set(f'{i[1]}_NSEFO',changedSym)
                                redisConn.set(changedSym,i[1])
                                optionMap[changedSym] = int(i[1])
                                lotsize = int(i[12])
                                try: redisConn.set(f'{i[3]}_lotsize',lotsize)
                                except Exception as e: print('Not done:',e)
                                try: masterConn.set(i[1], json.dumps(dict(zip(fno_header,i))))
                                except: print('Could not save master file for',i)
                    # else:
                    #     for expiry in expiryMapAll['NIFTY'].keys():
                    #         if expiry in i[4]:
                    #             changedSym = i[4].replace(expiry, expiryMapAll['NIFTY'][expiry])
                    #             redisConn.set(f'{i[1]}_NSEFO',changedSym)
                    #             redisConn.set(changedSym,i[1])
                    #             optionMap[changedSym] = int(i[1])
                    #             lotsize = int(i[12])
                    #             try: redisConn.set(f'{i[3]}_lotsize',lotsize)
                    #             except Exception as e: print('Not done:',e)
                    #             try: masterConn.set(i[1], json.dumps(dict(zip(fno_header,i))))
                    #             except: print('Could not save master file for',i)
    return optionMap

def bseOptionMappingHandler(redisConn:Redis, masterConn:Redis, configReader:ConfigParser, master_mongo: Collection):

    optionMap = {}

    expiryMapAll = json.loads(configReader.get('ForRedis', r'redisdata'))['ExpiryMap']
    print(expiryMapAll)
    # expiryMap = json.loads(configReader.get('SymbolMappings', r'expiryMap'))
    # expiryMapTue = json.loads(configReader.get('SymbolMappings', r'expiryMapTue'))
    # expiryList = list(expiryMap.values())
    # redisConn.set('mapExpiry',json.dumps(expiryList))
    # redisConn.set('mapExpiryDict',json.dumps(expiryMap))
    # redisConn.set('mapExpiryTueDict',json.dumps(expiryMapTue))
    optionUnderlyings = []
    # if (configReader['operations']['stockOptionMap']) == "True" :
    #     optionUnderlyings = json.loads(configReader['stockSymbols']['stocklist'])
    optionUnderlyings += ['SENSEX']
    # optionUnderlyings += [item['base'].upper() for item in json.loads(configReader.get('operations', r'baseStrikeDists'))]
    needed_data = pd.DataFrame(master_mongo.find(
        {'ExchangeSegment':'BSEFO','Series':"IO", "Name":{"$in":optionUnderlyings}},
        {"_id":0}
        ))
    needed_data.rename(columns={"PriceBandHigh":"PriceBand.High",'PriceBandLow':'PriceBand.Low'}, inplace=True)
    # testlist = []
    for i, r in needed_data.iterrows():
        for j in optionUnderlyings:
            if j not in expiryMapAll: continue
            for k in expiryMapAll[j]:
                # print(j)
                # print(r['DetailedDescription'])
                if k in r['DetailedDescription']: 
                    symbol = r['DetailedDescription'].replace(k, expiryMapAll[j][k])
                    symid = r['ExchangeInstrumentID']

                    redisConn.set(f'{symid}_BSEFO',symbol)
                    redisConn.set(symbol,symid)
                    optionMap[symbol] = int(symid)
                    lotsize = int(r['LotSize'])
                    try: redisConn.set(f'{j}_lotsize',lotsize)
                    except Exception as e: print('Not done:',e)
                    try: masterConn.set(symid, json.dumps(r.to_dict()))
                    except Exception as e: print('Could not save master file for',j,e)
    return optionMap
            
            
    
    # print(needed_data['DetailedDescription'])

    # # print(needed_data)
    # raise Exception("Stop")
    # for i in needed_data:
    #     # print(i)
    #     i = i.split('|')
    #     if i[0] == 'BSEFO' and i[2] == '12':
    #         if i[3] in optionUnderlyings:
    #             if i[3] in expiryMapAll.keys():
    #                 # if i[3] == 'BANKNIFTY': testlist.append(i)
    #                 for expiry in expiryMapAll[i[3]].keys():
    #                     if expiry in i[4]:
    #                         changedSym = i[4].replace(expiry, expiryMapAll[i[3]][expiry])
    #                         redisConn.set(f'{i[1]}_BSEFO',changedSym)
    #                         redisConn.set(changedSym,i[1])
    #                         optionMap[changedSym] = int(i[1])
    #                         lotsize = int(i[12])
    #                         try: redisConn.set(f'{i[3]}_lotsize',lotsize)
    #                         except Exception as e: print('Not done:',e)
    #                         try: masterConn.set(i[1], json.dumps(dict(zip(fno_header,i))))
    #                         except: print('Could not save master file for',i)
    # return optionMap

def replaceSym(sym:str, expiry_map:dict, underlyings:list)->str:
    temp = sym
    for i in underlyings: 
        if i not in expiry_map: continue
        for j in expiry_map[i]:
            if j in sym: 
                temp = temp.replace(j, expiry_map[i][j])
    return temp

def nseStockOptMappingHandler(redisConn:Redis, masterConn:Redis, master_mongo:Collection, configReader:ConfigParser):
    expiryList = master_mongo.distinct('ContractExpiration',{'Series':"OPTSTK",'ExchangeSegment':'NSEFO'})
    formattedList = sorted(expiryList)
    requiredList = formattedList[:2] 
    if not (configReader['operations']['stockOptionMap']) == "True" : return 
    optionUnderlyings = json.loads(configReader['stockSymbols']['stocklist'])
    symdf = pd.DataFrame(master_mongo.find(
        {'ContractExpiration':{"$in":requiredList},
         'Name':{'$in':optionUnderlyings},
         'Series':"OPTSTK",
         'ExchangeSegment':"NSEFO"
         },{'_id':0}))
    symdf.rename(columns={'PriceBandHigh':'PriceBand.High', 'PriceBandLow':'PriceBand.Low'}, inplace=True)
    symdf['symbol'] = symdf['DisplayName'].apply(makesym)
    symdf['map'] = symdf.apply(lambda x: redisConn.set(x['symbol'],x['ExchangeInstrumentID']), axis=1)
    symdf['revmap'] = symdf.apply(lambda x: redisConn.set(x['ExchangeInstrumentID']+'_'+x['ExchangeSegment'], x['symbol']), axis=1)
    symdf['lotsizemap'] = symdf.apply(lambda x: redisConn.set(x['Name']+'_lotsize', x['LotSize']), axis=1)
    symdf['mfilemap'] = symdf.apply(lambda x: masterConn.set(x['ExchangeInstrumentID'],json.dumps(x.to_dict())), axis=1)

def makesym(x:str):
    under, ex, opt, strike = x.split(' ')
    expiry = datetime.datetime.strptime(ex, '%d%b%Y').strftime('%d%b%y').upper()
    symbol = f'{under}{expiry}{strike}{opt}'
    return symbol
 
def nseFutureMappingHandler(redisConn:Redis, masterConn:Redis ,configReader:ConfigParser):
    try:
        needed_data = fetchData(configReader,'NSEFO')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    print(f'Master File for Futures dowloaded on {datetime.datetime.now()}')
    futureMap = {}
    if needed_data:
        needed_data = needed_data.split('\n')
        for i in needed_data:
            i = i.split('|')
        
            if i[0] == 'NSEFO' and i[2] == '1':
                redisConn.set(f'{i[1]}_NSEFO',i[4])
                redisConn.set(i[4],i[1])
                futureMap[i[4]] = int(i[1])
                try: masterConn.set(i[1], json.dumps(dict(zip(fno_header,i))))
                except: print('Could not save master file for',i)
                
    return futureMap

def nseStockMappingHandler(redisConn:Redis, masterConn:Redis ,configReader:ConfigParser):
    try:
        needed_data = fetchData(configReader,'NSECM')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    print(f'Master File for Stocks dowloaded on {datetime.datetime.now()}')
    stockMap = {}
    
    if needed_data:
        needed_data = needed_data.split('\n')
        for i in needed_data:
            i = i.split('|')
            if i[4].split('-')[1] == 'EQ':
                redisConn.set(f'{i[1]}_NSECM',i[3])
                redisConn.set(i[3],i[1])
                stockMap[i[3]] = int(i[1])
                try: masterConn.set(i[1], json.dumps(dict(zip(eq_header,i))))
                except: print('Could not save master file for',i)
                
    return stockMap

def save_master_file(master_mongo: Collection, config:ConfigParser):
    print('Starting to save Master File function')
    master_mongo.drop()
    print('Dropped existing Master File Collection')
    fno_header_local = [i.replace('.','') for i in fno_header]
    eq_header_local = [i.replace('.','') for i in eq_header]
    mcxfo_header_local = [i.replace('.','') for i in mcxfo_header]
    mcxcm_header_local = [i.replace('.','') for i in eq_header]
    try:
        fno_master_file:str = fetchData(config,'NSEFO')
        print(f'Master File for Options dowloaded on {datetime.datetime.now()}')
        fno_master_list = fno_master_file.split('\n')
        fno_master_list = [i.split('|') for i in fno_master_list]
        fno_master_dict = [dict(zip(fno_header_local,i)) for i in fno_master_list]
        master_mongo.insert_many(fno_master_dict)
        print('Inserted masterfile for FNO')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    try:
        eq_master_file:str = fetchData(config,'NSECM')
        print(f'Master File for Stocks dowloaded on {datetime.datetime.now()}')
        eq_master_list = eq_master_file.split('\n')
        eq_master_list = [i.split('|') for i in eq_master_list]
        eq_master_dict = [dict(zip(eq_header_local,i)) for i in eq_master_list]
        master_mongo.insert_many(eq_master_dict)
        print('Inserted masterfile for EQ')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    try:
        bsefno_master_file:str = fetchData(config,'BSEFO')
        print(f'Master File for Options dowloaded on {datetime.datetime.now()}')
        bsefno_master_list = bsefno_master_file.split('\n')
        bsefno_master_list = [i.split('|') for i in bsefno_master_list]
        bsefno_master_dict = [dict(zip(fno_header_local,i)) for i in bsefno_master_list]
        master_mongo.insert_many(bsefno_master_dict)
        print('Inserted masterfile for BSE FNO')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    try:
        bseq_master_file:str = fetchData(config,'BSECM')
        print(f'Master File for BSE Stocks dowloaded on {datetime.datetime.now()}')
        bseq_master_list = bseq_master_file.split('\n')
        bseq_master_list = [i.split('|') for i in bseq_master_list]
        bseq_master_dict = [dict(zip(eq_header_local,i)) for i in bseq_master_list]
        master_mongo.insert_many(bseq_master_dict)
        print('Inserted masterfile for BSE EQ')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    try:
        mcx_master_file:str = fetchData(config,'MCXFO')
        print(f'Master File for MCXFO dowloaded on {datetime.datetime.now()}')
        mcx_master_list = mcx_master_file.split('\n')
        mcx_master_list = [i.split('|') for i in mcx_master_list]
        mcx_master_dict = [dict(zip(mcxfo_header_local,i)) if i[5] in ['OPTFUT','FUTCOM'] else dict(zip(mcxcm_header_local,i)) for i in mcx_master_list]
        master_mongo.insert_many(mcx_master_dict)
        print('Inserted masterfile for MCXFO')
    except:
        raise Exception(f'Master File not downloaded on {datetime.datetime.now()}')
    master_mongo.create_index([('Name',ASCENDING),('Series',ASCENDING)])

def mcxFnoMappingHandler(): pass

"Fetching Data for SYMBOL"
            
def run():
    configReader = ConfigParser()
    configReader.read('config2.ini')

    redisHost = configReader.get('dbParams', 'redisHost')
    redisPort = int(configReader.get('dbParams', 'redisPort'))

    redisConn = Redis(host=redisHost, port=redisPort,
                            password=configReader.get('dbParams','redisPass'))
    segments = json.loads(configReader.get('SymbolMappings', r'segments'))

    
    print(segments)
    if 'NSEFO' in segments:
        Thread(target=nseOptionMappingHandler,args=(redisConn,configReader,)).start()
        Thread(target=nseFutureMappingHandler,args=(redisConn,configReader,)).start()
    
    if 'NSECM' in segments:
        Thread(target=nseStockMappingHandler,args=(redisConn,configReader,)).start()
    
    if 'MCXFO' in segments:
        Thread(target=mcxFnoMappingHandler,args=(redisConn,configReader,)).start()    

if __name__ == '__main__':
    from pymongo import MongoClient
    print('Starting Symbol Mapping Handler')
    config = ConfigParser()
    config.read('config2.ini')
    print('Read Config')
    mongo_client = MongoClient(host= '216.48.182.80' , port=27017, username='mudraksh',password='root@12052023')  #host/port
    print('Connected to MongoDB')
    sym_redis = Redis(password='mudraksh')
    print('Connected to Redis')
    master_redis = Redis(password='mudraksh', db=11)
    print('Connected to Master Redis')
    master_mongo = mongo_client['MasterFile']['MasterFile']  #<<<-------
    print('Connected to MasterFile Collection')
    
    save_master_file(master_mongo,config)
    # nseStockOptMappingHandler(0,0,master_mongo,config)
    bseoptionMap = bseOptionMappingHandler(sym_redis,master_redis, config, master_mongo)
    print(bseoptionMap)
    json.dump(bseoptionMap, open('bseOptionMap.json','w'))

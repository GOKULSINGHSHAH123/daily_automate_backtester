import logging
import os

def setup_logger(name, log_file, level=logging.INFO):
    formatter = logging.Formatter('%(asctime)s %(levelname)s %(message)s')
    handler = logging.FileHandler(log_file)
    handler.setFormatter(formatter)

    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.addHandler(handler)
    logging.basicConfig(level=level, filemode='a', force=True)

    return logger

def logData(message, level = 'info'):
    if level == 'info':
        logging.info(message)
    elif level == 'critical':
        logging.critical(message)
    elif level == 'warning':
        logging.warning(message) 
    elif level == 'error':
        logging.error(message)
    elif level == 'debug':
        logging.debug(message)
    elif level == 'exception':
        logging.exception(message)

def algoLoggerSetup(algoName):
    logFileFolder = f'/root/liveAlgos/algoLogs/{algoName}'
    try:
        if not os.path.exists(logFileFolder):
            os.makedirs(logFileFolder)
    except Exception as e:
        print(e)
    
    jsonFileFolder = f'/root/liveAlgos/algoJson/{algoName}'
    try:
        if not os.path.exists(jsonFileFolder):
            os.makedirs(jsonFileFolder)
    except Exception as e:
        print(e)
    return logFileFolder,jsonFileFolder
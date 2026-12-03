import time
import os
import etcd3
import requests
import json
import signal
import subprocess
import sys
import threading
import logging
from requests.exceptions import HTTPError
from datetime import datetime, timezone

def main():
    signal.signal(signal.SIGTERM, handleSigterm)
    lastHeartbeatLogTime = time.monotonic()
    while not stop.is_set():
        print("aaa")
        lastHeartbeatLogTime = logHeartBeat(lastHeartbeatLogTime)
        stop.wait(5)
    log.info("Got SIGTERM.")

def handleSigterm(signum, frame):
    stop.set()

def logHeartBeat(logTime, leader):
    now = time.monotonic()
    if now - logTime >= config["logHeartbeatInterval"]:
        log.info(f"I'm alive")
        return now
    return logTime

if __name__ == "__main__":
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    log = logging.getLogger(__name__)
    stop = threading.Event()
    config = getConfig()
    #clusterMeta = getClusterMeta()
    #client = etcd3.client(host=config["etcdHost"], port=config["etcdPort"], timeout=config["requestTimeout"])
    log.info(f"Started.")
    main()

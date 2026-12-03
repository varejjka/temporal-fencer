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

def getConfig():
    return {
        "temporalLocalInstance": os.getenv("TEMPORAL_LOCAL_INSTANCE", None),
        "temporalNamespaces": [i.strip() for i in os.getenv("TEMPORAL_NAMESPACES", "default").split(",")],  # comma separated list
        "temporalClusterMeta": json.loads(os.getenv("TEMPORAL_CLUSTER_META", "{}")),  # example '{"active": "temporal-frontend", "temporal-b": "temporal-b-frontend"}'    
        "temporalHttpApiProto": os.getenv("TEMPORAL_HTTP_API_PROTO", "http"),
        "temporalHttpApiPort": os.getenv("TEMPORAL_HTTP_API_PORT", "7243"),
        "temporalGrpcPort": os.getenv("TEMPORAL_GRPC_PORT", "7233"),
        "etcdHost": os.getenv("ETCD_HOST", "temporal-haproxy"),
        "etcdPort": os.getenv("ETCD_PORT", "2379"),
        "checkInterval": int(os.getenv("CHECK_INTERVAL_SECONDS", "5")),
        "requestTimeout": int(os.getenv("REQUEST_TIMEOUT_SECONDS", "3")), # timeout for requests
        "logHeartbeatInterval": int(os.getenv("LOG_HEARTBEAT_INTERVAL_SECONDS", "300")),
        "dryRun": int(os.getenv("FENCE_DRY_RUN", "0")),
        "gracePeriod": int(os.getenv("FENCE_GRACE_PERIOD_SECONDS", "60")) # time to wait before fence attempt
    }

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

def logHeartBeat(logTime):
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

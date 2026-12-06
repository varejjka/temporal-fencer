import time
import os
import etcd3
import requests
import json
import signal
import sys
import threading
import logging
import grpc
import socket

def getConfig():
    return {
        "nodeId": int(os.getenv("NODE_ID", "")),    # number
        "temporalLocalInstance": os.getenv("TEMPORAL_LOCAL_CLUSTERNAME", None), # cluster meta name, not DNS name
        "temporalNamespaces": [i.strip() for i in os.getenv("TEMPORAL_NAMESPACES", "default").split(",")],  # comma separated list
        "temporalClusterMeta": json.loads(os.getenv("TEMPORAL_CLUSTER_META", "{}")),  # example '{"active": "temporal-frontend", "temporal-b": "temporal-b-frontend"}'
        "failoverUrl": os.getenv("FENCER_FAILOVER_URL", "http://temporal-failover"),
        "temporalGrpcPort": os.getenv("TEMPORAL_GRPC_PORT", "7233"),
        "etcdHost": os.getenv("ETCD_HOST", "temporal-haproxy"),
        "etcdPort": os.getenv("ETCD_PORT", "2379"),
        "haproxyMgmtService": os.getenv("FENCER_HAPROXY_MGMT_SERVICE", "temporal-haproxy-mgmt"),
        "haproxyMgmtPort": int(os.getenv("FENCER_HAPROXY_MGMT_PORT", "9999")),        
        "checkInterval": int(os.getenv("FENCER_CHECK_INTERVAL_SECONDS", "5")),
        "requestTimeout": int(os.getenv("FENCER_REQUEST_TIMEOUT_SECONDS", "3")), # timeout for requests
        "logHeartbeatInterval": int(os.getenv("FENCER_LOG_HEARTBEAT_INTERVAL_SECONDS", "300")),
        "dryRun": os.getenv("FENCE_DRY_RUN", "0") == "1",
        "extraUrls": [i.strip() for i in os.getenv("FENCER_EXTRA_HTTP_URLS", "https://yandex.ru").split(",") if i.strip()],
        "data": os.getenv("FENCER_DATA", "/fencer/data.json"),
        "forceUnfence": os.getenv("FENCER_FLUSH_DATA", "0") == "1",
        "gracePeriod": int(os.getenv("FENCER_GRACE_PERIOD_SECONDS", "60")) # time to wait before fence attempt
    }

def main():
    isolationTs = {}
    signal.signal(signal.SIGTERM, handleSigterm)
    lastHeartbeatLogTime = time.monotonic()
    socket.gethostbyname_ex(config["haproxyMgmtService"]) # exit if no haproxy mgmt service 
    while not stop.is_set():
        for namespace in config["temporalNamespaces"]:
            data = getData()
            if checkNsFenced(data=data, namespace=namespace): # if ns already fenced skip checks and continue fencing
                stopHaproxyFrontend(namespace=namespace, writeData=False)
                time.sleep(1)
                continue
            elif checkIsolation(): # if all checks failed          
                if not config["dryRun"]:
                    if isolationTs.get(namespace, 0) == 0:
                        isolationTs[namespace] = int(time.time())
                    else:
                        if int(time.time()) - isolationTs[namespace] > config["gracePeriod"]:
                            stopHaproxyFrontend(namespace=namespace, writeData=True)
                        else:
                            log.info(f"Will skip fence {namespace} due to grace period")
                else:
                    log.info(f"DRY RUN")
            else:   # if checks passed (not all failed)
                isolationTs[namespace] = 0
        lastHeartbeatLogTime = logHeartBeat(lastHeartbeatLogTime)
        stop.wait(config['checkInterval'])
    log.info("Got SIGTERM.")

def checkNsFenced(data: dict, namespace: str) -> bool:
    if data.get(namespace):  # if fencing active in data file
        log.info(f"Namespace {namespace} fenced in data file!")
        return True
    return False
           
def checkIsolation() -> bool:
    return not any(f() for f in (checkEtcd, checkFailover, checkRemoteTemporals, checkExtraUrls))

def checkEtcd() -> bool:
    try:
        client.put(f"/fencer/{config['nodeId']}/heartbeat", str(int(time.time())))
        return True
    except Exception as e:
        log.error(f"Etcd check failed with error {e}")
        return False

def checkRemoteTemporals() -> bool:
    for temporal in remoteTemporalInstances:
        addr = f"{temporal}:{config['temporalGrpcPort']}"
        if grpcCheck(addr):
            return True
    log.error("All remote temporal frontends unreachable")
    return False

def checkFailover() -> bool:
    try:
        r = requests.get(f"{config['failoverUrl']}", timeout=config["requestTimeout"])
        r.raise_for_status()
        return r.status_code == 200
    except requests.RequestException as e:
        log.error(f"Check failover {config['failoverUrl']} failed")
        return False

def checkExtraUrls() -> bool:
    for url in config['extraUrls']:
        try:
            r = requests.get(f"{url}", timeout=config["requestTimeout"])
            r.raise_for_status()
            return r.status_code == 200
        except requests.RequestException as e:
            log.warning(f"Check extra url {url} failed")
    log.error("All extra urls unreacheable")        
    return False
                
def handleSigterm(signum, frame):
    stop.set()

def logHeartBeat(logTime):
    now = time.monotonic()
    if now - logTime >= config["logHeartbeatInterval"]:
        log.info("I'm alive")
        return now
    return logTime

def grpcCheck(target) -> bool:
    try:
        with grpc.insecure_channel(target) as channel:
            call = channel.unary_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
                request_serializer=lambda _: b"",
                response_deserializer=lambda b: b,
            )
            call(None, timeout=config["requestTimeout"])
            return True
    except grpc.RpcError as e:
        log.warning(f"GRPC check failed for {target}")
        return False

def stopHaproxyFrontend(namespace: str, writeData: bool):
    log.info(f"Try to fence namespace {namespace}")
    payload = f"disable frontend {namespace};shutdown sessions server {namespace}/{config['temporalLocalInstance']}\n".encode("utf-8") 
    _, _, podIps = socket.gethostbyname_ex(config["haproxyMgmtService"])
    log.info(f"Haproxy pod ips: {podIps}")
    for ip in set(podIps):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(2.0)
                s.connect((ip, config["haproxyMgmtPort"]))
                s.sendall(payload)
                s.recv(4096)
            log.info(f"Fence request sent to {ip}")
            if writeData:
                writeFenceData(namespace)
        except OSError:
            log.error(f"Fence failed for namespace {namespace} on haproxy {ip}")

def initData():
    if not os.path.exists(config['data']) or config['forceUnfence']:
        data = {namespace: False for namespace in config["temporalNamespaces"]}
        with open(config['data'], 'w', encoding='utf-8') as f:
            json.dump(data, f)
        log.info("Data file initialized/flushed")

def getData():    
    with open(config['data'], 'r', encoding='utf-8') as f:
        data = json.load(f)
    return data

def writeFenceData(namespace): # read and change ns fence status
    data = getData()
    data[namespace] = True      
    with open(config['data'], 'w', encoding='utf-8') as f:
        json.dump(data, f)
    log.info(f"Write fence to data file for {namespace}")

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
    remoteTemporalInstances = [v for v in config["temporalClusterMeta"].values()]
    remoteTemporalInstances.remove(config["temporalClusterMeta"][config["temporalLocalInstance"]])
    client = etcd3.client(host=config["etcdHost"], port=config["etcdPort"], timeout=config["requestTimeout"])
    initData()
    log.info(f"Started.")
    main()

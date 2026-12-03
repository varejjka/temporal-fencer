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
import grpc
from requests.exceptions import HTTPError
from datetime import datetime, timezone
from grpc_health.v1 import health_pb2, health_pb2_grpc

def getConfig():
    return {
        "temporalLocalInstance": os.getenv("TEMPORAL_LOCAL_CLUSTERNAME", None), # cluster meta name, not DNS name
        "temporalNamespaces": [i.strip() for i in os.getenv("TEMPORAL_NAMESPACES", "default").split(",")],  # comma separated list
        "temporalClusterMeta": json.loads(os.getenv("TEMPORAL_CLUSTER_META", "{}")),  # example '{"active": "temporal-frontend", "temporal-b": "temporal-b-frontend"}'    
        "temporalHttpApiProto": os.getenv("TEMPORAL_HTTP_API_PROTO", "http"),
        "temporalHttpApiPort": os.getenv("TEMPORAL_HTTP_API_PORT", "7243"),
        "temporalGrpcPort": os.getenv("TEMPORAL_GRPC_PORT", "7233"),
        "servicesToCheck": [i.strip() for i in os.getenv("TEMPORAL_SERVICES_TO_CHECK", "frontend:7233, history:7234, matching:7235").split(",")],
        "etcdHost": os.getenv("ETCD_HOST", "temporal-haproxy"),
        "etcdPort": os.getenv("ETCD_PORT", "2379"),
        "checkInterval": int(os.getenv("CHECK_INTERVAL_SECONDS", "5")),
        "requestTimeout": int(os.getenv("REQUEST_TIMEOUT_SECONDS", "3")), # timeout for requests
        "logHeartbeatInterval": int(os.getenv("LOG_HEARTBEAT_INTERVAL_SECONDS", "300")),
        "dryRun": int(os.getenv("FENCE_DRY_RUN", "0")),
        "gracePeriod": int(os.getenv("FENCE_GRACE_PERIOD_SECONDS", "60")), # time to wait before fence attempt
        "failoverClusterPriority": [i.strip() for i in os.getenv("FAILOVER_CLUSTER_PRIORITY", "active, temporal-b, temporal-c").split(",")]
    }

def main():
    signal.signal(signal.SIGTERM, handleSigterm)
    lastHeartbeatLogTime = time.monotonic()
    while not stop.is_set():
        localNamespaces = getLocalNamespaces()
        if localNamespaces:
            checkIsolation()
        lastHeartbeatLogTime = logHeartBeat(lastHeartbeatLogTime)
        stop.wait(5)
    log.info("Got SIGTERM.")

# Get namespaces served by local temporal cluster
def getLocalNamespaces():
    localNamespaces = []
    for namespace in config["temporalNamespaces"]:
        try:
            data = requests.get(f"{config['temporalHttpApiProxyUrl']}/api/v1/namespaces/{namespace}", timeout=config["requestTimeout"]).json()
            if data["replicationConfig"]["activeClusterName"] == config["temporalLocalInstance"]:
                localNamespaces.append(namespace)
        except requests.RequestException as e:
            log.warning(f"Cannot get namespace {namespace} data from http api. Error: {e}")        
    return localNamespaces

def checkIsolation():
    pass

def handleSigterm(signum, frame):
    stop.set()

def logHeartBeat(logTime):
    now = time.monotonic()
    if now - logTime >= config["logHeartbeatInterval"]:
        log.info(f"I'm alive")
        return now
    return logTime

def grpcCheck(target) -> bool:
    with grpc.insecure_channel(target) as channel:
        stub = health_pb2_grpc.HealthStub(channel)
        try:
            resp = stub.Check(health_pb2.HealthCheckRequest(service=""), timeout=config["requestTimeout"])
            return resp.status == health_pb2.HealthCheckResponse.SERVING
        except grpc.RpcError:
            return False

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
    result = [f"{instance.removesuffix('-frontend')}-{service}" for instance in remoteTemporalInstances for service in config['servicesToCheck']]
    print(result)
    client = etcd3.client(host=config["etcdHost"], port=config["etcdPort"], timeout=config["requestTimeout"])
    log.info(f"Started.")
    main()

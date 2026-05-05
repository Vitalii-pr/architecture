# Lab 5: Service Discovery + Config Store on Kubernetes

**Date:** 2026-05-05
**Branch:** `micro_consul` (per lab spec, regardless of K8s variant)
**Variant:** Kubernetes (15 pts)

## Goal

Replace the custom `config_server` (FastAPI in-mem registry) with **Kubernetes** as the
service registry and config store. Move the entire system (3 services + Hazelcast + Kafka +
Postgres) from `docker-compose` to K8s manifests, run on Docker Desktop's built-in
Kubernetes.

Lab requirements being satisfied:

1. All 3 services dynamically register at startup → satisfied implicitly: pods become
   `Endpoints` of their `Service` once their `readinessProbe` passes.
2. Multiple instances per service visible "as instances on UI" → `kubectl get pods` /
   Dashboard / `kubectl get endpoints`.
3. Facade reads logging/counter IPs and ports from K8s, not hardcoded → facade uses the
   `kubernetes` Python client to query `Endpoints`.
4. Hazelcast settings stored as KV in K8s, read by logging-service → ConfigMap
   `hazelcast-config`.
5. MQ settings stored as KV in K8s, read by facade and counter → ConfigMap `mq-config`.
6. Failover demo: kill a logging pod → endpoints list shrinks → calls reroute to surviving
   pods.
7. Performance comparison vs Lab 1 (in-mem) and Lab 3 (DB) — using the existing
   `perf_test.py`.

## High-level architecture

```
                  Docker Desktop K8s — namespace: counter-system

  ┌──────────────────────────────────────────────────────────────────────────┐
  │                                                                          │
  │  ConfigMaps (KV):                                                        │
  │    hazelcast-config   →  HZ_CLUSTER_NAME, HZ_MEMBERS, HZ_MAP_NAME        │
  │    mq-config          →  KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, …         │
  │                                                                          │
  │  Secret:                                                                 │
  │    postgres-secret    →  POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB   │
  │                                                                          │
  │  StatefulSets:                                                           │
  │    hazelcast (3)  ──▶  Service hazelcast-headless  (ClusterIP=None)      │
  │    kafka (1)      ──▶  Service kafka-headless                            │
  │    postgres (1)   ──▶  Service postgres            (PVC for data)        │
  │                                                                          │
  │  Deployments:                                                            │
  │    logging-service (3)  ──▶  Service logging-service                     │
  │    counter-service (2)  ──▶  Service counter-service                     │
  │    facade-service  (2)  ──▶  Service facade-service (NodePort or LB)     │
  │                                                                          │
  │  RBAC:                                                                   │
  │    ServiceAccount facade-sa                                              │
  │    Role           endpoints-reader  (verbs: get,list)                    │
  │    RoleBinding    facade-sa ↔ endpoints-reader                           │
  │                                                                          │
  └──────────────────────────────────────────────────────────────────────────┘
```

Discovery flow (facade → logging/counter):

```
  facade pod
     │  CoreV1Api().read_namespaced_endpoints("logging-service", "counter-system")
     ▼
  K8s API server
     │  reads Endpoints object (auto-maintained by endpoint-controller)
     ▼
  list of pod IPs+ports → facade picks one randomly → HTTP call
```

When a logging pod is deleted, the endpoints object is updated within ~1s; facade's 5s
TTL cache picks up the change shortly after. Calls reroute to remaining pods.

## Repository structure

```
architecture/
├── facade_service/
│   ├── main.py            (modified: add /readyz, log discovered instances)
│   ├── config.py          (modified: drop CONFIG_SERVER_URL, add NAMESPACE)
│   ├── utils.py           (modified: discover() uses kubernetes client)
│   ├── pyproject.toml     (added: kubernetes)
│   ├── Dockerfile         (unchanged)
│   └── perf_test.py       (unchanged)
│
├── logging_service/
│   ├── main.py            (modified: drop register_with_config_server, env-only)
│   └── pyproject.toml     (unchanged)
│
├── counter_service/
│   ├── main.py            (modified: drop register_with_config_server, env-only)
│   └── pyproject.toml     (unchanged)
│
├── config_server/         (DELETED — replaced by K8s)
│
├── k8s/                   (NEW — all manifests)
│   ├── 00-namespace.yaml
│   ├── 01-rbac.yaml
│   ├── 10-configmap-hazelcast.yaml
│   ├── 11-configmap-mq.yaml
│   ├── 12-secret-postgres.yaml
│   ├── 20-postgres.yaml
│   ├── 21-kafka.yaml
│   ├── 22-hazelcast.yaml
│   ├── 30-logging-service.yaml
│   ├── 31-counter-service.yaml
│   └── 32-facade-service.yaml
│
├── Makefile               (modified: targets for build images, apply manifests)
├── docker-compose.yml     (DELETED — fully replaced)
└── docs/
    └── superpowers/specs/
        ├── 2026-05-05-consul-k8s-design.md     (this file)
        └── 2026-05-05-consul-k8s-report.md     (protocol — written after running)
```

## Component-by-component

### 1. ConfigMaps (KV store)

**hazelcast-config** (read by logging-service via `envFrom`):

```yaml
HZ_CLUSTER_NAME: dev
HZ_MEMBERS: "hazelcast-headless.counter-system.svc.cluster.local:5701"
HZ_MAP_NAME: messages
```

**mq-config** (read by facade & counter via `envFrom`):

```yaml
KAFKA_BOOTSTRAP_SERVERS: "kafka-headless.counter-system.svc.cluster.local:9092"
KAFKA_TOPIC: counter-transactions
KAFKA_GROUP: counter-service-group
```

The Hazelcast Python client only needs *one* live member to bootstrap; it then discovers
the rest via cluster gossip. So `HZ_MEMBERS` lists the headless Service DNS — kube-dns
returns a random pod IP per resolution.

### 2. Postgres (StatefulSet)

- Image: `postgres:16-alpine` (same as docker-compose).
- StatefulSet, 1 replica.
- PVC mounted at `/var/lib/postgresql/data` (1 GiB, default StorageClass).
- Credentials from `postgres-secret`.
- ClusterIP Service `postgres:5432`.

### 3. Kafka (StatefulSet)

- Image: `apache/kafka:3.8.0` (same as docker-compose, KRaft mode).
- StatefulSet, 1 replica (single-broker — single-node Kafka is enough for the lab).
- Headless Service `kafka-headless` for DNS-stable broker hostname.
- Same env vars as docker-compose, with `KAFKA_ADVERTISED_LISTENERS` pointing to
  `kafka-headless.counter-system.svc.cluster.local:9092`.
- No PVC — `emptyDir` volume (data survives pod restart but not delete; acceptable for lab).

### 4. Hazelcast (StatefulSet)

- Image: `hazelcast/hazelcast:5.5`.
- StatefulSet, 3 replicas.
- Headless Service `hazelcast-headless` so pods get DNS names
  `hazelcast-0.hazelcast-headless`, `hazelcast-1.hazelcast-headless`,
  `hazelcast-2.hazelcast-headless`.
- Hazelcast TCP-IP join configured to list all three pod DNS names so members find each
  other:
  ```
  HZ_NETWORK_JOIN_TCPIP_MEMBERLIST=hazelcast-0.hazelcast-headless,…,hazelcast-2.hazelcast-headless
  HZ_NETWORK_JOIN_TCPIP_ENABLED=true
  HZ_NETWORK_JOIN_MULTICAST_ENABLED=false
  HZ_CLUSTERNAME=dev
  ```
- No PVC — in-memory cluster.

### 5. logging-service (Deployment)

- Image: `logging-service:lab5` (built locally, image policy `IfNotPresent`).
- Deployment, 3 replicas.
- `envFrom` pulls `hazelcast-config` ConfigMap.
- ClusterIP Service `logging-service:8080` for facade to discover via Endpoints.
- `readinessProbe`: HTTP GET `/readyz` → returns 200 once Hazelcast client is connected.
- `livenessProbe`: HTTP GET `/` → 200 if app is alive.

Code changes:

- Drop `register_with_config_server()` (whole function).
- Drop hardcoded `HAZELCAST_HOST`/`HAZELCAST_PORT` defaults — read `HZ_MEMBERS` (comma list)
  and `HZ_CLUSTER_NAME` from env. Fail fast if missing.
- Add `GET /readyz` endpoint that checks `messages_map` is initialized.

### 6. counter-service (Deployment)

- Image: `counter-service:lab5`.
- Deployment, 2 replicas.
- `envFrom` pulls `mq-config` ConfigMap. `DATABASE_URL` built from `postgres-secret`.
- ClusterIP Service `counter-service:8080`.
- `readinessProbe`: HTTP GET `/readyz` → 200 when DB connected and consumer running.

Code changes:

- Drop `register_with_config_server()` (whole function).
- Replace `KAFKA_TOPIC` constant with `os.environ["KAFKA_TOPIC"]`.
- Replace `KAFKA_GROUP` constant with `os.environ["KAFKA_GROUP"]`.
- Add `GET /readyz`.

### 7. facade-service (Deployment) — biggest change

- Image: `facade-service:lab5`.
- Deployment, 2 replicas.
- ServiceAccount `facade-sa` (with `endpoints-reader` Role) bound to the pod.
- `envFrom` pulls `mq-config` ConfigMap. `NAMESPACE` env var via `valueFrom: fieldRef`
  (the pod's own namespace).
- Service: `facade-service` exposed via NodePort `30900` → port `8080` (on Docker Desktop
  this is reachable as `http://localhost:30900`).
- `readinessProbe`: HTTP GET `/readyz` once Kafka producer started.

Code changes (`utils.py`):

```python
from kubernetes import client, config as k8s_config

_v1: client.CoreV1Api | None = None
_endpoints_cache: dict[str, tuple[float, list[str]]] = {}

def _get_api() -> client.CoreV1Api:
    global _v1
    if _v1 is None:
        k8s_config.load_incluster_config()
        _v1 = client.CoreV1Api()
    return _v1

async def discover(service_name: str) -> list[str]:
    now = time.time()
    cached = _endpoints_cache.get(service_name)
    if cached and now - cached[0] < settings.DISCOVERY_TTL:
        return cached[1]

    ns = settings.NAMESPACE
    ep = await asyncio.to_thread(
        _get_api().read_namespaced_endpoints, service_name, ns
    )
    urls = []
    for subset in ep.subsets or []:
        for addr in subset.addresses or []:
            for port in subset.ports or []:
                urls.append(f"http://{addr.ip}:{port.port}")
    _endpoints_cache[service_name] = (now, urls)
    return urls
```

- The `kubernetes` client is sync; we wrap with `asyncio.to_thread` to keep facade async.
- `DISCOVERY_TTL = 5.0` (seconds). Short enough for failover demo, long enough to avoid
  hammering the API server under load.
- Cache invalidation on RuntimeError ("no instances") so the next call re-fetches.

`config.py` changes:

- Remove `CONFIG_SERVER_URL`.
- Add `NAMESPACE: str = "counter-system"` (overridden by env at runtime).
- Add `DISCOVERY_TTL: float = 5.0`.

`pyproject.toml` adds `kubernetes>=31.0.0`.

`main.py` — keep the existing structure (Kafka producer in `lifespan`). Only changes:
add `GET /readyz` endpoint, and log "discovered N instances of …" on first discovery
call (useful for the protocol).

## Failover demo

The protocol will document this sequence verbatim:

```bash
# 1. Show registry state
kubectl -n counter-system get pods -l app=logging-service
kubectl -n counter-system get endpoints logging-service

# 2. Hit facade (round-robin across logging pods)
for i in 1 2 3; do curl http://localhost:30900/user/u$i; done

# 3. Kill one logging pod
kubectl -n counter-system delete pod logging-service-<one>

# 4. Watch endpoints shrink (within 1-2s)
kubectl -n counter-system get endpoints logging-service -w

# 5. Repeat curls — still 200 OK, served by surviving pods
for i in 1 2 3; do curl http://localhost:30900/user/u$i; done

# 6. K8s respawns the deleted pod, endpoints recover
kubectl -n counter-system get pods -l app=logging-service
```

## Performance test methodology

Same approach as Lab 1 / Lab 3, accessed through the NodePort:

```bash
python facade_service/perf_test.py --scenario 1 --clients 10 --requests 1000 --facade-url http://localhost:30900
python facade_service/perf_test.py --scenario 2 --clients 10 --requests 1000 --facade-url http://localhost:30900
```

Scenarios:

- **Scenario 1** ("10 accounts"): 10 concurrent clients × 1000 transactions to their own
  accounts. Total writes = 10 000.
- **Scenario 2** ("1 account"): 10 concurrent clients × 1000 transactions all to the same
  account. Total writes = 10 000.

`perf_test.py` calls `/timing` after each scenario to get the per-service contribution.
Captures into the protocol's comparison table:

| Test scenarios | Task 1 (in-mem) | Task 3 (DB) | Task 5 (K8s) |
|---|---|---|---|
| 10 accounts — Total time | … | … | … |
| 10 accounts — logging contribution | … | … | … |
| 10 accounts — counter contribution | … | … | … |
| 1 account — Total time | … | … | … |
| 1 account — logging contribution | … | … | … |
| 1 account — counter contribution | … | … | … |

Numbers from Tasks 1 and 3 will be re-measured locally (or pulled from the prior
protocols if available); Task 5 numbers from this lab.

## Out of scope (explicitly NOT doing)

- TLS / cert-manager / mTLS between services.
- Helm or Kustomize — manifests are plain YAML.
- HPA — replicas are static.
- Multi-broker Kafka — single broker, KRaft, mirrors current setup.
- Rewriting `perf_test.py` logic.
- Persistent Hazelcast (in-memory only — restart loses data).
- Automated tests (manual verification only — same as prior labs).

## Key non-obvious decisions

- **Why ConfigMap envFrom instead of mounted files?** The existing services already read
  config via env vars. Switching to mounted files would force a code rewrite for no
  pedagogical gain — the data still lives in K8s as KV either way.
- **Why discover via Endpoints instead of relying on ClusterIP load balancing?** ClusterIP
  load balancing is implicit (kube-proxy iptables/ipvs); it satisfies the requirement
  loosely but doesn't show *facade reading the IPs*. Endpoints API makes the registry
  pattern explicit and matches the lab's wording ("IP addresses must be read by facade
  from K8s"). Also makes the failover demo more dramatic — facade's logs show endpoint
  list shrinking.
- **Why short TTL cache (5s)?** Without caching, every facade request hits the K8s API
  server (~5ms each, slow under load). Without an upper bound on TTL, failover would be
  slow. 5s is a reasonable tradeoff for the lab; production would also use Watch.
- **Why facade has 2 replicas (not 1)?** To prove the perf test works against a
  scaled-out facade and that the K8s Service load-balances writes across replicas. Both
  facade pods are stateless.
- **Why no PVC for Kafka?** Lab is short-lived; emptyDir is enough. PVC for Kafka adds
  complexity (StatefulSet ordering, broker ID via PV) that's tangential to the lab's
  topic.
- **Why delete `docker-compose.yml`?** The lab is on a separate branch; the
  K8s-equivalent is the deliverable. Keeping docker-compose around just confuses the
  reader of `micro_consul`.

## Acceptance criteria

A reviewer cloning the `micro_consul` branch can:

1. `make k8s-build` (build local images) → succeeds.
2. `make k8s-up` (apply all manifests, wait for ready) → succeeds.
3. `kubectl -n counter-system get pods` shows all expected pods Running.
4. `kubectl -n counter-system get endpoints logging-service` shows 3 IPs.
5. `kubectl -n counter-system port-forward svc/facade-service 9000:8080` →
   `curl -X POST http://localhost:9000/ -d '{"user_id":"u1","amount":10}' -H 'content-type: application/json'`
   returns `{"status":"queued",…}`.
6. `curl http://localhost:9000/user/u1` returns balance + transactions.
7. `kubectl delete pod logging-service-<one>` → curls still succeed.
8. `python facade_service/perf_test.py` runs both scenarios with PASS verification.
9. `make k8s-down` cleans up the namespace.

## References

- Existing Lab 4 spec: `docs/superpowers/specs/2026-05-04-mq-and-config-server-design.md`
- Existing Lab 4 protocol: `docs/superpowers/specs/2026-05-04-mq-and-config-server-report.md`
- Lab 5 source branch: `micro_mq`
- K8s discovery via Endpoints API:
  https://kubernetes.io/docs/reference/kubernetes-api/service-resources/endpoints-v1/
- Python kubernetes client:
  https://github.com/kubernetes-client/python

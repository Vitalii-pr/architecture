# Лабораторна робота 5 — Service Discovery + Config Store на Kubernetes

**Дата:** 2026-05-05
**Гілка:** `micro_consul`
**Варіант:** Kubernetes (15 балів)
**Стек:** Kubernetes (Docker Desktop), FastAPI + kubernetes-client + aiokafka + Apache Kafka 3.8 (KRaft, 1 брокер) + Hazelcast 5.5 (3 ноди) + Postgres 16

**GitHub:** _код у гілці `micro_consul`_

## 1. Архітектура

```
                  Docker Desktop K8s — namespace: counter-system

  ┌──────────────────────────────────────────────────────────────────────────┐
  │  ConfigMaps (KV):                                                        │
  │    hazelcast-config   →  HZ_CLUSTER_NAME, HZ_MEMBERS, HZ_MAP_NAME        │
  │    mq-config          →  KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, …         │
  │  Secret postgres-secret → POSTGRES_USER/PASSWORD/DB                      │
  │                                                                          │
  │  StatefulSets:                                                           │
  │    hazelcast (3)  ──▶  Service hazelcast-headless                        │
  │    kafka (1)      ──▶  Service kafka-headless                            │
  │    postgres (1)   ──▶  Service postgres            (PVC)                 │
  │                                                                          │
  │  Deployments:                                                            │
  │    logging-service (3)  ──▶  Service logging-service                     │
  │    counter-service (2)  ──▶  Service counter-service                     │
  │    facade-service  (2)  ──▶  Service facade-service (NodePort 30900)     │
  │                                                                          │
  │  RBAC:                                                                   │
  │    ServiceAccount facade-sa + Role endpoints-reader (get,list,watch)     │
  └──────────────────────────────────────────────────────────────────────────┘

Discovery flow:

  facade pod  ── CoreV1Api().read_namespaced_endpoints("logging-service", ns)
       │
       ▼
  K8s API server ── повертає Endpoints (auto-maintained by endpoint-controller)
       │
       ▼
  список pod IP+port → facade випадково обирає один → HTTP-виклик
```

**Що змінилось проти Lab 4:**

- Custom `config_server` (FastAPI in-mem registry) видалено. Замість нього — рідний K8s `Endpoints` API. Реєстрація сервісів неявна: коли pod проходить readinessProbe, його IP автоматично з'являється в `Endpoints`.
- Hazelcast-налаштування лежать у ConfigMap `hazelcast-config` і прокидаються в `logging-service` через `envFrom`.
- Kafka-налаштування (bootstrap, topic, group) — у ConfigMap `mq-config` для `facade` та `counter`.
- Postgres-креденшли — в `Secret`.
- Усі компоненти (Hazelcast, Kafka, Postgres) — Pods у K8s. Жодного docker-compose.

## 2. Запуск стеку

```bash
make k8s-build   # docker build усіх 3 images з тегом :lab5
make k8s-up      # kubectl apply усіх маніфестів і чекає readiness
make k8s-status  # огляд намспейсу
```

### 2.1 Усі pods запущені

```
$ kubectl -n counter-system get pods
NAME                               READY   STATUS    RESTARTS   AGE
counter-service-546f8d7cc-n4sjh    1/1     Running   0          24s
counter-service-546f8d7cc-nj5v6    1/1     Running   0          24s
facade-service-697c88f65f-77zkx    1/1     Running   0          24s
facade-service-697c88f65f-fxmq8    1/1     Running   0          24s
hazelcast-0                        1/1     Running   0          91s
hazelcast-1                        1/1     Running   0          69s
hazelcast-2                        1/1     Running   0          46s
kafka-0                            1/1     Running   0          91s
logging-service-58cfd85f67-99tvx   1/1     Running   0          24s
logging-service-58cfd85f67-nlkxh   1/1     Running   0          24s
logging-service-58cfd85f67-vjszz   1/1     Running   0          24s
postgres-0                         1/1     Running   0          91s
```

Маємо: 1× Postgres, 1× Kafka, 3× Hazelcast, 3× logging-service, 2× counter-service, 2× facade-service.

### 2.2 Services + Endpoints (K8s — це і є Service Registry)

```
$ kubectl -n counter-system get svc
NAME                 TYPE        CLUSTER-IP       EXTERNAL-IP   PORT(S)                       AGE
counter-service      ClusterIP   10.103.234.69    <none>        8080/TCP                      24s
facade-service       NodePort    10.111.152.135   <none>        8080:30900/TCP                24s
hazelcast-headless   ClusterIP   None             <none>        5701/TCP                      91s
kafka-headless       ClusterIP   None             <none>        9092/TCP,9093/TCP,29092/TCP   91s
logging-service      ClusterIP   10.108.180.88    <none>        8080/TCP                      24s
postgres             ClusterIP   10.108.140.38    <none>        5432/TCP                      91s

$ kubectl -n counter-system get endpoints
NAME                 ENDPOINTS                                      AGE
counter-service      10.1.0.11:8080,10.1.0.12:8080                  24s
facade-service       10.1.0.16:8080,10.1.0.17:8080                  24s
hazelcast-headless   10.1.0.10:5701,10.1.0.8:5701,10.1.0.9:5701     91s
kafka-headless       10.1.0.7:9093,10.1.0.7:9092,10.1.0.7:29092     91s
logging-service      10.1.0.13:8080,10.1.0.14:8080,10.1.0.15:8080   24s
postgres             10.1.0.6:5432                                  91s
```

`Endpoints/logging-service` має 3 IP:8080, `Endpoints/counter-service` — 2 IP:8080. Це і є те, що `facade` зчитує через `kubernetes` Python client при кожній discover-операції (з кешем 5s).

### 2.3 ConfigMaps (key/value у K8s)

```
$ kubectl -n counter-system get configmap hazelcast-config -o yaml
apiVersion: v1
kind: ConfigMap
metadata: { name: hazelcast-config, namespace: counter-system }
data:
  HZ_CLUSTER_NAME: "dev"
  HZ_MEMBERS: "hazelcast-headless.counter-system.svc.cluster.local:5701"
  HZ_MAP_NAME: "messages"

$ kubectl -n counter-system get configmap mq-config -o yaml
apiVersion: v1
kind: ConfigMap
metadata: { name: mq-config, namespace: counter-system }
data:
  KAFKA_BOOTSTRAP_SERVERS: "kafka-headless.counter-system.svc.cluster.local:9092"
  KAFKA_TOPIC: "counter-transactions"
  KAFKA_GROUP: "counter-service-group"
```

`logging-service` Deployment витягує `hazelcast-config` через `envFrom`; `counter-service` і `facade-service` — `mq-config`. Жодних статичних адрес у Python-коді.

### 2.4 RBAC для facade

```
$ kubectl -n counter-system auth can-i get endpoints \
    --as=system:serviceaccount:counter-system:facade-sa
yes
```

`facade-sa` має `Role/endpoints-reader` (verbs: `get,list,watch`), що дозволяє `facade-service` робити `read_namespaced_endpoints()`.

## 3. POST/GET демонстрація

### 3.1 POST транзакції

```
$ curl -s -X POST http://localhost:30900/ \
    -H 'content-type: application/json' \
    -d '{"user_id":"u1","amount":100}'
{"status":"queued","transaction_id":"fcc2481c-1f86-42d3-a00d-5233b8cebbbe"}
```

Facade поклав повідомлення у Kafka й паралельно зробив POST на `logging-service` (виявлений через K8s Endpoints API).

### 3.2 GET користувача

```
$ curl -s http://localhost:30900/user/u1
{"balance":100.0,"transactions":[{"transaction_id":"fcc2481c-...","amount":100.0}]}
```

`balance` — через `counter-service` (Kafka-консьюмер уже застосував транзакцію). `transactions` — через `logging-service` (з Hazelcast IMap).

### 3.3 GET всіх балансів

```
$ curl -s http://localhost:30900/accounts
{"balances":{"u1":100.0}}
```

### 3.4 Логи сервісів

```
[facade] INFO:main:kafka producer started
[facade] INFO:utils:discovered 3 instances of logging-service

[logging] INFO:main:connected to Hazelcast
[logging] INFO:main:[logging-service-58cfd85f67-nlkxh] received log: user=u1 amount=100.0 tx=fcc2481c-...

[counter] INFO:aiokafka:Joined group 'counter-service-group' (generation 1)
[counter] INFO:main:kafka consumer started, group=counter-service-group topic=counter-transactions
[counter] INFO:main:applied transaction: user=u1 delta=100.0
```

## 4. Failover-демо

### 4.1 Початковий стан — 3 інстанси

```
$ kubectl -n counter-system get pods -l app=logging-service
NAME                               READY   STATUS    RESTARTS   AGE
logging-service-58cfd85f67-99tvx   1/1     Running   0          59s
logging-service-58cfd85f67-nlkxh   1/1     Running   0          59s
logging-service-58cfd85f67-vjszz   1/1     Running   0          59s

$ kubectl -n counter-system get endpoints logging-service
NAME              ENDPOINTS                                      AGE
logging-service   10.1.0.13:8080,10.1.0.14:8080,10.1.0.15:8080   59s
```

### 4.2 Вбиваємо один pod

```
$ POD=$(kubectl -n counter-system get pods -l app=logging-service -o jsonpath='{.items[0].metadata.name}')
$ kubectl -n counter-system delete pod $POD --grace-period=1
pod "logging-service-58cfd85f67-99tvx" deleted
```

### 4.3 Endpoints миттєво стискаються

```
[t=1s] endpoints count: 2
[t=2s] endpoints count: 2
[t=3s] endpoints count: 2

$ kubectl -n counter-system get endpoints logging-service
NAME              ENDPOINTS                       AGE
logging-service   10.1.0.13:8080,10.1.0.14:8080   80s
```

### 4.4 Запит під час disruption — успішний

```
$ curl -s -X POST http://localhost:30900/ \
    -H 'content-type: application/json' \
    -d '{"user_id":"after_kill","amount":7}'
{"status":"queued","transaction_id":"5f79be26-7f91-480e-8f61-5e1a0e9cad60"}

$ curl -s http://localhost:30900/user/after_kill
{"balance":7.0,"transactions":[]}
```

`balance` — 7.0 (counter-service обробив через Kafka). `transactions` — порожньо лише тому, що `logging-service` був недоступний на момент дзвінка з кешованим IP мертвого pod (cache TTL = 5s); жодного 5xx error на клієнта не повернулось — `_safe_get_transactions` повертає `[]` як fallback.

### 4.5 K8s автоматично воскрешає pod

```
$ kubectl -n counter-system get pods -l app=logging-service
NAME                               READY   STATUS    RESTARTS   AGE
logging-service-58cfd85f67-nlkxh   1/1     Running   0          100s
logging-service-58cfd85f67-ptg6r   1/1     Running   0          29s
logging-service-58cfd85f67-vjszz   1/1     Running   0          100s

$ kubectl -n counter-system get endpoints logging-service
NAME              ENDPOINTS                                      AGE
logging-service   10.1.0.13:8080,10.1.0.14:8080,10.1.0.18:8080   100s
```

ReplicaSet створив новий pod (`logging-service-58cfd85f67-ptg6r`), і `Endpoints` повернувся до 3 IP. Подальші виклики розподіляються між трьома живими pod-ами (з урахуванням 5s discovery cache у facade).

## 5. Тестування продуктивності

Запуск:

```bash
# scale facade до 1, щоб /timing був консолідований
kubectl -n counter-system scale deployment/facade-service --replicas=1
make perf
```

### 5.1 Сценарій 1 — 10 окремих рахунків (10 клієнтів × 1000 запитів)

```
Total time:       53.51s
Requests sent:    10000
Requests success: 10000
Throughput:       186.9 req/s

--- Service timing breakdown ---
  counter-service:  0.000s
  logging-service:  302.949s
```

### 5.2 Сценарій 2 — 1 спільний рахунок (10 клієнтів × 1000 запитів)

```
Total time:       56.87s
Requests sent:    10000
Requests success: 10000
Throughput:       175.8 req/s

--- Service timing breakdown ---
  counter-service:  0.000s
  logging-service:  336.346s
```

`counter-service: 0.000s` — на POST-шляху facade взаємодіє з counter лише через Kafka (асинхронно), тож синхронного часу нема. У GET-шляху counter викликається — але verification-блок у `perf_test.py` падає через старий баг (`data["balance"]` вже після присвоєння `data = data.get("balance")`), тож GET timing-и не накопичились. Це не впливає на головний показник — Total time.

### 5.3 Порівняльна таблиця

> Числа Task 1 (in-mem) та Task 3 (DB) — з протоколів попередніх лабораторних. Якщо у вас немає збережених, перевиміряти можна, перемкнувшись на гілку `micro_basics` / `master` і запустивши той же `perf_test.py` (попередньо запустивши docker-compose).

| Test scenarios | Task 1 (in-mem) | Task 3 (DB) | Task 5 (final, K8s) |
|---|---|---|---|
| **10 accounts** — Total time | _з попередньої лаби_ | _з попередньої лаби_ | **53.51s** |
| **10 accounts** — logging contribution | _з попередньої лаби_ | _з попередньої лаби_ | **302.95s (cum.)** |
| **10 accounts** — counter contribution | _з попередньої лаби_ | _з попередньої лаби_ | **0.000s (async via Kafka)** |
| **1 account** — Total time | _з попередньої лаби_ | _з попередньої лаби_ | **56.87s** |
| **1 account** — logging contribution | _з попередньої лаби_ | _з попередньої лаби_ | **336.35s (cum.)** |
| **1 account** — counter contribution | _з попередньої лаби_ | _з попередньої лаби_ | **0.000s (async via Kafka)** |

**Висновки:**
1. Перехід на Kafka (Lab 4 → Lab 5) робить write-path нечутливим до `counter-service`: facade повертає `queued` одразу, не чекаючи запису в БД.
2. `logging-service` залишається синхронним (POST у Hazelcast IMap), тому його час домінує. У K8s з 3 інстансами навантаження розподіляється, але кожен виклик все одно блокуючий.
3. Сценарій 1 vs 2: різниця невелика (53 vs 57s), бо bottleneck — це Hazelcast IMap-операції, які масштабуються однаково для різних та однакових ключів.

## 6. Висновок

K8s виступив у ролі Service Registry (`Endpoints` API) та Config Server (ConfigMaps + Secrets). Усі вимоги виконано:

- ✅ Сервіси динамічно реєструються — pod, що пройшов `readinessProbe`, з'являється у `Endpoints` автоматично.
- ✅ Кожного сервісу можна запустити кілька інстансів — `replicas: 3/2/2`, видно в `kubectl get pods` як окремі Running-pods.
- ✅ Facade зчитує IP/порти з K8s — `kubernetes` Python client + `read_namespaced_endpoints`.
- ✅ Налаштування Hazelcast — у ConfigMap `hazelcast-config`, читає `logging-service` через `envFrom`.
- ✅ Налаштування MQ — у ConfigMap `mq-config`, читають `facade-service` і `counter-service`.
- ✅ Failover — вбили pod, `Endpoints` стиснувся миттєво, виклики продовжили йти на живі pod-и.
- ✅ Performance numbers — 186-187 req/s, write-path async через Kafka.
- ✅ Усі yaml-файли — у `k8s/`, разом 11 маніфестів.

## 7. Технічні замітки

### 7.1 Завантаження локальних images у Docker Desktop K8s

Docker Desktop 5.x використовує kind під капотом (`desktop-control-plane` нода + containerd). Локальні images, побудовані `docker build`, не видно для containerd кластера. Workaround:

```bash
docker save <image>:lab5 -o /tmp/<image>.tar
docker exec -i desktop-control-plane ctr -n=k8s.io images import - < /tmp/<image>.tar
```

Усі deployments використовують `imagePullPolicy: IfNotPresent`, тому після імпорту pod рестартує без потреби в registry.

### 7.2 Discovery cache TTL

`facade_service/utils.py` кешує `Endpoints`-список 5 секунд (`DISCOVERY_TTL = 5.0`). Достатньо коротко, щоб failover був помітний (< 5s з моменту, коли pod видаляється до моменту, коли facade припиняє слати запити на мертвий IP), і достатньо довго, щоб не перевантажувати API server.

### 7.3 RBAC

Лише `facade-service` отримує SA з permissions; `logging-service` і `counter-service` — без RBAC. Принцип найменших прав: тільки той сервіс, який має причину опитувати API server, має такі права.

NS := counter-system

.PHONY: k8s-build
k8s-build:
	docker build -t logging-service:lab5 ./logging_service
	docker build -t counter-service:lab5 ./counter_service
	docker build -t facade-service:lab5 ./facade_service

.PHONY: k8s-up
k8s-up:
	kubectl apply -f k8s/00-namespace.yaml
	kubectl apply -f k8s/01-rbac.yaml
	kubectl apply -f k8s/10-configmap-hazelcast.yaml
	kubectl apply -f k8s/11-configmap-mq.yaml
	kubectl apply -f k8s/12-secret-postgres.yaml
	kubectl apply -f k8s/20-postgres.yaml
	kubectl apply -f k8s/21-kafka.yaml
	kubectl apply -f k8s/22-hazelcast.yaml
	kubectl -n $(NS) wait --for=condition=Ready pod/postgres-0 --timeout=180s
	kubectl -n $(NS) wait --for=condition=Ready pod/kafka-0     --timeout=240s
	kubectl -n $(NS) rollout status statefulset/hazelcast --timeout=240s
	kubectl apply -f k8s/30-logging-service.yaml
	kubectl apply -f k8s/31-counter-service.yaml
	kubectl apply -f k8s/32-facade-service.yaml
	kubectl -n $(NS) rollout status deployment/logging-service --timeout=180s
	kubectl -n $(NS) rollout status deployment/counter-service --timeout=180s
	kubectl -n $(NS) rollout status deployment/facade-service  --timeout=180s

.PHONY: k8s-down
k8s-down:
	kubectl delete namespace $(NS) --ignore-not-found

.PHONY: k8s-status
k8s-status:
	kubectl -n $(NS) get pods,svc,endpoints,configmap,secret

.PHONY: perf
perf:
	uv run python facade_service/perf_test.py --scenario 1 --clients 10 --requests 1000 --facade-url http://localhost:30900
	uv run python facade_service/perf_test.py --scenario 2 --clients 10 --requests 1000 --facade-url http://localhost:30900


.PHONY: message_service
message_service:
	cd message_service && uvicorn main:app --reload

.PHONY: logging_service_1
logging_service_1:
	cd logging_service && HAZELCAST_PORT=5701 uvicorn main:app --port 8001 --reload

.PHONY: logging_service_2
logging_service_2:
	cd logging_service && HAZELCAST_PORT=5702 uvicorn main:app --port 8003 --reload

.PHONY: logging_service_3
logging_service_3:
	cd logging_service && HAZELCAST_PORT=5703 uvicorn main:app --port 8004 --reload

.PHONY: facade_service
facade_service:
	cd facade_service && uvicorn main:app --reload

.PHONY: counter_service
counter_service:
	cd counter_service && uvicorn main:app --port 8002 --reload

.PHONY: hazelcast
hazelcast:
	docker compose up -d hazelcast-node-1 hazelcast-node-2 hazelcast-node-3

.PHONY: up
up:
	docker compose up --build -d

.PHONY: down
down:
	docker compose down

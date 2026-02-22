
.PHONY: message_service
message_service:
	cd message_service && uvicorn main:app --reload

.PHONY: logging_service
logging_service:
	cd logging_service && uvicorn main:app --reload

.PHONY: facade_service
facade_service:
	cd facade_service && uvicorn main:app --reload

 
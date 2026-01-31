# FastAPI Call Ingestion & AI Processing Microservice
This service ingests high-frequency call audio metadata packets using a non-blocking FastAPI endpoint and immediately acknowledges requests within 50ms.
All heavy processing such as AI transcription and sentiment analysis is handled asynchronously in the background with retries, ensuring reliability even with flaky external AI services.

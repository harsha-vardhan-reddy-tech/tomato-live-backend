# Tomato Live Backend
A Spring Boot backend prototype for food order creation, payment webhook handling, rider offers and SSE tracking.

## Run locally
Requirements: Java 17 and Maven 3.9+.
```bash
mvn spring-boot:run
```
Swagger UI: http://localhost:8080/docs  
Health: http://localhost:8080/actuator/health

## Environment
Copy `.env.example` values into your deployment environment. The default local database is H2 file storage.
Set `EVAL_ENABLED=true` and `WEBHOOK_SECRET=whsec_aiopen_r2_test` for evaluation.

## Test flow
1. POST `/api/eval/actors` to create riders.
2. POST `/api/orders` with `Idempotency-Key`.
3. Sign and POST `/api/payments/webhook`.
4. POST order status `READY`.
5. GET `/api/riders/{id}/offers`.
6. Accept an offer and connect to `/api/orders/{id}/track`.

## Feature status
Implemented prototype endpoints: order creation/idempotency, legal status transitions, actor test hook, rider location, rider offers, offer acceptance, HMAC payment webhook, SSE tracking, basic order-grounded support response.
Not production complete: persistent idempotency records, JWT role enforcement, queue-backed dispatch, atomic distributed capacity locks, geospatial radius search, true 30-second offer expiry/re-offer worker, production Redis/PostgreSQL configuration, ETA routing, and integration race tests. These must be completed before claiming full compliance.

## AI usage log
AI assistance was used to generate and review scaffolding. The author must review, test and understand all submitted code.

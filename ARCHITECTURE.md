# Architecture
```text
Client -> REST API -> Order Controller -> H2/JPA
                          |
                          +-> Payment webhook (HMAC)
                          +-> Rider location store
                          +-> Dispatch (prototype synchronous trigger)
                          +-> SSE tracking gateway
                          +-> Support endpoint (database-grounded)
```

## Data model
- FoodOrder: id, customerId, restaurantId, status, total, riderId, offerId, createdAt
- Rider: id, token, capacity, activeOrders, lat, lng, lastPing, online
- PaymentEvent: id, orderId, type, processed

## Trade-offs
This is a time-boxed starter implementation. It uses H2 and in-process maps to make the API runnable quickly. For a production/evaluation-grade design, replace in-process dispatch and idempotency with a durable queue and database constraints/transactions; use Redis GEO for location, Redis locks or DB row locks for assignment, JWT role enforcement, and a worker with a 30-second offer timeout. Do not represent this prototype as meeting those requirements until implemented and verified.

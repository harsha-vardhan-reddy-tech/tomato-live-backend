package com.tomato;
import jakarta.persistence.*;
import java.time.Instant;
@Entity class FoodOrder {
 @Id String id; String customerId; String restaurantId; String status="PLACED"; double total;
 String riderId; String offerId; Instant createdAt=Instant.now();
 public FoodOrder(){}
}
@Entity class Rider {
 @Id String id; String token; int capacity=2; int activeOrders=0; double lat; double lng; Instant lastPing=Instant.now(); boolean online=true;
 public Rider(){}
}
@Entity class PaymentEvent {
 @Id String id; String orderId; String type; boolean processed;
 public PaymentEvent(){}
}

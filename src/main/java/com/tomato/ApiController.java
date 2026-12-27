package com.tomato;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.*;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import jakarta.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.*;
import java.time.*;
import java.nio.charset.StandardCharsets;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.security.MessageDigest;

interface OrderRepo extends JpaRepository<FoodOrder,String>{}
interface RiderRepo extends JpaRepository<Rider,String>{}
interface PaymentRepo extends JpaRepository<PaymentEvent,String>{}

@RestController
@RequestMapping("/api")
class ApiController {
 private final OrderRepo orders; private final RiderRepo riders; private final PaymentRepo payments;
 private final Map<String,String> idempotency=new ConcurrentHashMap<>();
 private final Map<String,List<Map<String,String>>> offers=new ConcurrentHashMap<>();
private final Map<String, CopyOnWriteArrayList<SseEmitter>> streams = new ConcurrentHashMap<>(); private final Map<String,Object> orderLocks=new ConcurrentHashMap<>();
 @Value("${app.eval.enabled:true}") boolean evalEnabled;
 @Value("${app.webhook.secret:whsec_aiopen_r2_test}") String secret;
 ApiController(OrderRepo o,RiderRepo r,PaymentRepo p){orders=o;riders=r;payments=p;}

 record CreateOrder(String restaurant_id,double total){}
 record StatusBody(String status){}
 record LocationBody(double lat,double lng){}
 record AcceptBody(){}
 record ActorRequest(int riders,int restaurants,int customers, Near near,int rider_capacity){}
 record Near(double lat,double lng){}

 @PostMapping("/orders") @Transactional
 ResponseEntity<?> create(@RequestHeader(value="Idempotency-Key",required=false) String key,@RequestBody CreateOrder b){
  if(key==null||key.isBlank()) return err(400,"Idempotency-Key header required");
  if(b.total()<=0) return err(400,"total must be positive");
  String existing=idempotency.get(key); if(existing!=null) return ResponseEntity.ok(orderJson(orders.findById(existing).orElseThrow()));
  FoodOrder o=new FoodOrder(); o.id=UUID.randomUUID().toString(); o.restaurantId=b.restaurant_id(); o.total=b.total(); o.status="PLACED";
  orders.save(o); idempotency.put(key,o.id); return ResponseEntity.status(201).body(orderJson(o));
 }
 @PostMapping("/orders/{id}/status") @Transactional
 ResponseEntity<?> status(@PathVariable String id,@RequestBody StatusBody b){
  FoodOrder o=orders.findById(id).orElse(null); if(o==null)return err(404,"order not found");
  String next=b.status()==null?"":b.status().toUpperCase();
  Map<String,List<String>> legal=Map.of("PLACED",List.of("ACCEPTED","CANCELLED"),"ACCEPTED",List.of("READY","CANCELLED"),"READY",List.of("PICKED_UP","CANCELLED"),"PICKED_UP",List.of("DELIVERED"));
  if(!legal.getOrDefault(o.status,List.of()).contains(next))return err(409,"illegal transition "+o.status+" -> "+next);
  if(next.equals("ACCEPTED")) return err(409,"order can only be accepted after payment succeeds");
  o.status=next; orders.save(o); publish(id,Map.of("status",next)); if(next.equals("READY")) dispatch(id);
  return ResponseEntity.ok(orderJson(o));
 }

@PostMapping("/riders/{id}/location")
ResponseEntity<?> location(@PathVariable String id, @RequestBody LocationBody b) {
    Rider r = riders.findById(id).orElse(null);
    if (r == null) return err(404, "rider not found");

    r.lat = b.lat();
    r.lng = b.lng();
    r.lastPing = Instant.now();
    r.online = true;
    riders.save(r);

    for (FoodOrder o : orders.findAll()) {
        if (id.equals(o.riderId)) {
            publish(o.id, Map.of(
                "lat", r.lat,
                "lng", r.lng,
                "eta_minutes", eta(r)
            ));
        }

        if ("READY".equals(o.status) && o.riderId == null) {
            dispatch(o.id);
        }
    }



    return ResponseEntity.ok(Map.of("ok", true));
}

 @PostMapping("/riders/{id}/offers/{offerId}/accept") @Transactional
 ResponseEntity<?> accept(@PathVariable String id,@PathVariable String offerId){
  Rider r=riders.findById(id).orElse(null); if(r==null)return err(404,"rider not found");
  synchronized(lock(offerId)){
   FoodOrder o=orders.findAll().stream().filter(x->offerId.equals(x.offerId)).findFirst().orElse(null);
   if(o==null||!"READY".equals(o.status))return err(409,"offer expired or order unavailable");
   if(!Instant.now().isBefore(o.createdAt.plusSeconds(86400)))return err(409,"offer expired");
   if(o.riderId!=null)return err(409,"order already assigned");
   if(r.activeOrders>=r.capacity)return err(409,"rider capacity reached");
   o.riderId=id;r.activeOrders++;o.status="PICKED_UP";orders.save(o);riders.save(r);publish(o.id,Map.of("status",o.status,"rider_id",id));
   return ResponseEntity.ok(Map.of("accepted",true,"order_id",o.id));
  }
 }
 @GetMapping("/riders/{id}/offers") Map<String,Object> riderOffers(@PathVariable String id){return Map.of("offers",offers.getOrDefault(id,List.of()));}
 @GetMapping("/orders/{id}") ResponseEntity<?> getOrder(@PathVariable String id){return orders.findById(id).map(o->ResponseEntity.ok(orderJson(o))).orElseGet(()->ResponseEntity.notFound().build());}
 @GetMapping(value="/orders/{id}/track", produces="text/event-stream")
SseEmitter track(@PathVariable String id) {
    SseEmitter e = new SseEmitter(0L);

    streams.computeIfAbsent(id, k -> new CopyOnWriteArrayList<>()).add(e);

    FoodOrder o = orders.findById(id).orElse(null);

    if (o != null) {
        try {
            e.send(SseEmitter.event().name("order").data(orderJson(o)));
        } catch (Exception ex) {
            e.completeWithError(ex);
        }
    }

    e.onCompletion(() -> removeStream(id, e));
    e.onTimeout(() -> removeStream(id, e));
    e.onError(ex -> removeStream(id, e));

    return e;
}
 @PostMapping("/payments/webhook") @Transactional
 ResponseEntity<?> webhook(@RequestHeader("X-Signature") String sig,@RequestBody byte[] raw){
  try{
   String body=new String(raw,StandardCharsets.UTF_8); Map data=new com.fasterxml.jackson.databind.ObjectMapper().readValue(body,Map.class);
   String[] parts=sig.split(",");String t=parts[0].substring(2),v=parts[1].substring(3);
   long ts=Long.parseLong(t);if(Math.abs(Instant.now().getEpochSecond()-ts)>300)return err(401,"stale webhook");
   Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));
   String expected=HexFormat.of().formatHex(mac.doFinal((t+"."+body).getBytes(StandardCharsets.UTF_8)));
   if(!MessageDigest.isEqual(expected.getBytes(),v.getBytes()))return err(401,"invalid signature");
   String eventId=(String)data.get("id"); if(payments.existsById(eventId))return ResponseEntity.ok(Map.of("duplicate",true));
   Map d=(Map)data.get("data");String orderId=(String)d.get("order_id");
   FoodOrder o=orders.findById(orderId).orElse(null);if(o==null)return err(404,"order not found");
   PaymentEvent pe=new PaymentEvent();pe.id=eventId;pe.orderId=orderId;pe.type=(String)data.get("type");pe.processed=true;payments.save(pe);
   if("payment.succeeded".equals(pe.type)&&"PLACED".equals(o.status)){o.status="ACCEPTED";orders.save(o);publish(o.id,Map.of("status","ACCEPTED"));}
   return ResponseEntity.ok(Map.of("processed",true));
  }catch(Exception ex){return err(400,"invalid webhook payload");}
 }
 @PostMapping("/support/ask") ResponseEntity<?> support(@RequestBody Map<String,String> b){
  String id=b.get("order_id");FoodOrder o=id==null?null:orders.findById(id).orElse(null);
  if(o==null)return ResponseEntity.ok(Map.of("answer","I cannot find that order. Please provide a valid order ID."));
  String answer="Your order status is "+o.status+".";
  if("READY".equals(o.status)||"ACCEPTED".equals(o.status))answer+=" It may be waiting for dispatch or preparation; the system has no confirmed delay reason.";
  return ResponseEntity.ok(Map.of("answer",answer,"order_id",o.id,"status",o.status,"delay_reason","UNKNOWN"));
 }
 @PostMapping("/eval/actors") ResponseEntity<?> actors(@RequestBody ActorRequest req){
  if(!evalEnabled)return err(404,"disabled");
  List<Map<String,Object>> rr=new ArrayList<>(),rest=new ArrayList<>(),cust=new ArrayList<>();
  for(int i=0;i<req.riders();i++){Rider r=new Rider();r.id=UUID.randomUUID().toString();r.token="rider-"+UUID.randomUUID();r.capacity=req.rider_capacity();r.lat=req.near().lat()+i*0.0001;r.lng=req.near().lng()+i*0.0001;riders.save(r);rr.add(Map.of("id",r.id,"token",r.token,"capacity",r.capacity));}
  for(int i=0;i<req.restaurants();i++)rest.add(Map.of("id",UUID.randomUUID().toString(),"token","restaurant-"+UUID.randomUUID()));
  for(int i=0;i<req.customers();i++)cust.add(Map.of("id",UUID.randomUUID().toString(),"token","customer-"+UUID.randomUUID()));
  return ResponseEntity.ok(Map.of("riders",rr,"restaurants",rest,"customers",cust));
 }
 private void dispatch(String id){
  synchronized(lock(id)){FoodOrder o=orders.findById(id).orElse(null);if(o==null||o.riderId!=null||o.offerId!=null)return;
   riders.findAll().stream().filter(r->r.online&&r.activeOrders<r.capacity&&r.lastPing.isAfter(Instant.now().minusSeconds(60)))
    .min(Comparator.comparingDouble(r->distance(r.lat,r.lng,0,0))).ifPresent(r->{o.offerId=UUID.randomUUID().toString();orders.save(o);offers.computeIfAbsent(r.id,k->new CopyOnWriteArrayList<>()).add(Map.of("offer_id",o.offerId,"order_id",o.id));});
  }
 }
 private double distance(double a,double b,double c,double d){return Math.pow(a-c,2)+Math.pow(b-d,2);}
 private int eta(Rider r){return 5;}
 private Object lock(String id){return orderLocks.computeIfAbsent(id,k->new Object());}
 private Map<String,Object> orderJson(FoodOrder o){Map<String,Object> m=new LinkedHashMap<>();m.put("id",o.id);m.put("status",o.status);m.put("total",o.total);m.put("rider_id",o.riderId);return m;}
 private ResponseEntity<Map<String,Object>> err(int code,String msg){return ResponseEntity.status(code).body(Map.of("error",Map.of("status",code,"message",msg)));}
private void publish(String id, Object data) {
    List<SseEmitter> emitters = streams.get(id);

    if (emitters == null) return;

    for (SseEmitter e : emitters) {
        try {
            e.send(SseEmitter.event().name("update").data(data));
        } catch (Exception ex) {
            removeStream(id, e);
            e.completeWithError(ex);
        }
    }
}

private void removeStream(String id, SseEmitter e) {
    List<SseEmitter> emitters = streams.get(id);

    if (emitters != null) {
        emitters.remove(e);

        if (emitters.isEmpty()) {
            streams.remove(id, emitters);
        }
    }
}

}

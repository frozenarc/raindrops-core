# RainDrops Tutorial: Building an Order-Fulfilment System

This tutorial builds the system in [raindrops-example](https://github.com/mananvpanchal/raindrops-example) one concept at a time. By the end you'll have used every RainDrops
feature: fan-out, declarative fan-in, compensation, chained joins, concurrency limits, timeouts, error handling with rerun,
dead letters, outbox recovery, observability, testing and shutdown.

Do the [Quickstart](QUICKSTART.md) first if you haven't seen RainDrops code yet.

---

## Contents

1. [The mental model](#1-the-mental-model)
2. [Events](#2-events)
3. [Fan-out: three checks in parallel](#3-fan-out-three-checks-in-parallel)
4. [Declarative fan-in](#4-declarative-fan-in)
5. [Compensation](#5-compensation)
6. [Chained joins](#6-chained-joins)
7. [Wiring the application](#7-wiring-the-application)
8. [Emitting from outside: REST, schedulers, ops](#8-emitting-from-outside-rest-schedulers-ops)
9. [Concurrency and backpressure](#9-concurrency-and-backpressure)
10. [Timeouts](#10-timeouts)
11. [Errors and rerun](#11-errors-and-rerun)
12. [Dead letters](#12-dead-letters)
13. [The outbox and `resendUnsent`](#13-the-outbox-and-resendunsent)
14. [Operations playbook](#14-operations-playbook)
15. [Testing](#15-testing)
16. [Writing your own adaptors](#16-writing-your-own-adaptors)
17. [Running several services](#17-running-several-services)
18. [Reference: processor rules](#18-reference-processor-rules)

---

## What we're building

```mermaid
flowchart LR
    API[order-api] -->|order_placed| SR[stock_reserver]
    API -->|order_placed| PA[payment_authorizer]
    API -->|order_placed| FC[fraud_checker]
    API -->|order_placed| OD
    SR -->|stock_reserved| OD[order_decider]
    PA -->|payment_authorized| OD
    FC -->|fraud_checked| OD
    OD -->|order_confirmed| OS[order_shipper]
    OD -->|order_confirmed| PC
    OD -->|order_rejected| OC[order_canceller]
    OS -->|order_shipped| PC[payment_capturer]
    OS -->|order_shipped| CN
    PC -->|payment_captured| CN[customer_notifier]
    ANY((any processor)) -.->|unhandled_error| ER[error_reporter]
```

- Three checks run **in parallel** for each order.
- `order_decider` **joins** the order with all three results and either confirms or rejects it.
- A rejection triggers **compensation**: release the stock, void the card hold, tell the customer.
- A confirmation triggers shipping. The payment is **captured only after shipping**, which is a join of two events. The
  customer gets **one** notification, after both shipping and capture, which is another join.

Each box is a class with one method. No class knows who comes before or after it.

---

## 1. The mental model

| Term | Meaning |
|---|---|
| **Event** | An immutable payload with a name (`order_placed`). The name is the broker routing key. |
| **Correlation id** | The id of one flow (one order). Every event in the flow carries it. |
| **Processor** | A class with `@EventProcessor(name = …)` and one `on(...)` method. Its name is also its queue name. |
| **Group** | The state of one processor for one flow, keyed by `(correlationId, processorName)`. |
| **Expected events** | The event parameters of `on`. When all of them have arrived, the group runs. |

A group's lifecycle:

```
PENDING ──(last expected event stored)──► RUNNING ──(on returns)──► COMPLETED
                                              ├──(on overruns timeout)──► TIMEDOUT
                                              └──(on throws)──► stays RUNNING, unhandled_error emitted, rerun(...) can finish it
```

Four rules follow from this, and most design decisions follow from them:

1. **A processor runs at most once per flow.**
2. **A group keeps only the first copy of each event name.** Duplicates are ignored.
3. **Processors don't send events.** They return them, and RainDrops stores them in the same transaction that
   completes the group, then sends them.
4. **Processors hold no state between runs.** Every run gets a new instance.

---

## 2. Events

An event is any type that your `EventCodec` can serialize. With `JacksonEventCodec`, records work out of the box.

```java
@Event(name = "order_placed")
public record OrderPlaced(String orderId, String customerId, BigDecimal amount) {}

@Event(name = "stock_reserved")
public record StockReserved(String orderId, boolean reserved, String warehouse) {}

@Event(name = "payment_authorized")
public record PaymentAuthorized(String orderId, boolean approved, String authorizationId, BigDecimal amount) {}

@Event(name = "fraud_checked")
public record FraudChecked(String orderId, boolean approved, double score) {}
```

**Naming conventions:** use `snake_case` and the past tense (`order_placed`, not `place_order`). An event records a
fact. It isn't a command.

**Model failure as data.** `StockReserved(reserved = false)` and `PaymentAuthorized(approved = false)` are normal results,
not exceptions. The decider needs every answer, including the negative ones, to complete the join. Use exceptions
for bugs and outages, and data for business outcomes.

**Loose typing.** If you don't own an event's schema, or only need a few fields, put `@Event` on the **parameter**
instead of the class:

```java
public List<Emittable> on(OrderPlaced order,
                          @Event(name = "fraud_checked") JsonNode fraud,   // decoded as JsonNode
                          InProps in) { ... }
```

When `@Event` is on the parameter, it takes precedence over any `@Event` on the parameter's type. Configure the
`ObjectMapper` with `FAIL_ON_UNKNOWN_PROPERTIES = false` so that producers can add fields without breaking consumers.

---

## 3. Fan-out: three checks in parallel

Fan-out costs nothing extra: every processor that takes `order_placed` gets its own copy, because each processor
has its own queue bound to that routing key.

```java
@EventProcessor(name = "stock_reserver")
public class StockReserver {

    public List<Emittable> on(OrderPlaced order, InProps in) {
        return List.of(new Emittable(new StockReserved(order.orderId(), true, "WH-1"), OutProps.of(in)));
    }
}
```

```java
@EventProcessor(name = "payment_authorizer")
public class PaymentAuthorizer {

    private static final BigDecimal CARD_LIMIT = new BigDecimal("1000.00");

    public List<Emittable> on(OrderPlaced order, InProps in) {
        boolean approved = order.amount().compareTo(CARD_LIMIT) <= 0;
        return List.of(new Emittable(new PaymentAuthorized(order.orderId(), approved,
                                                           approved ? "AUTH-" + order.orderId() : null,
                                                           order.amount()),
                                     OutProps.of(in)));
    }
}
```

```java
@EventProcessor(name = "fraud_checker")
public class FraudChecker {

    public List<Emittable> on(OrderPlaced order, InProps in) {
        double score = order.customerId().startsWith("risky-") ? 0.95 : 0.1;
        return List.of(new Emittable(new FraudChecked(order.orderId(), score < 0.8, score), OutProps.of(in)));
    }
}
```

### What's happening

- **`on` returns `List<Emittable>`**, or `void` when it emits nothing. You can return several events, and they're
  stored atomically.
- **`OutProps.of(in)`** copies the correlation id from the incoming flow, sets `emittedBy` to the processor
  name, generates a new event id and timestamp, and writes the ids of the triggering events into the
  `x-rd-cause-event-ids` header. That header is how you can trace any event back to its causes.
- **`InProps`** is optional and must be the last parameter. It gives you the correlation id, the processor name, and an
  `EventMeta` per received event (id, name, sender, timestamp, headers).
- Use `OutProps.putHeader(k, v)` to attach your own headers, such as a tenant or a trace id. Headers are stored and
  delivered to receivers in `EventMeta.headers()`.

---

## 4. Declarative fan-in

This is the core feature of RainDrops, declarative fan-in: a step that waits for several events, declared by its method signature:

```java
@EventProcessor(name = "order_decider")
public class OrderDecider {

    public List<Emittable> on(OrderPlaced order,
                              StockReserved stock,
                              PaymentAuthorized payment,
                              @Event(name = "fraud_checked") JsonNode fraud,
                              InProps in) {
        List<String> reasons = new ArrayList<>();
        if (!stock.reserved())                               reasons.add("out of stock");
        if (!payment.approved())                             reasons.add("payment declined");
        if (!fraud.path("approved").asBoolean(false))        reasons.add("fraud score " + fraud.path("score").asDouble());

        if (reasons.isEmpty()) {
            return List.of(new Emittable(new OrderConfirmed(order.orderId(), order.customerId(), stock.warehouse(),
                                                            payment.authorizationId(), order.amount()),
                                         OutProps.of(in)));
        }
        return List.of(new Emittable(new OrderRejected(order.orderId(), order.customerId(), List.copyOf(reasons),
                                                       stock.reserved() ? stock.warehouse() : null,
                                                       payment.approved() ? payment.authorizationId() : null),
                                     OutProps.of(in)));
    }
}
```

### What RainDrops does for you

When it registers this processor, RainDrops:

1. declares the durable queue `order_decider`;
2. binds it to `order_placed`, `stock_reserved`, `payment_authorized` and `fraud_checked`;
3. records that a group expects **4** events.

When each of those events arrives for an order, RainDrops calls `EventStore.saveReceived`, which in **one atomic step**:

1. creates the group if it's new, expecting 4 events;
2. serializes access to the group, across all replicas;
3. stores the event, keeping only the first copy of each event name;
4. counts it, and marks the group `RUNNING` when the count reaches 4.

Only the delivery that completes the set gets the events back and schedules `on`. Earlier deliveries, duplicates and
late arrivals are acknowledged and do nothing else.

Notice what you **didn't** write: a saga class, correlation lookups, a "have I got everything?" check, dedup logic,
and handling for events that arrive out of order.

A group is never released with events missing. See [section 14](#14-operations-playbook) for how to monitor joins
that wait too long.

> `order_decider` also takes `order_placed` directly, even though each check already saw it. A joiner can take
> any upstream event, so you don't have to copy order fields into every check result.

---

## 5. Compensation

A rejection must undo whatever the checks already did. Because `OrderRejected` carries what needs releasing,
the compensating processor is a plain handler:

```java
@EventProcessor(name = "order_canceller")
public class OrderCanceller {

    public void on(OrderRejected rejected) {
        if (rejected.reservedWarehouse() != null) { /* release stock */ }
        if (rejected.authorizationId() != null)   { /* void card hold */ }
        /* notify customer with rejected.reasons() */
    }
}
```

**Design tip:** the deciding processor knows exactly what succeeded, so let it put the compensation details in the
event. Downstream processors shouldn't have to work out what the state was.

---

## 6. Chained joins

Joins compose. You capture the payment only after shipping, and notify the customer only after both shipping and capture.
The `OrderConfirmed` emitted by the join in [section 4](#4-declarative-fan-in) feeds the next joins:

```
order_decider     (OrderPlaced + StockReserved + PaymentAuthorized + FraudChecked) ──► OrderConfirmed
order_shipper     (OrderConfirmed)                                                ──► OrderShipped
payment_capturer  (OrderConfirmed + OrderShipped)                                 ──► PaymentCaptured
customer_notifier (OrderShipped + PaymentCaptured)                                ──► notification
```

```java
@EventProcessor(name = "order_shipper")
public class OrderShipper {
    public List<Emittable> on(OrderConfirmed confirmed, InProps in) {
        String tracking = "TRK-" + confirmed.orderId();
        return List.of(new Emittable(new OrderShipped(confirmed.orderId(), confirmed.customerId(), tracking), OutProps.of(in)));
    }
}

@EventProcessor(name = "payment_capturer")
public class PaymentCapturer {
    // The authorization id comes from the confirmation and proof of shipment from the shipper,
    // so shipping never has to carry payment details.
    public List<Emittable> on(OrderConfirmed confirmed, OrderShipped shipped, InProps in) {
        return List.of(new Emittable(new PaymentCaptured(confirmed.orderId(), confirmed.authorizationId(), confirmed.amount()),
                                     OutProps.of(in)));
    }
}

@EventProcessor(name = "customer_notifier")
public class CustomerNotifier {
    public void on(OrderShipped shipped, PaymentCaptured captured) {
        /* one message: tracking number + charged amount */
    }
}
```

Each event carries only what it produced. A consumer that needs data from several producers joins them, so no
event has to copy fields forward for later steps, and each step stays independent of the steps after it.

---

## 7. Wiring the application

`RainDrops` needs an `EventStore`, an `AMQPBroker` and an `EventCodec`. This tutorial uses the bundled adaptors
(see [Store, broker and codec](README.md#store-broker-and-codec)). Any implementations of the three interfaces
work the same way.

```java
public static void main(String[] args) {
    ObjectMapper mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    // Discovery: any Set<Class<?>> works. The example uses org.reflections; Set.of(...) is fine too.
    Set<Class<?>> processors = new Reflections("org.frozenarc.example").getTypesAnnotatedWith(EventProcessor.class);

    // EventStore
    HikariDataSource dataSource = dataSource(processors.size() + 1);
    PostgreStore store = new PostgreStore(dataSource, mapper);
    store.createSchema();

    // AMQPBroker
    RabbitMQBroker broker = new RabbitMQBroker(connectionFactory(),
                                               "raindrops",                       // durable direct exchange
                                               10,                                // prefetch per consumer
                                               Math.max(1, processors.size()),    // max publish channels
                                               processors.size() + 1);            // consumer dispatch threads

    Faults faults = new Faults();
    RainDrops rainDrops = new RainDrops(processors,
                                        List.of(mapper, faults),          // injectees, matched by type
                                        broker,
                                        new JacksonEventCodec(mapper),
                                        store);

    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
        rainDrops.shutdown();
        broker.close();
        dataSource.close();
    }));
}
```

### Dependency injection

Each processor has **exactly one public constructor**. RainDrops matches each constructor parameter **by type**
(`isInstance`) against the injectees list, and exactly one injectee must match:

```java
@EventProcessor(name = "fraud_checker")
public class FraudChecker {
    private final FraudClient client;
    public FraudChecker(FraudClient client) { this.client = client; }   // the FraudClient instance from the injectees list
    ...
}
```

Pass long-lived, thread-safe collaborators such as HTTP clients, repositories and config. RainDrops creates a new
processor instance per run, so constructors should be cheap.

**Spring Boot:** build `RainDrops` in a `@Bean` method, pass beans as injectees, collect processor classes with
`ClassPathScanningCandidateComponentProvider` or list them explicitly, and register `rainDrops::shutdown` as a destroy method.

### Sizing (bundled adaptors)

| Setting | Rule of thumb | Why |
|---|---|---|
| `consumerThreads` | ≥ number of processors (+1 if you listen to dead letters) | A consumer thread can block while it waits for a worker slot. With fewer threads, one busy queue can starve the others. |
| `maxPublishChannels` | ≈ the number of threads that publish concurrently | Each publish holds a confirm channel until the broker confirms it. |
| `prefetch` | 10–50 | Unacked deliveries per queue. This is your backpressure window. |
| Store connection pool | ≥ total `workerCount` + consumer threads that store at the same time | Each store call holds one connection, briefly. |

---

## 8. Emitting from outside: REST, schedulers, ops

A flow begins outside any processor. Use `rainDrops.getEmitter()`, which is thread-safe:

```java
@PostMapping("/orders")
public ResponseEntity<String> place(@RequestBody PlaceOrder req) {
    String correlationId = UUID.randomUUID().toString();
    OutProps props = OutProps.of(correlationId, "order-api");     // emittedBy = "order-api"
    emitter.emit(new OrderPlaced(orderIdOf(correlationId), req.customerId(), req.amount()), props);
    return ResponseEntity.accepted().body(correlationId);
}
```

`emit` **stores the event, sends it and marks it sent**. If any step fails, it throws `EmitException`.

**Retrying safely:** call `emit` again with **the same `OutProps` instance**. It keeps the same event id, so the store
ignores the second insert and receivers ignore the second copy:

```java
OutProps props = OutProps.of(correlationId, "order-api");
retry(() -> emitter.emit(orderPlaced, props));   // id-stable retries
```

**Events without an `@Event` class** (for example from a generic gateway): `emitter.emit("order_placed", payloadMap, props)`.

---

## 9. Concurrency and backpressure

By default a processor has one worker slot, so it runs `on` for one flow at a time. Raise that with `workerCount`:

```java
@EventProcessor(name = "stock_reserver", workerCount = 3)
public class StockReserver { ... }
```

- Up to three `stock_reserver` runs execute in parallel, each for a different order. A worker slot is taken
  when a flow's last expected event arrives and released when that run ends (scenario 8 in the example shows two
  waves of three).
- When all three are busy, the consumer thread for `stock_reserver` **waits** before it takes the next delivery,
  and the broker stops pushing once `prefetch` deliveries are unacknowledged. Backpressure reaches the broker without
  any extra code.
- Limits apply per processor. A slow processor doesn't take capacity from the others, as long as `consumerThreads` is sized as
  described in [section 7](#sizing-bundled-adaptors).
- **Scale out** by running more replicas. They compete on the same queue, and the store serializes each group, so
  each group runs exactly once across replicas.

---

## 10. Timeouts

External calls hang. Declare a limit, and optionally a fallback:

```java
@EventProcessor(name = "payment_authorizer", timeout = 10, timeUnit = TimeUnit.SECONDS)
public class PaymentAuthorizer {

    public List<Emittable> on(OrderPlaced order, InProps in) {
        return List.of(new Emittable(gateway.authorize(order), OutProps.of(in)));   // may hang
    }

    // Runs on a NEW instance when `on` overruns. It takes a subset (or all) of `on`'s events, plus optional InProps.
    public List<Emittable> timeout(OrderPlaced order, InProps in) {
        return List.of(new Emittable(new PaymentAuthorized(order.orderId(), false, null, order.amount()),
                                     OutProps.of(in)));
    }
}
```

When `on` overruns:

1. RainDrops interrupts the `on` thread (cancels the future).
2. `timeout(...)` runs and its events are stored **together with status `TIMEDOUT`** in one transaction, then sent.
3. If `on` finishes later, its result is **discarded**. The flow continues with the fallback, so `order_decider` sees a
   declined payment and the order is rejected and compensated.

### Rules and caveats

- `timeout` without `@EventProcessor(timeout > 0)` is a startup error. `timeout > 0` without a `timeout` method is allowed:
  the group is marked `TIMEDOUT` and nothing is emitted.
- **Interrupts are cooperative.** If your code ignores interrupts (most blocking socket I/O does), `on` keeps running
  on its own thread until it returns. It doesn't hold a worker slot, but its side effects (for example a charge)
  can still happen. Make external calls idempotent, or give the client its own timeout that is shorter than
  RainDrops' timeout.
- If `timeout` itself throws, RainDrops emits `unhandled_error(failedIn = TIMEOUT)`, still marks the group `TIMEDOUT`,
  and emits nothing. Downstream joins wait. See [section 11](#recovering-a-timedout-group).
- The timeout covers the **run** of `on`, not the wait for events. See [section 14](#14-operations-playbook) for groups that wait forever.

---

## 11. Errors and rerun

### Receiving errors

When `on` (or `timeout`) throws, RainDrops logs the error and emits an `unhandled_error` event. To receive it, write
a processor whose `on` takes `ErrorEvent`:

```java
@EventProcessor(name = "error_reporter")
public class ErrorReporter {

    public void on(ErrorEvent error) {
        alerting.send("%s failed in %s for %s%n%s".formatted(
                error.processorName(), error.failedIn(), error.correlationId(), error.stackTrace()));
    }
}
```

An error processor has extra restrictions that RainDrops checks at startup: `on` takes exactly one `ErrorEvent` (plus an
optional `InProps`), returns `void`, has `workerCount = 1` and no timeout. Error events aren't stored by the receiver.
They are always acknowledged, even if the reporter throws, so an error can never cause a loop.

> `unhandled_error` is routed to **every** processor that takes it, across all services that share the exchange.
> Usually you want **one** error processor in the whole system, or one per team with distinct names on purpose.

### Rerunning after a fix

A group whose `on` threw stays **`RUNNING`**, and its events are still in the store. After you deploy a fix:

```java
boolean completed = rainDrops.rerun(correlationId, "fraud_checker");
```

`rerun`:
- loads the stored events of the group if it is still `RUNNING` (it returns `false` if there is no such group);
- runs `on` **on the calling thread**, holding one of the processor's worker slots, and applies the processor's timeout;
- on success, stores and sends the returned events as usual, and the flow continues downstream;
- returns `false` and emits a new `unhandled_error` if `on` throws again.

Expose it on an admin endpoint, for example `POST /admin/rerun?correlationId=…&processor=…`, and call it from your
alerting runbook. Don't call it from inside the same processor, because it waits for that processor's worker slot.

### Recovering a `TIMEDOUT` group

A `TIMEDOUT` group is finished, so `rerun` won't pick it up. If its `timeout` threw and downstream is waiting for its
result, emit the missing event yourself, under the flow's correlation id:

```java
emitter.emit(new PaymentAuthorized(orderId, false, null, amount), OutProps.of(correlationId, "ops"));
```

`order_decider` receives it, completes its join, and the flow continues (scenario 6b in the example).

---

## 12. Dead letters

RainDrops routes a received message to the `dead_letter` queue instead of processing it when:

- it **isn't a RainDrops event**: one of `messageId`, `correlationId`, `type`, `appId` or `timestamp` is missing; or
- it **can't be stored**: for example, the store is down.

The dead-lettered copy keeps the original payload and properties, plus `x-rd-processor-name` and `x-rd-error`. If even
the dead-letter publish fails, the delivery is nacked after a 10-second pause, so a failing store can't cause a
tight redelivery loop.

An event that the processor doesn't take (for example a binding left over from an event you removed from `on`) is
acknowledged and dropped, so it never counts towards a group.

Process dead letters continuously or on demand:

```java
// continuous: give the broker one extra consumer thread
rainDrops.listenDeadLetter((bytes, props, delivery) -> {
    log.warn("dead letter {} for {}: {}", props.type(), props.headers().get(DeadLetter.PROCESSOR_NAME),
             props.headers().get(DeadLetter.ERROR));
    archive(bytes, props);
    delivery.ack();          // or delivery.nack() to put it back
});

// on demand, e.g. from an admin endpoint: one message per call
rainDrops.getDeadLetter((bytes, props, delivery) -> { ...; delivery.ack(); });
```

**Replaying** a dead letter after the store recovers means sending it back with its original properties, through
`AMQPBroker.send(props.type(), bytes, props)`. It keeps its event id, so it stays idempotent.

**Interoperating with producers that don't use RainDrops:** set `message_id`, `correlation_id`, `type` (the event
name), `app_id` and `timestamp` on the AMQP message and publish to the exchange with the event name as the routing
key. Optionally set the `x-rd-emitted-at` header (an ISO instant) for sub-second precision.

---

## 13. The outbox and `resendUnsent`

Every event RainDrops sends is first saved in the `EventStore` as not sent, and then marked sent after the broker
confirms it. If the broker is down, or the process dies between the store and the send, the event stays
there.

```java
// at startup, and then on a schedule
scheduler.scheduleAtFixedRate(() -> rainDrops.resendUnsent(Duration.ofMinutes(1), 500), 1, 1, TimeUnit.MINUTES);
```

- `olderThan` skips events that are probably still being sent right now. Keep it well above your broker's confirm timeout (5 s for the bundled one).
- Events are resent **with their original ids, timestamps and headers**, so receivers deduplicate them.
- `OutProps.putProps(...)` (custom AMQP properties) isn't stored, so resent events go without them. Put anything
  important in headers.

Together with receiver dedup and the once-per-group guarantee, this gives you **effectively-once processing** on top of an at-least-once broker.

---

## 14. Operations playbook

### Logs

Every line is `key=value` with a stable `event=` name:

```
correlationId=… processor=order_decider event=processing_started
correlationId=… processor=payment_authorizer timeout=10 timeUnit=SECONDS event=processing_timed_out
correlationId=… processor=fraud_checker failedIn=ON event=processing_failed
correlationId=… processor=stock_reserver eventName=order_placed eventId=… event=dead_lettered
found=3 sent=3 event=resend_unsent_finished
```

Good alert sources: `processing_failed`, `dead_lettered`, `dead_letter_send_failed`, `mark_finished_failed`,
`send_failed`, `error_event_send_failed`.

### Querying the store

The store records each processor's state per flow, every received event and every emitted event, so these questions
can always be answered from it. With the bundled store, they're plain SQL:

```sql
-- One flow, end to end: every processor's state
SELECT processor_name, status, received_count, expected_count, created_at, updated_at
FROM rd_processor_status WHERE correlation_id = :cid ORDER BY created_at;

-- One flow's event trail, with causality
SELECT event_name, emitted_by, emitted_at, sent_at, event_id, cause_event_ids
FROM rd_emitter_event WHERE correlation_id = :cid ORDER BY emitted_at;

-- Stuck joins: waiting longer than expected (a missing upstream event)
SELECT correlation_id, processor_name, received_count, expected_count, updated_at
FROM rd_processor_status WHERE status = 'PENDING' AND updated_at < now() - interval '15 minutes';

-- Failed runs waiting for a rerun
SELECT correlation_id, processor_name, updated_at
FROM rd_processor_status WHERE status = 'RUNNING' AND updated_at < now() - interval '5 minutes';

-- Which events a stuck join already has
SELECT event_name, emitted_by, received_at FROM rd_processor_event
WHERE correlation_id = :cid AND processor_name = :processor;

-- Outbox backlog
SELECT count(*), min(stored_at) FROM rd_emitter_event WHERE sent_at IS NULL;

-- Errors, by processor and stage
SELECT emitted_by, convert_from(payload, 'UTF8')::jsonb ->> 'failedIn' AS failed_in, count(*)
FROM rd_emitter_event WHERE event_name = 'unhandled_error' GROUP BY 1, 2;
```

`raindrops-example` prints a full set of these queries, filled in for its scenarios, at the end of each run.

### Runbook

| Symptom | Cause | Action |
|---|---|---|
| Group `RUNNING`, an `unhandled_error` with `failedIn=ON` | Bug or outage in `on` | Fix it, then `rerun(cid, processor)` |
| Group `TIMEDOUT`, downstream join `PENDING` | `timeout` threw, or emitted nothing | Emit the missing event with `OutProps.of(cid, "ops")` |
| Group `PENDING` for a long time | An upstream processor failed or never emitted | Find the upstream group with the queries above; rerun it or emit the event |
| Unsent events piling up in the store | Broker unreachable | Fix the broker; `resendUnsent` drains the backlog |
| Messages in `dead_letter` | Store outage, or a foreign producer | Fix the cause, then replay or archive |

### Retention

RainDrops never deletes stored data. Archive or delete `COMPLETED`/`TIMEDOUT` groups with their received events, plus
sent events, once they are older than your audit window. **Don't** delete `PENDING` or `RUNNING`
groups that you might still need to finish.

### Shutdown and deploys

`rainDrops.shutdown()` cancels all consumers, waits up to 30 s for deliveries in progress, nacks deliveries that
arrive late, then waits up to 30 s for running workers. Call it **before** closing the broker and the store. Rolling
deploys are safe: unfinished work stays in the broker or in the store.

### Schema changes to events

- Adding fields is safe if consumers ignore unknown properties.
- To rename or remove a field, take the old and the new shape for a while, or take the event as `JsonNode`.
- To change a join signature: groups that were already created keep their original `expected_count`. Drain in-flight
  flows before you add or remove an event parameter, or deploy the change as a **new processor name**.

---

## 15. Testing

### Unit-test processors directly

Processors are plain classes with a pure method, so you don't need any framework to test them:

```java
@Test
void rejectsWhenPaymentDeclined() {
    InProps in = new InProps("cid-1", "order_decider", Map.of());
    List<Emittable> out = new OrderDecider().on(
            new OrderPlaced("O1", "c1", new BigDecimal("50")),
            new StockReserved("O1", true, "WH-1"),
            new PaymentAuthorized("O1", false, null, new BigDecimal("50")),
            new ObjectMapper().valueToTree(new FraudChecked("O1", true, 0.1)),
            in);

    OrderRejected rejected = (OrderRejected) out.getFirst().event();
    assertEquals(List.of("payment declined"), rejected.reasons());
    assertEquals("WH-1", rejected.reservedWarehouse());
}
```

### Integration tests without infrastructure

`AMQPBroker`, `EventStore` and `EventCodec` are small interfaces. `raindrops-core/src/test/java/.../testkit/` contains
reference in-memory implementations (`InMemoryBroker`, `InMemoryStore`, `InMemoryCodec`) and helpers (`Await`, `Probe`).
They aren't published as an artifact. Copy them into your test sources to run complete flows in milliseconds:

```java
InMemoryBroker broker = new InMemoryBroker();
InMemoryStore store = new InMemoryStore();
RainDrops rd = new RainDrops(Set.of(StockReserver.class, PaymentAuthorizer.class, FraudChecker.class, OrderDecider.class),
                             List.of(), broker, new JacksonEventCodec(new ObjectMapper()), store);
// InMemoryCodec passes object references through and is faster, but it can't decode into a different type
// (here fraud_checked → JsonNode). Use it only when every parameter type matches the emitted class.

rd.getEmitter().emit(new OrderPlaced("O1", "c1", new BigDecimal("50")), OutProps.of("cid-1", "test"));

Await.until(() -> !broker.sent("order_confirmed").isEmpty());
assertEquals(Optional.of(InMemoryStore.Status.COMPLETED), store.status("cid-1", "order_decider"));

store.fail(InMemoryStore.Op.SAVE_RECEIVED);     // fault injection: see InMemoryStore.Op
broker.failSendsTo("order_shipped");            // publishes to this routing key fail until restoreSendsTo(...)

rd.shutdown();
```

### Integration tests with real infrastructure

Run the services behind your `EventStore` and `AMQPBroker` in containers (for example with Testcontainers) and
test complete flows against them. The example's `OutageStore` and `OutageBroker` show how to inject faults by
wrapping any real implementation: store failures for one processor, or the
first N publishes to a routing key failing.

---

## 16. Writing your own adaptors

### `EventStore`

The contract determines the guarantees, so read the Javadoc in `EventStore`. The key requirements:

| Method | Must guarantee |
|---|---|
| `saveSending` | Insert-once by event id. Reject the same id with a different correlation id or name. |
| `saveReceived` | **Atomic, serialized per group**: keep the first event per name, count it, and return the whole group **only** to the call that stores the last expected event |
| `markFinished` | Atomically: set the final status **only if `RUNNING`**, and store the returned events as unsent |
| `findUnfinished` | Return the group's events only if it is `RUNNING` |
| `markSent` / `findUnsent` | Outbox bookkeeping; `findUnsent` returns the oldest first |

The bundled `PostgreStore` is a complete reference implementation.

### `AMQPBroker`

`send` must not return until the broker has accepted the message (for example publisher confirms). `receive` must
deliver with manual ack. The bundled `RabbitMQBroker` is a reference implementation, and it also shows how to handle channel loss: each subscription has a channel
*generation*, and acks for deliveries from a replaced channel are skipped because the broker has already requeued
them.

### `EventCodec`

`encode(Object) → byte[]` and `decode(byte[], Class<?>)`. Use it to switch to Avro, Protobuf or CBOR, or to add
encryption or compression.

---

## 17. Running several services

Several services can share one exchange. Each service:

- has its **own** store: receivers keep their own copy of what they received, so services share nothing but the broker;
- declares only its own processors' queues;
- can emit events that other services' processors join on: a join can combine events from any number of services.

A correlation id is the only thing a flow needs to cross service boundaries. Keep processor names unique across
the system, because they are queue names.

To scale a service, run more replicas. Replicas compete on the same queues and share one store, which serializes each group, so each group runs once.

---

## 18. Reference: processor rules

Validated at startup. A violation throws from the `RainDrops` constructor.

| Rule | |
|---|---|
| `@EventProcessor.name` | not blank, not `dead_letter`, unique |
| `on` | exactly one method named `on` |
| `on` parameters | ≥ 1 event; each event name at most once; `InProps` optional, only as the last parameter |
| `on` / `timeout` return type | `void` or `List<Emittable>` (or `List<? extends Emittable>`) |
| `timeout` method | at most one; needs `@EventProcessor(timeout > 0)`; may take only events that `on` takes |
| `timeout` value | ≥ 0 (0 = none); `timeUnit` defaults to `SECONDS` |
| `workerCount` | ≥ 1 (default 1) |
| Constructor | exactly one public constructor; each parameter matches exactly one injectee by type |
| Error processor (`on(ErrorEvent)`) | only that event (+ `InProps`), returns `void`, `workerCount = 1`, no timeout |

### Reserved names and headers

| Name | Purpose |
|---|---|
| `dead_letter` | Dead-letter queue and routing key |
| `unhandled_error` | Error event name |
| `x-rd-cause-event-ids` | Ids of the events that caused this one |
| `x-rd-emitted-at` | Exact emit instant (the AMQP timestamp has whole seconds only) |
| `x-rd-processor-name`, `x-rd-error` | Added to dead-lettered messages |
| `x-rd-broker-*` | Internal to the broker adaptor; removed before storage |

---

## Run the full example

```bash
git clone https://github.com/mananvpanchal/raindrops-example.git
cd raindrops-example
cp .env.example .env              # set the passwords
mvn package                       # resolves raindrops-adaptors 0.1.0 from Maven Central
docker compose up --build
```

The run covers nine scenarios: the happy path, a declined payment with compensation, a store outage that goes to the
dead-letter queue (enable it in `Application`), a failing dead-letter publish with a delayed nack, a timeout with a
fallback, a timeout whose fallback throws plus manual recovery by ops, a buggy processor recovered with `rerun`, a burst
of orders under a `workerCount` limit, and outbox recovery. At the end it prints the queries to inspect each one.

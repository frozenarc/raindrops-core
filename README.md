# RainDrops

[![Maven Central: raindrops-core](https://img.shields.io/maven-central/v/org.frozenarc/raindrops-core?label=raindrops-core)](https://central.sonatype.com/artifact/org.frozenarc/raindrops-core)
[![Maven Central: raindrops-adaptors](https://img.shields.io/maven-central/v/org.frozenarc/raindrops-adaptors?label=raindrops-adaptors)](https://central.sonatype.com/artifact/org.frozenarc/raindrops-adaptors)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

**Event choreography for plain Java, with declarative fan-in. Declare what a step needs as method parameters, and RainDrops runs it once everything it needs has arrived. It does this exactly once per flow, with a transactional outbox, timeouts, and a way to rerun a failed step after you fix it.**

```java
@EventProcessor(name = "order_decider")
public class OrderDecider {

    // Runs once per order, after all four events have arrived, in whatever order they came.
    public List<Emittable> on(OrderPlaced order,
                              StockReserved stock,
                              PaymentAuthorized payment,
                              FraudChecked fraud,
                              InProps in) {
        if (stock.reserved() && payment.approved() && fraud.approved()) {
            OrderConfirmed confirmed = new OrderConfirmed(order.orderId(), order.customerId(), stock.warehouse(),
                                                          payment.authorizationId(), order.amount());
            return List.of(new Emittable(confirmed, OutProps.of(in)));
        }
        OrderRejected rejected = new OrderRejected(order.orderId(), order.customerId(), List.of("checks failed"),
                                                   stock.reserved() ? stock.warehouse() : null,          // stock to release
                                                   payment.approved() ? payment.authorizationId() : null); // hold to void
        return List.of(new Emittable(rejected, OutProps.of(in)));
    }
}
```

The method signature is the whole contract. RainDrops reads it at startup, creates and binds the queues, collects the
events of each flow in the `EventStore`, and calls `on` when the last missing one arrives.

---

## Why RainDrops

In choreography, services react to each other's events and no central coordinator is involved. This keeps services
decoupled. A reliable choreographed flow also has to handle fan-in, duplicates, lost publishes, slow steps, failed
steps and tracing. RainDrops handles all of them for you, and each one takes very little code:

| A reliable flow needs | RainDrops gives you | Your effort |
|---|---|---|
| A step that waits for results from several upstream steps (fan-in) | **Declarative fan-in**: `on` runs once, after every event it lists has arrived, in any order | List the events as `on(...)` parameters |
| Events that are never lost between the store and the broker | **A built-in outbox**: each event is stored, then sent, then marked sent; `resendUnsent` sends it again under its original id | Return events from `on`; call `resendUnsent` on a schedule |
| No double processing under at-least-once delivery | **Per-group dedup**: one copy of each event name per flow and processor, and each processor runs at most once per flow | None |
| Flows that keep moving when a dependency hangs | **Declared timeouts** with an optional fallback that emits a substitute result | `timeout = 10` on the annotation, plus a `timeout(...)` method |
| A way to continue a flow after a bug is fixed | **`rerun(correlationId, processor)`**: the stored events run again and the flow continues downstream | One method call |
| Knowing why something happened | **Causality built in**: every event carries the ids of the events that caused it, and the whole flow is recorded in the store | None |

---

## Key features

### Declarative fan-in: the method signature is the join
- `on(A a, B b, C c)` runs **once per correlation id**, after `a`, `b` and `c` have all arrived, **in any order**.
- A single-parameter `on(A a)` is a plain event handler. Both kinds use the same model.
- Fan-in state is kept in the `EventStore`, which serializes updates to each group. When several replicas of the same
  service compete for a queue, exactly one of them runs the group.

### The topology comes from the code
- Queue name = processor name. Routing key = event name. Bindings = the event parameters of `on`.
- RainDrops declares and binds everything through the `AMQPBroker` at startup, so there's nothing to configure.
- An event type is named once with `@Event(name = "order_placed")` on the class. You can also put the annotation on
  a parameter to receive the payload as `JsonNode` or another loose type, which is handy for events whose schema you don't own.

### Processors are pure
- `on` receives decoded events and returns `List<Emittable>` (or `void`). Processors never call a broker or a store.
- Each run gets a **new processor instance**, so instance state never leaks between runs.
- Dependencies are injected **by type** through the single public constructor, from a list you pass in. No DI
  container is needed.

### Reliability is built in
- **Transactional outbox.** Events emitted from outside processors are stored, then sent, then marked sent. Events
  returned by `on` are stored **atomically** with the group's final status.
- **Recovery after a crash.** `resendUnsent(olderThan, limit)` sends again every event that was stored but never
  confirmed, under its original id. Receivers deduplicate.
- **Dead-letter queue.** Messages from other systems, and messages that can't be stored, go to `dead_letter` with the reason attached.
  You can consume it continuously (`listenDeadLetter`) or one message at a time (`getDeadLetter`).
- **Graceful shutdown.** RainDrops cancels its consumers, waits for in-flight deliveries, and nacks anything that arrives
  late, so the broker keeps it for the next start.

### Failures can be handled and recovered
- **Timeouts.** When `on` overruns, `timeout(...)` runs on a new instance and its events are stored atomically with
  the `TIMEDOUT` status. A late result from `on` is discarded.
- **Error events.** When `on` or `timeout` throws, RainDrops broadcasts an `unhandled_error` event that names the
  processor, the correlation id, where the failure happened (`ON` or `TIMEOUT`) and the stack trace. To receive it, write
  a processor whose `on` takes `ErrorEvent`.
- **Rerun.** `rerun(correlationId, processorName)` runs a failed group again from its stored events, after you
  deploy a fix.

### Concurrency is bounded per processor
- `@EventProcessor(workerCount = 3)` gives the processor three worker slots, so up to three runs of `on`, each for a
  different flow, execute in parallel. When all workers are busy, the queue's consumer waits, so backpressure reaches
  the broker through the prefetch window.

### Every flow is on record
- The store keeps every event the module emitted (payload, headers, causing event ids, emit and send times), each
  processor's state per flow (`PENDING → RUNNING → COMPLETED | TIMEDOUT`), and every event each group received.
- Logs are structured `key=value` lines with a stable `event=` vocabulary (`processing_started`, `dead_lettered`,
  `already_finished`, …), so they are easy to grep and to turn into alerts.

### The core is small and pluggable
- `raindrops-core` depends only on `slf4j-api`. It has no Spring, no reflection library and no bytecode generation.
- RainDrops talks to infrastructure only through three interfaces: `EventStore`, `AMQPBroker` and `EventCodec`.
  See [Store, broker and codec](#store-broker-and-codec).
- Startup validates processors and fails fast with a clear message: a duplicate name, a missing `on`, a bad return
  type, an injectee that is missing or ambiguous, a `timeout` method without a timeout value, and so on.

---

## How it works

```mermaid
sequenceDiagram
    participant API as REST / scheduler
    participant E as EventEmitter
    participant S as EventStore
    participant B as AMQPBroker
    participant P as Processor queue (e.g. order_decider)

    API->>E: emit(OrderPlaced, OutProps.of(correlationId, "order-api"))
    E->>S: saveSending (not yet sent)
    E->>B: send, routing key "order_placed" (confirmed)
    E->>S: markSent
    B-->>P: deliver
    P->>S: saveReceived (group serialized, event stored, count += 1)
    Note over P,S: PENDING until the last expected event arrives, then RUNNING
    P->>P: on(...) on a worker (new instance)
    P->>S: markFinished: status COMPLETED + returned events, atomically
    P->>B: send returned events
    P->>S: markSent
```

The lifecycle of one group, keyed by `(correlationId, processorName)`:

```
           first event               last expected event            on() returns
 (none) ───────────────► PENDING ─────────────────────► RUNNING ───────────────────► COMPLETED
                                                           │
                                                           │ on() overruns timeout
                                                           ├────────────────────────► TIMEDOUT
                                                           │
                                                           │ on() throws → unhandled_error;
                                                           └── group stays RUNNING until rerun(...)
```

---

## Store, broker and codec

RainDrops depends on three small interfaces, all in `raindrops-core`:

| Interface | Responsibility |
|---|---|
| `EventStore` | Outbox, group state and received events: six methods with clear atomicity contracts |
| `AMQPBroker` | Send with confirm, consume with manual ack, bind queues to routing keys |
| `EventCodec` | Turn events into bytes and back |

**`raindrops-adaptors` ships ready-to-use implementations:**

- `PostgreStore`: an `EventStore` on **PostgreSQL** (13+), using any `DataSource`. `createSchema()` creates its three tables.
- `RabbitMQBroker`: an `AMQPBroker` on **RabbitMQ** (3.x / 4.x), with publisher confirms and automatic channel recovery.
- `JacksonEventCodec`: an `EventCodec` on **Jackson**.

The Quickstart, the Tutorial and the example use these adaptors. To run on other infrastructure, implement the
interfaces. The Tutorial's [adaptor section](TUTORIAL.md#16-writing-your-own-adaptors) lists what each method must guarantee.

---

## What it takes

The complete order-fulfilment system in [raindrops-example](https://github.com/mananvpanchal/raindrops-example) has nine processors: three parallel checks, a four-event
join, compensation, shipping, payment capture and customer notification, plus error reporting. Here is what you write
to build it:

- **One class per step, with one method.** Most `on` methods are only a few lines of business logic.
- **One annotation per event type**, on a plain record.
- **About 20 lines of wiring** in `main`: create a store, a broker and a codec, then `new RainDrops(processors, injectees, broker, codec, store)`.
- **One call to start a flow**: `emitter.emit(event, OutProps.of(correlationId, "order-api"))`.

What you don't write:

- queue declarations or bindings
- join tables, counters or locks
- dedup checks
- outbox tables or a publishing relay
- timeout schedulers
- replay scripts
- configuration files

The core library depends only on `slf4j-api`.

---

## Semantics you should know

- **A processor runs at most once per flow.**
- **The first copy wins.** A group keeps the first event of each name it receives. Redeliveries, resends and
  competing emitters of the same event name are ignored.
- **At-least-once delivery, at-most-once run.** An event may be delivered more than once; `on` completes at most
  once per group. A `timeout` method's side effects can still happen after a concurrent `rerun` has finished the
  group. In that case only its events are discarded.
- **A join has no waiting timeout.** If an expected event never arrives, the group stays `PENDING`. Watch the store
  for groups that have been `PENDING` too long (see the [Tutorial](TUTORIAL.md#14-operations-playbook)).
- **Timed-out groups can't be rerun.** Instead, emit the missing downstream event yourself (the Tutorial shows how).
- **`resendUnsent` only runs when you call it**, for example at startup and on a schedule.
- **History grows.** RainDrops doesn't delete stored events. Archive old ones to fit your retention policy.

---

## Repositories

| Repository | Artifact | Contents |
|---|---|---|
| [raindrops-core](https://github.com/frozenarc/raindrops-core) | `org.frozenarc:raindrops-core` | Annotations, engine, and the `EventStore`, `AMQPBroker` and `EventCodec` interfaces. Depends on `slf4j-api` only. |
| [raindrops-adaptors](https://github.com/frozenarc/raindrops-adaptors) | `org.frozenarc:raindrops-adaptors` | `PostgreStore`, `RabbitMQBroker`, `JacksonEventCodec` |
| [raindrops-example](https://github.com/mananvpanchal/raindrops-example) | – | Order-fulfilment demo with nine failure scenarios, Docker Compose included |

## Requirements

- **JDK 25** (the modules compile with `--release 25`)
- Maven 3.9+
- An `EventStore` and an `AMQPBroker`: the bundled adaptors or your own

## Installation

The current version is **0.1.0**, on Maven Central.

To use the bundled adaptors, depend on `raindrops-adaptors`:

```xml
<dependency>
    <groupId>org.frozenarc</groupId>
    <artifactId>raindrops-adaptors</artifactId>   <!-- brings raindrops-core -->
    <version>0.1.0</version>
</dependency>
```

If you bring your own `EventStore` and `AMQPBroker`, depend on `raindrops-core` alone:

```xml
<dependency>
    <groupId>org.frozenarc</groupId>
    <artifactId>raindrops-core</artifactId>
    <version>0.1.0</version>
</dependency>
```

### Building from source

```bash
git clone https://github.com/frozenarc/raindrops-core.git
git clone https://github.com/frozenarc/raindrops-adaptors.git
(cd raindrops-core     && mvn install)
(cd raindrops-adaptors && mvn install)
```

## Documentation

- **[QUICKSTART.md](QUICKSTART.md)**: a working three-processor join in about 10 minutes
- **[TUTORIAL.md](TUTORIAL.md)**: an order-fulfilment system built step by step, covering fan-out, declarative fan-in, compensation,
  timeouts, errors and rerun, dead letters, outbox recovery, testing and operations
- **[raindrops-example](https://github.com/mananvpanchal/raindrops-example)**: the runnable version of the tutorial

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

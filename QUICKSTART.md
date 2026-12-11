# RainDrops Quickstart

In about 10 minutes you'll build a loan-approval flow:

```
                      ┌──► credit_scorer ───(credit_scored)────┐
loan_applied ─────────┤                                        ├──► loan_decider (fan-in of 3 events)
                      ├──► income_verifier ─(income_verified)──┤
                      └────────────────────────────────────────┘
```

Two processors react to `loan_applied` in parallel. A third processor waits for the application **and** both results,
then decides. You won't write any routing, saga or dedup code.

---

## 1. Prerequisites

- JDK 25, Maven 3.9+, Docker

This Quickstart uses the bundled adaptors from `raindrops-adaptors` for the `EventStore` and the `AMQPBroker`
(see [Store, broker and codec](README.md#store-broker-and-codec)). Start the two services they connect to. The
broker's default `guest` user only works over localhost, and connections into a container aren't localhost, so
create a separate user:

```bash
docker run -d --name rd-postgres -p 5432:5432 \
  -e POSTGRES_DB=raindrops -e POSTGRES_USER=raindrops -e POSTGRES_PASSWORD=raindrops postgres:17

docker run -d --name rd-rabbit -p 5672:5672 -p 15672:15672 \
  -e RABBITMQ_DEFAULT_USER=raindrops -e RABBITMQ_DEFAULT_PASS=raindrops rabbitmq:4-management
```

## 2. Project setup

`pom.xml`:

```xml
<properties>
    <maven.compiler.release>25</maven.compiler.release>
</properties>

<dependencies>
    <dependency>
        <groupId>org.frozenarc</groupId>
        <artifactId>raindrops-adaptors</artifactId>
        <version>0.1.0</version>
    </dependency>
    <dependency>
        <groupId>org.slf4j</groupId>
        <artifactId>slf4j-simple</artifactId>
        <version>2.0.13</version>
    </dependency>
</dependencies>
```

`raindrops-adaptors` 0.1.0 comes from Maven Central and brings in `raindrops-core` and the client libraries its adaptors need.

## 3. Events

An event is any Jackson-serializable type annotated with `@Event`. The name is the routing key.

```java
package loans.event;

import org.frozenarc.raindrops.core.processor.Event;
import java.math.BigDecimal;

@Event(name = "loan_applied")
public record LoanApplied(String applicationId, String applicant, BigDecimal amount) {}
```

The next two use the same package and imports:

```java
@Event(name = "credit_scored")
public record CreditScored(String applicationId, int score) {}
```

```java
@Event(name = "income_verified")
public record IncomeVerified(String applicationId, boolean verified, BigDecimal annualIncome) {}
```

## 4. Processors

A processor is a class annotated with `@EventProcessor`. It has exactly one `on` method. The parameters of `on`
are the events it waits for. An optional last `InProps` parameter carries the flow's metadata.

```java
package loans.processor;

import loans.event.*;
import org.frozenarc.raindrops.core.emitter.Emittable;
import org.frozenarc.raindrops.core.emitter.OutProps;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.processor.InProps;
import java.util.List;

@EventProcessor(name = "credit_scorer")
public class CreditScorer {

    public List<Emittable> on(LoanApplied applied, InProps in) {
        int score = applied.applicant().startsWith("risky") ? 540 : 720;
        return List.of(new Emittable(new CreditScored(applied.applicationId(), score), OutProps.of(in)));
    }
}
```

`IncomeVerifier` uses the same imports, plus `java.math.BigDecimal`:

```java
@EventProcessor(name = "income_verifier")
public class IncomeVerifier {

    public List<Emittable> on(LoanApplied applied, InProps in) {
        return List.of(new Emittable(new IncomeVerified(applied.applicationId(), true, new BigDecimal("90000")),
                                     OutProps.of(in)));
    }
}
```

The fan-in step. It runs **once per application**, after all three events have arrived, in any order:

```java
package loans.processor;

import loans.event.*;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.math.BigDecimal;

@EventProcessor(name = "loan_decider")
public class LoanDecider {

    private static final Logger log = LoggerFactory.getLogger(LoanDecider.class);

    public void on(LoanApplied applied, CreditScored credit, IncomeVerified income) {
        boolean approved = credit.score() >= 650
                           && income.verified()
                           && applied.amount().compareTo(income.annualIncome().divide(BigDecimal.TWO)) <= 0;
        log.info("Application {} for {}: {}", applied.applicationId(), applied.amount(), approved ? "APPROVED" : "DECLINED");
    }
}
```

`OutProps.of(in)` passes the correlation id on to the new event and records which events caused it. A processor
that returns `void` emits nothing.

## 5. Wiring

```java
package loans;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import loans.event.LoanApplied;
import loans.processor.*;
import org.frozenarc.raindrops.adaptors.broker.RabbitMQBroker;
import org.frozenarc.raindrops.adaptors.codec.JacksonEventCodec;
import org.frozenarc.raindrops.adaptors.store.PostgreStore;
import org.frozenarc.raindrops.core.RainDrops;
import org.frozenarc.raindrops.core.emitter.OutProps;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class LoanApp {

    public static void main(String[] args) throws Exception {
        Set<Class<?>> processors = Set.of(CreditScorer.class, IncomeVerifier.class, LoanDecider.class);
        ObjectMapper mapper = new ObjectMapper();

        HikariConfig db = new HikariConfig();
        db.setJdbcUrl("jdbc:postgresql://localhost:5432/raindrops");
        db.setUsername("raindrops");
        db.setPassword("raindrops");
        db.setMaximumPoolSize(processors.size() + 1);
        HikariDataSource dataSource = new HikariDataSource(db);

        PostgreStore store = new PostgreStore(dataSource, mapper);
        store.createSchema();                                   // idempotent

        ConnectionFactory rabbit = new ConnectionFactory();
        rabbit.setHost("localhost");
        rabbit.setUsername("raindrops");
        rabbit.setPassword("raindrops");

        RabbitMQBroker broker = new RabbitMQBroker(rabbit,
                                                   "raindrops",              // exchange
                                                   10,                       // prefetch per queue
                                                   processors.size(),        // publish channels
                                                   processors.size() + 1);   // consumer threads: one per queue (+ dead letter)

        RainDrops rainDrops = new RainDrops(processors, List.of(), broker, new JacksonEventCodec(mapper), store);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            rainDrops.shutdown();       // first: stop consuming, drain the deliveries in flight
            broker.close();
            dataSource.close();
        }));

        rainDrops.resendUnsent(java.time.Duration.ofMinutes(1), 1_000);   // recover anything a previous run left unsent

        for (String applicant : List.of("alice", "risky-bob")) {
            String correlationId = UUID.randomUUID().toString();       // one flow = one correlation id
            rainDrops.getEmitter().emit(new LoanApplied("APP-" + correlationId.substring(0, 8), applicant, new BigDecimal("25000")),
                                        OutProps.of(correlationId, "loan-api"));
        }

        Thread.currentThread().join();
    }
}
```

## 6. Run it

```bash
mvn -q compile exec:java -Dexec.mainClass=loans.LoanApp
```

Expected output, in some order:

```
INFO loans.processor.LoanDecider - Application APP-3f9c2a1b for 25000: APPROVED
INFO loans.processor.LoanDecider - Application APP-8e01d4c7 for 25000: DECLINED
```

## 7. Look inside

Everything RainDrops did is recorded in the `EventStore`. The bundled store is a plain database, so you can query it:

```sql
-- the state of each processor, per flow
SELECT correlation_id, processor_name, status, received_count, expected_count
FROM rd_processor_status ORDER BY created_at;

-- every event this app emitted, with what caused it
SELECT event_name, emitted_by, cause_event_ids, sent_at
FROM rd_emitter_event ORDER BY emitted_at;
```

You'll see `loan_decider` reach `COMPLETED` with `received_count = 3`. Each `credit_scored` / `income_verified` lists
the `loan_applied` event id in `cause_event_ids`.

In the broker's management UI (<http://localhost:15672>) you'll find one durable queue per processor, named after the processor
and bound to the event names in its `on` signature.

## 8. Try the guarantees

- **Restart mid-flight.** Kill the app between emits and start it again. Pending groups continue from the stored events.
- **Make `CreditScorer` throw.** You'll see an `unhandled_error` and the group stays `RUNNING`. Fix the code, restart,
  and call `rainDrops.rerun(correlationId, "credit_scorer")`.
- **Add a timeout.** Use `@EventProcessor(name = "credit_scorer", timeout = 2)`, add a `Thread.sleep(5000)` to `on`, and add a
  `public List<Emittable> timeout(LoanApplied applied, InProps in)` that returns a fallback score.

## Next

- **[TUTORIAL.md](TUTORIAL.md)** covers compensation, chained joins, concurrency, error processors, dead letters,
  outbox recovery, testing and operations.
- **[raindrops-example](https://github.com/mananvpanchal/raindrops-example)** is a complete order-fulfilment system
  with nine failure scenarios. Clone it, then run `cp .env.example .env && mvn package && docker compose up --build`.

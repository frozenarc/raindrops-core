/*
 * Copyright 2026 Manan V. Panchal
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.frozenarc.raindrops.core;

import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.emitter.EmitException;
import org.frozenarc.raindrops.core.emitter.Emittable;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.emitter.OutProps;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.processor.EventReceiver;
import org.frozenarc.raindrops.core.processor.InProps;
import org.frozenarc.raindrops.core.testkit.Await;
import org.frozenarc.raindrops.core.testkit.Events.A;
import org.frozenarc.raindrops.core.testkit.Events.B;
import org.frozenarc.raindrops.core.testkit.Events.C;
import org.frozenarc.raindrops.core.testkit.Events.D;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.InMemoryCodec;
import org.frozenarc.raindrops.core.testkit.InMemoryStore;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Op;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Status;
import org.frozenarc.raindrops.core.testkit.Probe;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whole flows through RainDrops on the in-memory broker and store.
 */
public class RainDropsTest {

    @EventProcessor(name = "join")
    public static class Join {
        List<Emittable> on(A a, B b, InProps in) {
            return List.of(new Emittable(new C(a.value() + b.value()), OutProps.of(in)));
        }
    }

    @EventProcessor(name = "sink")
    public static class Sink {
        private final Probe probe;

        public Sink(Probe probe) {
            this.probe = probe;
        }

        void on(C c, InProps in) {
            probe.record(c);
            probe.record(in);
        }
    }

    /**
     * Fails its first run; the counter is injected because each run gets a new instance.
     */
    @EventProcessor(name = "flaky")
    public static class Flaky {
        private final Probe probe;
        private final AtomicInteger runs;

        public Flaky(Probe probe, AtomicInteger runs) {
            this.probe = probe;
            this.runs = runs;
        }

        void on(D d) {
            if (runs.incrementAndGet() == 1) {
                throw new IllegalStateException("first run fails");
            }
            probe.record("flaky-done");
        }
    }

    @EventProcessor(name = "errors")
    public static class Errors {
        private final Probe probe;

        public Errors(Probe probe) {
            this.probe = probe;
        }

        void on(ErrorEvent error) {
            probe.record(error);
        }
    }

    private final InMemoryBroker broker = new InMemoryBroker();
    private final InMemoryCodec codec = new InMemoryCodec();
    private final InMemoryStore store = new InMemoryStore();
    private final Probe probe = new Probe();
    private RainDrops raindrops;

    @BeforeEach
    void start() {
        raindrops = new RainDrops(new LinkedHashSet<>(List.of(Join.class, Sink.class, Flaky.class, Errors.class)),
                                  List.of(probe, new AtomicInteger()),
                                  broker,
                                  codec,
                                  store);
    }

    @AfterEach
    void stop() {
        probe.open();
        raindrops.shutdown();
        broker.close();
    }

    @Test
    void bindsQueuesNamedAfterProcessors() {
        assertEquals(Set.of("join"), broker.queuesBoundTo("a"));
        assertEquals(Set.of("join"), broker.queuesBoundTo("b"));
        assertEquals(Set.of("sink"), broker.queuesBoundTo("c"));
        assertEquals(Set.of("flaky"), broker.queuesBoundTo("d"));
        assertEquals(Set.of("errors"), broker.queuesBoundTo(ErrorEvent.NAME));
        assertEquals(Set.of("dead_letter"), broker.queuesBoundTo(DeadLetter.NAME));
    }

    @Test
    void joinsEventsAndSendsReturnedEventWithCauses() {
        EventEmitter emitter = raindrops.getEmitter();
        OutProps outA = OutProps.of("order-1", "test");
        OutProps outB = OutProps.of("order-1", "test");

        emitter.emit(new A("x"), outA);
        emitter.emit(new B("y"), outB);

        Await.until(() -> !probe.calls(C.class).isEmpty());
        assertEquals(List.of(new C("xy")), probe.calls(C.class));
        InProps in = probe.calls(InProps.class).get(0);
        assertEquals("order-1", in.correlationId());
        assertEquals("join", in.eventMetaMap().get("c").emittedBy());
        assertEquals(Set.of(outA.eventId(), outB.eventId()),
                     Set.copyOf((List<?>) in.eventMetaMap().get("c").headers().get(AMQPProps.CAUSE_EVENT_IDS)));
        Await.until(() -> store.status("order-1", "join").equals(Optional.of(Status.COMPLETED)));
        Await.until(() -> store.status("order-1", "sink").equals(Optional.of(Status.COMPLETED)));
        Await.until(() -> store.unsentIds().isEmpty());
    }

    @Test
    void errorReachesErrorProcessorAndRerunCompletesGroup() {
        raindrops.getEmitter().emit(new D("d1"), OutProps.of("order-2", "test"));

        Await.until(() -> !probe.calls(ErrorEvent.class).isEmpty());
        ErrorEvent error = probe.calls(ErrorEvent.class).get(0);
        assertEquals("order-2", error.correlationId());
        assertEquals("flaky", error.processorName());
        assertEquals(ErrorEvent.FailedIn.ON, error.failedIn());
        assertEquals(Optional.of(Status.RUNNING), store.status("order-2", "flaky"));

        assertTrue(raindrops.rerun("order-2", "flaky"));

        assertTrue(probe.calls().contains("flaky-done"));
        assertEquals(Optional.of(Status.COMPLETED), store.status("order-2", "flaky"));
        assertFalse(raindrops.rerun("order-2", "flaky"));
    }

    @Test
    void rerunReturnsFalseWhenStoreFails() {
        raindrops.getEmitter().emit(new D("d1"), OutProps.of("order-3", "test"));
        Await.until(() -> !probe.calls(ErrorEvent.class).isEmpty());
        store.fail(Op.FIND_UNFINISHED);

        assertFalse(raindrops.rerun("order-3", "flaky"));

        assertFalse(probe.calls().contains("flaky-done"));
        assertEquals(Optional.of(Status.RUNNING), store.status("order-3", "flaky"));
    }

    @Test
    void rerunWithoutUnfinishedGroupReturnsFalse() {
        assertFalse(raindrops.rerun("unknown-order", "flaky"));
    }

    @Test
    void rerunRejectsUnknownAndErrorProcessors() {
        assertThrows(IllegalArgumentException.class, () -> raindrops.rerun("order-1", "missing"));
        assertThrows(IllegalArgumentException.class, () -> raindrops.rerun("order-1", "errors"));
    }

    @Test
    void resendUnsentSendsEventsTheBrokerRejected() {
        broker.failSendsTo("c");
        OutProps out = OutProps.of("order-4", "test");
        assertThrows(EmitException.class, () -> raindrops.getEmitter().emit(new C("z"), out));
        broker.restoreSendsTo("c");

        assertEquals(1, raindrops.resendUnsent(Duration.ZERO, 10));

        Await.until(() -> probe.calls(C.class).contains(new C("z")));
        assertEquals(out.eventId(), probe.calls(InProps.class).get(0).eventMetaMap().get("c").eventId());
        assertTrue(store.unsentIds().isEmpty());
        assertEquals(0, raindrops.resendUnsent(Duration.ZERO, 10));
    }

    @Test
    void resendUnsentLeavesRecentEvents() {
        broker.failSendsTo("c");
        assertThrows(EmitException.class, () -> raindrops.getEmitter().emit(new C("z"), OutProps.of("order-5", "test")));
        broker.restoreSendsTo("c");

        assertEquals(0, raindrops.resendUnsent(Duration.ofMinutes(1), 10));

        assertEquals(1, store.unsentIds().size());
    }

    @Test
    void storeFailureParksEventInDeadLetterQueue() {
        store.fail(Op.SAVE_RECEIVED);
        raindrops.getEmitter().emit(new D("d1"), OutProps.of("order-6", "test"));

        List<AMQPProps> received = new CopyOnWriteArrayList<>();
        Await.until(() -> {
            raindrops.getDeadLetter(acking(received));
            return !received.isEmpty();
        });

        AMQPProps props = received.get(0);
        assertEquals("order-6", props.correlationId());
        assertEquals("d", props.type());
        assertEquals("flaky", props.headers().get(DeadLetter.PROCESSOR_NAME));
        assertEquals("SAVE_RECEIVED failed", props.headers().get(DeadLetter.ERROR));
        assertTrue(broker.acked().contains(props.deliveryTag()));
    }

    @Test
    void listenDeadLetterReceivesDeadLetters() {
        List<AMQPProps> received = new CopyOnWriteArrayList<>();
        raindrops.listenDeadLetter(acking(received));
        store.fail(Op.SAVE_RECEIVED);

        raindrops.getEmitter().emit(new D("d1"), OutProps.of("order-7", "test"));

        Await.until(() -> !received.isEmpty());
        assertEquals("flaky", received.get(0).headers().get(DeadLetter.PROCESSOR_NAME));
        assertTrue(broker.acked().contains(received.get(0).deliveryTag()));
    }

    @Test
    void getDeadLetterOnEmptyQueueDoesNothing() {
        AtomicBoolean called = new AtomicBoolean();

        raindrops.getDeadLetter((event, props, delivery) -> called.set(true));

        assertFalse(called.get());
    }

    @Test
    void acceptsNullInjectees() {
        InMemoryBroker ownBroker = new InMemoryBroker();
        RainDrops own = new RainDrops(Set.of(Join.class), null, ownBroker, codec, new InMemoryStore());
        try {
            assertEquals(Set.of("join"), ownBroker.queuesBoundTo("a"));
        } finally {
            own.shutdown();
            ownBroker.close();
        }
    }

    @Test
    void shutdownCancelsEveryConsumer() {
        InMemoryBroker ownBroker = new InMemoryBroker();
        RainDrops own = new RainDrops(Set.of(Join.class, Sink.class), List.of(probe), ownBroker, codec, new InMemoryStore());
        own.listenDeadLetter((event, props, delivery) -> {
        });

        own.shutdown();

        assertEquals(Set.of("join", "sink", "dead_letter"), ownBroker.cancelled());
        ownBroker.close();
    }

    private static EventReceiver acking(List<AMQPProps> received) {
        return (event, props, delivery) -> {
            received.add(props);
            try {
                delivery.ack();
            } catch (AMQPException e) {
                throw new IllegalStateException(e);
            }
        };
    }
}

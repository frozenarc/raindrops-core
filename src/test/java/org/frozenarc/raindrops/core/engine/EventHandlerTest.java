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

package org.frozenarc.raindrops.core.engine;

import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.emitter.Emittable;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.emitter.OutProps;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.processor.InProps;
import org.frozenarc.raindrops.core.store.FinalStatus;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.testkit.Await;
import org.frozenarc.raindrops.core.testkit.Events.A;
import org.frozenarc.raindrops.core.testkit.Events.B;
import org.frozenarc.raindrops.core.testkit.Events.C;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.InMemoryCodec;
import org.frozenarc.raindrops.core.testkit.InMemoryStore;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Op;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Status;
import org.frozenarc.raindrops.core.testkit.Probe;
import org.frozenarc.raindrops.core.testkit.TestData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventHandlerTest {

    // ---- processors ----

    @EventProcessor(name = "recorder")
    public static class Recorder {
        private final Probe probe;

        public Recorder(Probe probe) {
            this.probe = probe;
        }

        void on(A a, B b, InProps in) {
            probe.record(a);
            probe.record(b);
            probe.record(in);
        }
    }

    @EventProcessor(name = "forwarder")
    public static class Forwarder {
        List<Emittable> on(A a, InProps in) {
            return List.of(new Emittable(new C(a.value()), OutProps.of(in)));
        }
    }

    @EventProcessor(name = "failing")
    public static class Failing {
        void on(A a) {
            throw new IllegalStateException("boom");
        }
    }

    @EventProcessor(name = "failing-constructor")
    public static class FailingConstructor {
        public FailingConstructor() {
            throw new IllegalStateException("constructor boom");
        }

        void on(A a) {
        }
    }

    @EventProcessor(name = "counting")
    public static class Counting {
        public Counting(Probe probe) {
            probe.record("constructed");
        }

        void on(A a) {
        }
    }

    @EventProcessor(name = "slow", timeout = 100, timeUnit = TimeUnit.MILLISECONDS)
    public static class Slow {
        private final Probe probe;

        public Slow(Probe probe) {
            this.probe = probe;
        }

        void on(A a) throws InterruptedException {
            probe.awaitGate();
        }

        List<Emittable> timeout(A a, InProps in) {
            probe.record("timeout");
            return List.of(new Emittable(new C("timed-out"), OutProps.of(in)));
        }
    }

    @EventProcessor(name = "slow-without-timeout-method", timeout = 100, timeUnit = TimeUnit.MILLISECONDS)
    public static class SlowWithoutTimeoutMethod {
        private final Probe probe;

        public SlowWithoutTimeoutMethod(Probe probe) {
            this.probe = probe;
        }

        void on(A a) throws InterruptedException {
            probe.awaitGate();
        }
    }

    @EventProcessor(name = "slow-broken-timeout", timeout = 100, timeUnit = TimeUnit.MILLISECONDS)
    public static class SlowBrokenTimeout {
        private final Probe probe;

        public SlowBrokenTimeout(Probe probe) {
            this.probe = probe;
        }

        void on(A a) throws InterruptedException {
            probe.awaitGate();
        }

        void timeout(A a) {
            throw new IllegalStateException("timeout boom");
        }
    }

    @EventProcessor(name = "late", timeout = 100, timeUnit = TimeUnit.MILLISECONDS)
    public static class Late {
        private final Probe probe;

        public Late(Probe probe) {
            this.probe = probe;
        }

        List<Emittable> on(A a, InProps in) {
            probe.awaitGateUninterruptibly();
            probe.record("late-done");
            return List.of(new Emittable(new C("late"), OutProps.of(in)));
        }
    }

    @EventProcessor(name = "pool", workerCount = 2)
    public static class Pool {
        private final Probe probe;

        public Pool(Probe probe) {
            this.probe = probe;
        }

        void on(A a) throws InterruptedException {
            probe.enter();
            try {
                probe.awaitGate();
                probe.record(a);
            } finally {
                probe.exit();
            }
        }
    }

    // ---- fixture ----

    private final InMemoryBroker broker = new InMemoryBroker();
    private final InMemoryCodec codec = new InMemoryCodec();
    private final InMemoryStore store = new InMemoryStore();
    private final EventEmitter emitter = new EventEmitter(broker, codec, store);
    private final EventHandler handler = new EventHandler(codec, emitter, store);
    private final Probe probe = new Probe();

    @AfterEach
    void tearDown() {
        probe.open();
        handler.shutdown();
        broker.close();
    }

    // ---- completed runs ----

    @Test
    void completedRunPassesEventsAndInProps() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Recorder.class);
        List<Storable> group = runningGroup("c1", descriptor, new A("a1"), new B("b1"));

        assertTrue(handler.rerun(descriptor, group, "c1"));

        assertEquals(List.of(new A("a1")), probe.calls(A.class));
        assertEquals(List.of(new B("b1")), probe.calls(B.class));
        InProps in = probe.calls(InProps.class).get(0);
        assertEquals("c1", in.correlationId());
        assertEquals("recorder", in.processorName());
        assertEquals(Set.of("a", "b"), in.eventMetaMap().keySet());
        assertEquals(eventIdOf(group, "a"), in.eventMetaMap().get("a").eventId());
        assertEquals(TestData.SENDER, in.eventMetaMap().get("a").emittedBy());
        assertEquals(Optional.of(Status.COMPLETED), store.status("c1", "recorder"));
    }

    @Test
    void returnedEventsAreStoredWithStatusThenSentAndMarkedSent() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Forwarder.class);
        List<Storable> group = runningGroup("c1", descriptor, new A("a1"));

        assertTrue(handler.rerun(descriptor, group, "c1"));

        List<InMemoryBroker.Sent> sent = broker.sent("c");
        assertEquals(1, sent.size());
        AMQPProps props = sent.get(0).props();
        assertEquals(new C("a1"), codec.decode(sent.get(0).event(), C.class));
        assertEquals("c1", props.correlationId());
        assertEquals("forwarder", props.appId());
        assertEquals("c", props.type());
        assertEquals(List.of(eventIdOf(group, "a")), props.headers().get(AMQPProps.CAUSE_EVENT_IDS));
        assertEquals(Instant.parse((String) props.headers().get(AMQPProps.EMITTED_AT)), props.timestamp());
        Storable stored = store.outgoing(props.messageId()).orElseThrow();
        assertEquals("forwarder", stored.processorName());
        assertTrue(store.isSent(props.messageId()));
        assertEquals(Optional.of(Status.COMPLETED), store.status("c1", "forwarder"));
    }

    @Test
    void returnedEventStaysUnsentWhenSendFails() throws Exception {
        broker.failSendsTo("c");
        ProcessorDescriptor descriptor = descriptor(Forwarder.class);

        assertTrue(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        assertEquals(1, store.unsentIds().size());
        assertEquals(Optional.of(Status.COMPLETED), store.status("c1", "forwarder"));
    }

    @Test
    void storeFailureAtFinishSendsNothing() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Forwarder.class);
        List<Storable> group = runningGroup("c1", descriptor, new A("a1"));
        store.fail(Op.MARK_FINISHED);

        assertFalse(handler.rerun(descriptor, group, "c1"));

        assertTrue(broker.sent("c").isEmpty());
        assertEquals(Optional.of(Status.RUNNING), store.status("c1", "forwarder"));
    }

    @Test
    void groupAlreadyFinishedSendsNothing() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Forwarder.class);
        List<Storable> group = runningGroup("c1", descriptor, new A("a1"));
        assertTrue(handler.rerun(descriptor, group, "c1"));

        assertFalse(handler.rerun(descriptor, group, "c1"));

        assertEquals(1, broker.sent("c").size());
    }

    @Test
    void eachRunGetsNewProcessorInstance() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Counting.class);

        handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1");
        handler.rerun(descriptor, runningGroup("c2", descriptor, new A("a2")), "c2");

        assertEquals(List.of("constructed", "constructed"), probe.calls());
    }

    // ---- failed runs ----

    @Test
    void failingOnEmitsUnhandledErrorAndStaysRunning() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Failing.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        ErrorEvent error = onlyErrorEvent();
        assertEquals("c1", error.correlationId());
        assertEquals("failing", error.processorName());
        assertEquals(ErrorEvent.FailedIn.ON, error.failedIn());
        assertTrue(error.stackTrace().startsWith("java.lang.IllegalStateException: boom"), error.stackTrace());
        assertEquals(Optional.of(Status.RUNNING), store.status("c1", "failing"));
    }

    @Test
    void failingConstructorEmitsUnhandledError() throws Exception {
        ProcessorDescriptor descriptor = descriptor(FailingConstructor.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        assertTrue(onlyErrorEvent().stackTrace().startsWith("java.lang.IllegalStateException: constructor boom"));
    }

    @Test
    void undecodableEventEmitsUnhandledError() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Failing.class);
        List<Storable> group = store.saveReceived(TestData.storable("c1", "failing", "a", new byte[]{1}), 1);

        assertFalse(handler.rerun(descriptor, group, "c1"));

        assertTrue(onlyErrorEvent().stackTrace().contains("CodecException"));
    }

    // ---- timeouts ----

    @Test
    void timeoutRunsTimeoutMethodAndKeepsItsEvents() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Slow.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        assertEquals(Optional.of(Status.TIMEDOUT), store.status("c1", "slow"));
        assertTrue(probe.calls().contains("timeout"));
        List<InMemoryBroker.Sent> sent = broker.sent("c");
        assertEquals(1, sent.size());
        assertEquals(new C("timed-out"), codec.decode(sent.get(0).event(), C.class));
        assertTrue(broker.sent(ErrorEvent.NAME).isEmpty());
    }

    @Test
    void timeoutWithoutTimeoutMethodMarksTimedOut() throws Exception {
        ProcessorDescriptor descriptor = descriptor(SlowWithoutTimeoutMethod.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        assertEquals(Optional.of(Status.TIMEDOUT), store.status("c1", "slow-without-timeout-method"));
    }

    @Test
    void failingTimeoutMethodEmitsUnhandledErrorAndMarksTimedOut() throws Exception {
        ProcessorDescriptor descriptor = descriptor(SlowBrokenTimeout.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));

        ErrorEvent error = onlyErrorEvent();
        assertEquals(ErrorEvent.FailedIn.TIMEOUT, error.failedIn());
        assertTrue(error.stackTrace().contains("timeout boom"));
        assertEquals(Optional.of(Status.TIMEDOUT), store.status("c1", "slow-broken-timeout"));
    }

    @Test
    void timeoutEventsAreDroppedWhenGroupIsNotRunning() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Slow.class);
        List<Storable> notStored = List.of(TestData.storable("c1", "slow", "a", codec.encode(new A("a1"))));

        assertFalse(handler.rerun(descriptor, notStored, "c1"));

        assertTrue(probe.calls().contains("timeout"));
        assertTrue(broker.sent("c").isEmpty());
        assertEquals(List.of(FinalStatus.TIMEDOUT), store.finishCalls());
    }

    @Test
    void lateResultIsDiscarded() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Late.class);

        assertFalse(handler.rerun(descriptor, runningGroup("c1", descriptor, new A("a1")), "c1"));
        probe.open();
        Await.until(() -> probe.calls().contains("late-done"));
        Await.pause(200);

        assertTrue(broker.sent("c").isEmpty());
        assertEquals(List.of(FinalStatus.TIMEDOUT), store.finishCalls());
        assertEquals(Optional.of(Status.TIMEDOUT), store.status("c1", "late"));
    }

    // ---- workers ----

    @Test
    void workerCountLimitsConcurrentRuns() throws Exception {
        ProcessorDescriptor descriptor = descriptor(Pool.class);
        List<List<Storable>> groups = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            groups.add(runningGroup("c" + i, descriptor, new A("a" + i)));
        }
        ExecutorService consumer = Executors.newSingleThreadExecutor();
        try {
            for (int i = 0; i < groups.size(); i++) {
                List<Storable> group = groups.get(i);
                String correlationId = "c" + (i + 1);
                consumer.execute(() -> handler.onEventsWorker(descriptor, group, correlationId));
            }
            Await.until(() -> probe.running() == 2);
            Await.pause(200);
            assertEquals(2, probe.maxRunning());

            probe.open();
            Await.until(() -> probe.calls(A.class).size() == 4);

            assertEquals(2, probe.maxRunning());
            Await.until(() -> store.status("c4", "pool").equals(Optional.of(Status.COMPLETED)));
        } finally {
            consumer.shutdownNow();
        }
    }

    // ---- helpers ----

    private ProcessorDescriptor descriptor(Class<?> processorClass) {
        List<ProcessorDescriptor> found = new ArrayList<>();
        new ProcessorRegistry(Set.of(processorClass), List.of(probe)).forEach(found::add);
        return found.get(0);
    }

    private List<Storable> runningGroup(String correlationId, ProcessorDescriptor descriptor, Object... events) throws Exception {
        List<Storable> group = List.of();
        for (Object event : events) {
            group = store.saveReceived(TestData.storable(correlationId, descriptor.eventProcessor().name(),
                                                         TestData.nameOf(event), codec.encode(event)),
                                       events.length);
        }
        assertEquals(events.length, group.size());
        return group;
    }

    private static String eventIdOf(List<Storable> group, String eventName) {
        return group.stream().filter(s -> s.eventName().equals(eventName)).findFirst().orElseThrow().eventId();
    }

    private ErrorEvent onlyErrorEvent() throws Exception {
        List<InMemoryBroker.Sent> errors = broker.sent(ErrorEvent.NAME);
        assertEquals(1, errors.size());
        ErrorEvent error = (ErrorEvent) codec.decode(errors.get(0).event(), ErrorEvent.class);
        assertNotNull(error);
        return error;
    }
}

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
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.processor.Delivery;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.testkit.Events.A;
import org.frozenarc.raindrops.core.testkit.Events.B;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.InMemoryCodec;
import org.frozenarc.raindrops.core.testkit.InMemoryStore;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Op;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Status;
import org.frozenarc.raindrops.core.testkit.TestData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventPersistorTest {

    @EventProcessor(name = "join")
    public static class Join {
        void on(A a, B b) {
        }
    }

    private final InMemoryBroker broker = new InMemoryBroker();
    private final InMemoryCodec codec = new InMemoryCodec();
    private final InMemoryStore store = new InMemoryStore();
    private final EventPersistor persistor = new EventPersistor(store, new EventEmitter(broker, codec, store));
    private final ProcessorDescriptor descriptor = descriptor();

    @AfterEach
    void tearDown() {
        broker.close();
    }

    @Test
    void storesAndAcksEventWithoutCompletingGroup() throws Exception {
        AMQPProps props = TestData.received("c1", "a", 1);

        List<Storable> group = persistor.persistReceived(descriptor, codec.encode(new A("a1")), props, new Delivery(broker, props));

        assertEquals(List.of(), group);
        assertEquals(Set.of(1L), broker.acked());
        assertEquals(Optional.of(Status.PENDING), store.status("c1", "join"));
    }

    @Test
    void lastEventReturnsWholeGroup() throws Exception {
        AMQPProps first = TestData.received("c1", "a", 1);
        AMQPProps last = TestData.received("c1", "b", 2,
                                           Map.of(AMQPProps.EMITTED_AT, TestData.EMITTED_AT,
                                                  AMQPProps.BROKER_HEADER_PREFIX + "gen", 1L,
                                                  "k", "v"));
        persistor.persistReceived(descriptor, codec.encode(new A("a1")), first, new Delivery(broker, first));

        List<Storable> group = persistor.persistReceived(descriptor, codec.encode(new B("b1")), last, new Delivery(broker, last));

        assertEquals(List.of("a", "b"), group.stream().map(Storable::eventName).toList());
        Storable b = group.get(1);
        assertEquals(last.messageId(), b.eventId());
        assertEquals("c1", b.correlationId());
        assertEquals("join", b.processorName());
        assertEquals(TestData.SENDER, b.emittedBy());
        assertEquals(TestData.EMITTED_AT, b.emittedAt());
        assertEquals(Map.of("k", "v", AMQPProps.CAUSE_EVENT_IDS, List.of()), b.headers());
        assertEquals(Set.of(1L, 2L), broker.acked());
        assertEquals(Optional.of(Status.RUNNING), store.status("c1", "join"));
    }

    @Test
    void foreignMessageIsDeadLetteredAndAcked() throws Exception {
        AMQPProps props = new AMQPProps("c1", null, "app", Instant.now(), "a", "join", Map.of(), Map.of(), 3, false);
        byte[] raw = codec.encode(new A("a1"));

        assertNull(persistor.persistReceived(descriptor, raw, props, new Delivery(broker, props)));

        AMQPProps deadLetter = onlyDeadLetter(raw);
        assertEquals("Not a RainDrops event: no messageId", deadLetter.headers().get(DeadLetter.ERROR));
        assertEquals("join", deadLetter.headers().get(DeadLetter.PROCESSOR_NAME));
        assertEquals(Set.of(3L), broker.acked());
        assertEquals(Optional.empty(), store.status("c1", "join"));
    }

    @Test
    void eventOnDoesNotTakeIsAckedAndDropped() throws Exception {
        AMQPProps props = TestData.received("c1", "c", 4);

        assertNull(persistor.persistReceived(descriptor, codec.encode(new A("a1")), props, new Delivery(broker, props)));

        assertEquals(Set.of(4L), broker.acked());
        assertTrue(broker.sent().isEmpty());
        assertEquals(Optional.empty(), store.status("c1", "join"));
    }

    @Test
    void storeFailureDeadLettersOriginalEvent() throws Exception {
        store.fail(Op.SAVE_RECEIVED);
        AMQPProps props = TestData.received("c1", "a", 5,
                                            Map.of(AMQPProps.EMITTED_AT, TestData.EMITTED_AT,
                                                   AMQPProps.BROKER_HEADER_PREFIX + "gen", 1L));
        byte[] raw = codec.encode(new A("a1"));

        assertNull(persistor.persistReceived(descriptor, raw, props, new Delivery(broker, props)));

        AMQPProps deadLetter = onlyDeadLetter(raw);
        assertEquals("SAVE_RECEIVED failed", deadLetter.headers().get(DeadLetter.ERROR));
        assertEquals(props.messageId(), deadLetter.messageId());
        assertEquals(props.correlationId(), deadLetter.correlationId());
        assertEquals("a", deadLetter.type());
        assertEquals(TestData.EMITTED_AT, deadLetter.headers().get(AMQPProps.EMITTED_AT));
        assertFalse(deadLetter.headers().containsKey(AMQPProps.BROKER_HEADER_PREFIX + "gen"));
        assertEquals(Set.of(5L), broker.acked());
    }

    /**
     * Takes about 10 s: EventPersistor waits that long before the nack.
     */
    @Test
    @Tag("slow")
    void deadLetterSendFailureNacksAfterPause() throws Exception {
        store.fail(Op.SAVE_RECEIVED);
        broker.failSendsTo(DeadLetter.NAME);
        AMQPProps props = TestData.received("c1", "a", 6);
        long started = System.nanoTime();

        persistor.persistReceived(descriptor, codec.encode(new A("a1")), props, new Delivery(broker, props));

        assertTrue(Duration.ofNanos(System.nanoTime() - started).toMillis() >= 9_000);
        assertEquals(Set.of(6L), broker.nacked());
        assertTrue(broker.acked().isEmpty());
    }

    private AMQPProps onlyDeadLetter(byte[] raw) {
        List<InMemoryBroker.Sent> deadLetters = broker.sent(DeadLetter.NAME);
        assertEquals(1, deadLetters.size());
        assertArrayEquals(raw, deadLetters.get(0).event());
        return deadLetters.get(0).props();
    }

    private static ProcessorDescriptor descriptor() {
        List<ProcessorDescriptor> found = new ArrayList<>();
        new ProcessorRegistry(Set.of(Join.class), List.of()).forEach(found::add);
        return found.get(0);
    }
}

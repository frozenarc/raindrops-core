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

package org.frozenarc.raindrops.core.emitter;

import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.codec.CodecException;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.store.StoreException;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.testkit.Events.A;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.InMemoryCodec;
import org.frozenarc.raindrops.core.testkit.InMemoryStore;
import org.frozenarc.raindrops.core.testkit.InMemoryStore.Op;
import org.frozenarc.raindrops.core.testkit.TestData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventEmitterTest {

    private final InMemoryBroker broker = new InMemoryBroker();
    private final InMemoryCodec codec = new InMemoryCodec();
    private final InMemoryStore store = new InMemoryStore();
    private final EventEmitter emitter = new EventEmitter(broker, codec, store);

    @AfterEach
    void tearDown() {
        broker.close();
    }

    @Test
    void emitStoresThenSendsThenMarksSent() throws Exception {
        OutProps out = OutProps.of("c1", "api");

        emitter.emit(new A("x"), out);

        List<InMemoryBroker.Sent> sent = broker.sent();
        assertEquals(1, sent.size());
        assertEquals("a", sent.get(0).routingKey());
        AMQPProps props = sent.get(0).props();
        assertEquals("c1", props.correlationId());
        assertEquals(out.eventId(), props.messageId());
        assertEquals("api", props.appId());
        assertEquals("a", props.type());
        assertEquals(Instant.parse(out.emittedAt()), props.timestamp());
        assertEquals(out.emittedAt(), props.headers().get(AMQPProps.EMITTED_AT));
        assertEquals(List.of(), props.headers().get(AMQPProps.CAUSE_EVENT_IDS));
        assertFalse(out.headers().containsKey(AMQPProps.EMITTED_AT));
        assertEquals(new A("x"), codec.decode(sent.get(0).event(), A.class));

        Storable stored = store.outgoing(out.eventId()).orElseThrow();
        assertEquals("a", stored.eventName());
        assertEquals("c1", stored.correlationId());
        assertNull(stored.processorName());
        assertEquals("api", stored.emittedBy());
        assertEquals(out.emittedAt(), stored.emittedAt());
        assertTrue(store.isSent(out.eventId()));
    }

    @Test
    void emitsUnderGivenName() {
        emitter.emit("custom", "payload", OutProps.of("c1", "api"));

        assertEquals("custom", broker.sent().get(0).routingKey());
        assertEquals("custom", broker.sent().get(0).props().type());
    }

    @Test
    void rejectsEventWithoutEventAnnotation() {
        OutProps out = OutProps.of("c1", "api");

        assertThrows(EmitException.class, () -> emitter.emit("payload", out));

        assertTrue(broker.sent().isEmpty());
        assertTrue(store.outgoing(out.eventId()).isEmpty());
    }

    @Test
    void storeFailureSendsNothing() {
        store.fail(Op.SAVE_SENDING);

        EmitException ex = assertThrows(EmitException.class, () -> emitter.emit(new A("x"), OutProps.of("c1", "api")));

        assertInstanceOf(StoreException.class, ex.getCause());
        assertTrue(broker.sent().isEmpty());
    }

    @Test
    void brokerFailureLeavesEventStoredUnsent() {
        broker.failSendsTo("a");
        OutProps out = OutProps.of("c1", "api");

        EmitException ex = assertThrows(EmitException.class, () -> emitter.emit(new A("x"), out));

        assertInstanceOf(AMQPException.class, ex.getCause());
        assertEquals(List.of(out.eventId()), store.unsentIds());
    }

    @Test
    void codecFailureStoresAndSendsNothing() {
        EventCodec failing = new EventCodec() {
            @Override
            public byte[] encode(Object event) throws CodecException {
                throw new CodecException("encode failed");
            }

            @Override
            public Object decode(byte[] raw, Class<?> eventClass) throws CodecException {
                throw new CodecException("decode failed");
            }
        };
        OutProps out = OutProps.of("c1", "api");

        EmitException ex = assertThrows(EmitException.class,
                                        () -> new EventEmitter(broker, failing, store).emit(new A("x"), out));

        assertInstanceOf(CodecException.class, ex.getCause());
        assertTrue(broker.sent().isEmpty());
        assertTrue(store.outgoing(out.eventId()).isEmpty());
    }

    @Test
    void markSentFailureDoesNotFailEmit() {
        store.fail(Op.MARK_SENT);
        OutProps out = OutProps.of("c1", "api");

        emitter.emit(new A("x"), out);

        assertEquals(1, broker.sent().size());
        assertEquals(List.of(out.eventId()), store.unsentIds());
    }

    @Test
    void retryWithSameOutPropsKeepsEventId() {
        broker.failSendsTo("a");
        OutProps out = OutProps.of("c1", "api");
        assertThrows(EmitException.class, () -> emitter.emit(new A("x"), out));
        broker.restoreSendsTo("a");

        emitter.emit(new A("x"), out);

        assertEquals(out.eventId(), broker.sent().get(0).props().messageId());
        assertTrue(store.isSent(out.eventId()));
        assertTrue(store.unsentIds().isEmpty());
    }

    @Test
    void resendSendsStoredEventWithOriginalIdAndTime() throws Exception {
        Storable stored = new Storable("e1", "a", "c1", null, "api", TestData.EMITTED_AT,
                                       Map.of(AMQPProps.CAUSE_EVENT_IDS, List.of("e0")), codec.encode(new A("x")));

        emitter.resend(stored);

        InMemoryBroker.Sent sent = broker.sent().get(0);
        assertEquals("a", sent.routingKey());
        assertEquals("e1", sent.props().messageId());
        assertEquals("api", sent.props().appId());
        assertEquals(Instant.parse(TestData.EMITTED_AT), sent.props().timestamp());
        assertEquals(TestData.EMITTED_AT, sent.props().headers().get(AMQPProps.EMITTED_AT));
        assertEquals(List.of("e0"), sent.props().headers().get(AMQPProps.CAUSE_EVENT_IDS));
        assertEquals(Map.of(), sent.props().otherProps());
    }

    @Test
    void sendDeadLetterPassesPropsThroughWithoutStoring() throws Exception {
        AMQPProps props = TestData.received("c1", "a", 0);

        emitter.sendDeadLetter(new byte[]{1, 2}, props);

        assertEquals(DeadLetter.NAME, broker.sent().get(0).routingKey());
        assertSame(props, broker.sent().get(0).props());
        assertTrue(store.unsentIds().isEmpty());
    }
}

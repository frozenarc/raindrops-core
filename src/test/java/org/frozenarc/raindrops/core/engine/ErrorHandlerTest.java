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
import org.frozenarc.raindrops.core.processor.Delivery;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.processor.EventMeta;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.processor.InProps;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.InMemoryCodec;
import org.frozenarc.raindrops.core.testkit.Probe;
import org.frozenarc.raindrops.core.testkit.TestData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorHandlerTest {

    @EventProcessor(name = "errors")
    public static class Errors {
        private final Probe probe;

        public Errors(Probe probe) {
            this.probe = probe;
        }

        void on(ErrorEvent error, InProps in) {
            probe.record(error);
            probe.record(in);
        }
    }

    @EventProcessor(name = "broken-errors")
    public static class BrokenErrors {
        void on(ErrorEvent error) {
            throw new IllegalStateException("broken");
        }
    }

    private final InMemoryBroker broker = new InMemoryBroker();
    private final InMemoryCodec codec = new InMemoryCodec();
    private final ErrorHandler handler = new ErrorHandler(codec);
    private final Probe probe = new Probe();
    private final ErrorEvent error = ErrorEvent.of("c1", "buggy", ErrorEvent.FailedIn.ON, new IllegalStateException("boom"));

    @AfterEach
    void tearDown() {
        broker.close();
    }

    @Test
    void passesErrorEventAndInPropsThenAcks() throws Exception {
        AMQPProps props = TestData.received("c1", ErrorEvent.NAME, 3);

        handler.handle(descriptor(Errors.class), codec.encode(error), props, new Delivery(broker, props));

        assertEquals(List.of(error), probe.calls(ErrorEvent.class));
        InProps in = probe.calls(InProps.class).get(0);
        assertEquals("c1", in.correlationId());
        assertEquals("errors", in.processorName());
        EventMeta meta = in.eventMetaMap().get(ErrorEvent.NAME);
        assertEquals(props.messageId(), meta.eventId());
        assertEquals(TestData.SENDER, meta.emittedBy());
        assertEquals(TestData.EMITTED_AT, meta.emittedAt());
        assertEquals(Set.of(3L), broker.acked());
    }

    @Test
    void acksWhenErrorProcessorThrows() throws Exception {
        AMQPProps props = TestData.received("c1", ErrorEvent.NAME, 4);

        handler.handle(descriptor(BrokenErrors.class), codec.encode(error), props, new Delivery(broker, props));

        assertEquals(Set.of(4L), broker.acked());
    }

    @Test
    void acksUndecodableEventWithoutCallingProcessor() {
        AMQPProps props = TestData.received("c1", ErrorEvent.NAME, 5);

        handler.handle(descriptor(Errors.class), new byte[]{1}, props, new Delivery(broker, props));

        assertTrue(probe.calls().isEmpty());
        assertEquals(Set.of(5L), broker.acked());
    }

    @Test
    void acksForeignMessageWithoutCallingProcessor() throws Exception {
        AMQPProps props = new AMQPProps("c1", "m1", null, Instant.now(), ErrorEvent.NAME, "errors", Map.of(), Map.of(), 6, false);

        handler.handle(descriptor(Errors.class), codec.encode(error), props, new Delivery(broker, props));

        assertTrue(probe.calls().isEmpty());
        assertEquals(Set.of(6L), broker.acked());
    }

    @Test
    void acksOtherEventWithoutCallingProcessor() throws Exception {
        AMQPProps props = TestData.received("c1", "a", 7);

        handler.handle(descriptor(Errors.class), codec.encode(error), props, new Delivery(broker, props));

        assertTrue(probe.calls().isEmpty());
        assertEquals(Set.of(7L), broker.acked());
    }

    private ProcessorDescriptor descriptor(Class<?> processorClass) {
        List<ProcessorDescriptor> found = new ArrayList<>();
        new ProcessorRegistry(Set.of(processorClass), List.of(probe)).forEach(found::add);
        return found.get(0);
    }
}

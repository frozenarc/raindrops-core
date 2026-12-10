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
import org.frozenarc.raindrops.core.codec.CodecException;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ProcessorUtilTest {

    private static final Instant TIMESTAMP = Instant.parse("2026-12-09T10:00:00Z");

    @Test
    void deadLetterQueueIsNamedDeadLetter() {
        assertEquals("dead_letter", ProcessorUtil.DEAD_LETTER_QUEUE);
    }

    @Test
    void eventHeadersDropBrokerAndEmittedAtHeadersAndDefaultCauses() {
        Map<String, Object> headers = Map.of("k", "v",
                                             AMQPProps.BROKER_HEADER_PREFIX + "gen", 3L,
                                             AMQPProps.EMITTED_AT, "2026-12-09T10:00:00.123Z");

        assertEquals(Map.of("k", "v", AMQPProps.CAUSE_EVENT_IDS, List.of()), ProcessorUtil.eventHeaders(props(headers)));
    }

    @Test
    void eventHeadersKeepCauses() {
        Map<String, Object> result = ProcessorUtil.eventHeaders(props(Map.of(AMQPProps.CAUSE_EVENT_IDS, List.of("e0"))));

        assertEquals(List.of("e0"), result.get(AMQPProps.CAUSE_EVENT_IDS));
    }

    @Test
    void eventHeadersAreImmutable() {
        Map<String, Object> result = ProcessorUtil.eventHeaders(props(Map.of()));

        assertThrows(UnsupportedOperationException.class, () -> result.put("k", "v"));
    }

    @Test
    void plainConvertsNestedValues() {
        Object value = Map.of(1, List.of(new StringBuilder("text"), 2L, true));

        assertEquals(Map.of("1", List.of("text", 2L, true)), ProcessorUtil.plain(value));
    }

    @Test
    void emittedAtPrefersExactHeader() {
        assertEquals("2026-12-09T10:00:00.123Z",
                     ProcessorUtil.emittedAt(props(Map.of(AMQPProps.EMITTED_AT, "2026-12-09T10:00:00.123Z"))));
    }

    @Test
    void emittedAtFallsBackToTimestamp() {
        assertEquals("2026-12-09T10:00:00Z", ProcessorUtil.emittedAt(props(Map.of())));
    }

    @Test
    void findsRootCause() {
        IllegalStateException root = new IllegalStateException("root");

        assertSame(root, ProcessorUtil.getRootCause(new RuntimeException(new RuntimeException(root))));
        assertSame(root, ProcessorUtil.getRootCause(root));
    }

    @Test
    void processorCauseIsWhatTheProcessorThrew() {
        IllegalStateException thrown = new IllegalStateException("boom", new RuntimeException("inner"));

        Throwable cause = ProcessorUtil.processorCause(
                new ExecutionException(new ProcessException(new InvocationTargetException(thrown))));

        assertSame(thrown, cause);
    }

    @Test
    void processorCauseFallsBackToRootCause() {
        CodecException codec = new CodecException("bad bytes");

        assertSame(codec, ProcessorUtil.processorCause(new ExecutionException(new ProcessException(codec))));
    }

    @Test
    void foreignReasonNamesFirstMissingProperty() {
        assertNull(ProcessorUtil.foreignReason(props(Map.of())));
        assertEquals("no messageId", ProcessorUtil.foreignReason(props("c1", null, "app", TIMESTAMP, "a")));
        assertEquals("no correlationId", ProcessorUtil.foreignReason(props(null, "m1", "app", TIMESTAMP, "a")));
        assertEquals("no type", ProcessorUtil.foreignReason(props("c1", "m1", "app", TIMESTAMP, null)));
        assertEquals("no appId", ProcessorUtil.foreignReason(props("c1", "m1", null, TIMESTAMP, "a")));
        assertEquals("no timestamp", ProcessorUtil.foreignReason(props("c1", "m1", "app", null, "a")));
    }

    private static AMQPProps props(Map<String, Object> headers) {
        return new AMQPProps("c1", "m1", "app", TIMESTAMP, "a", "q", Map.of(), headers, 1, false);
    }

    private static AMQPProps props(String correlationId, String messageId, String appId, Instant timestamp, String type) {
        return new AMQPProps(correlationId, messageId, appId, timestamp, type, "q", Map.of(), Map.of(), 1, false);
    }
}

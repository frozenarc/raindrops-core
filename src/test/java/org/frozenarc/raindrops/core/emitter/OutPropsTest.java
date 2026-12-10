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

import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.processor.EventMeta;
import org.frozenarc.raindrops.core.processor.InProps;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutPropsTest {

    @Test
    void newOutPropsCarryIdentity() {
        OutProps out = OutProps.of("c1", "api");

        assertEquals("c1", out.correlationId());
        assertEquals("api", out.emittedBy());
        assertDoesNotThrow(() -> UUID.fromString(out.eventId()));
        assertDoesNotThrow(() -> Instant.parse(out.emittedAt()));
        assertEquals(List.of(), out.getHeader(AMQPProps.CAUSE_EVENT_IDS));
        assertTrue(out.otherProps().isEmpty());
    }

    @Test
    void eachOutPropsHasNewEventId() {
        assertNotEquals(OutProps.of("c1", "api").eventId(), OutProps.of("c1", "api").eventId());
    }

    @Test
    void outPropsFromInPropsLinkCauses() {
        InProps in = new InProps("c1", "join", Map.of("a", meta("e1", "a"), "b", meta("e2", "b")));

        OutProps out = OutProps.of(in);

        assertEquals("c1", out.correlationId());
        assertEquals("join", out.emittedBy());
        assertEquals(Set.of("e1", "e2"), Set.copyOf((List<?>) out.getHeader(AMQPProps.CAUSE_EVENT_IDS)));
    }

    @Test
    void putAddsHeadersAndProps() {
        OutProps out = OutProps.of("c1", "api").putHeader("h", "v").putProps("p", 1);

        assertEquals("v", out.getHeader("h"));
        assertEquals(1, out.getProps("p"));
    }

    @Test
    void rejectsMissingCorrelationIdOrSender() {
        assertThrows(NullPointerException.class, () -> OutProps.of(null, "api"));
        assertThrows(NullPointerException.class, () -> OutProps.of("c1", null));
        assertThrows(NullPointerException.class, () -> OutProps.of(new InProps(null, "join", Map.of())));
    }

    private static EventMeta meta(String eventId, String eventName) {
        return new EventMeta(eventId, eventName, "c1", "sender", "2026-12-09T10:00:00Z", Map.of());
    }
}

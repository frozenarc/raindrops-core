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

package org.frozenarc.raindrops.core.testkit;

import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.processor.Event;
import org.frozenarc.raindrops.core.store.Storable;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Builders for received messages and stored events.
 */
public final class TestData {

    public static final String SENDER = "sender";
    public static final String EMITTED_AT = "2026-12-09T10:00:00.123Z";

    private TestData() {
    }

    /**
     * Properties of a RainDrops event as a consumer receives it.
     */
    public static AMQPProps received(String correlationId, String type, long deliveryTag) {
        return received(correlationId, type, deliveryTag, Map.of(AMQPProps.EMITTED_AT, EMITTED_AT));
    }

    public static AMQPProps received(String correlationId, String type, long deliveryTag, Map<String, Object> headers) {
        return new AMQPProps(correlationId,
                             UUID.randomUUID().toString(),
                             SENDER,
                             Instant.parse(EMITTED_AT).truncatedTo(ChronoUnit.SECONDS),
                             type,
                             "test-queue",
                             Map.of(),
                             headers,
                             deliveryTag,
                             false);
    }

    /**
     * A received event as the store keeps it for a processor's group.
     */
    public static Storable storable(String correlationId, String processorName, String eventName, byte[] event) {
        return new Storable(UUID.randomUUID().toString(),
                            eventName,
                            correlationId,
                            processorName,
                            SENDER,
                            EMITTED_AT,
                            Map.of(AMQPProps.CAUSE_EVENT_IDS, List.of()),
                            event);
    }

    public static String nameOf(Object event) {
        return event.getClass().getAnnotation(Event.class).name();
    }
}

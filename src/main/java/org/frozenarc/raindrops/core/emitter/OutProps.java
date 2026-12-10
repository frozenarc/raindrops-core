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

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Author: manan
 * Date: 28-10-2026 17:52
 */
public class OutProps {

    private final String correlationId;
    private final String emittedBy;
    private final Map<String, Object> headers;
    private final Map<String, Object> otherProps;

    private final String eventId;
    private final String emittedAt;

    private OutProps(String correlationId,
                     String emittedBy,
                     List<String> causeEventIds) {

        // receivers reject an event without them as foreign, so fail here instead
        this.correlationId = Objects.requireNonNull(correlationId, "correlationId");
        this.emittedBy = Objects.requireNonNull(emittedBy, "emittedBy");
        this.headers = new HashMap<>();
        this.headers.put(AMQPProps.CAUSE_EVENT_IDS, causeEventIds);
        this.otherProps = new HashMap<>();

        this.emittedAt = Instant.now().toString();
        this.eventId = UUID.randomUUID().toString();
    }

    public static OutProps of(String correlationId, String emittedBy) {
        return new OutProps(correlationId, emittedBy, List.of());
    }

    public static OutProps of(InProps inProps) {
        return new OutProps(inProps.correlationId(),
                            inProps.processorName(),
                            causeEventIds(inProps.eventMetaMap()));
    }

    private static List<String> causeEventIds(Map<String, EventMeta> eventMetaMap) {
        return eventMetaMap.values()
                            .stream()
                            .map(EventMeta::eventId)
                            .toList();
    }

    public OutProps putHeader(String key, Object value) {
        headers.put(key, value);
        return this;
    }

    public OutProps putProps(String key, Object value) {
        otherProps.put(key, value);
        return this;
    }

    public Object getHeader(String key) {
        return headers.get(key);
    }

    public Object getProps(String key) {
        return otherProps.get(key);
    }

    public String correlationId() {
        return correlationId;
    }

    public String emittedBy() {
        return emittedBy;
    }

    public String eventId() {
        return eventId;
    }

    public String emittedAt() {
        return emittedAt;
    }

    public Map<String, Object> headers() {
        return headers;
    }

    /**
     * Extra AMQP properties for a custom AMQPBroker; RainDrops passes them through and does not store them,
     * so an event sent again by resendUnsent goes without them.
     */
    public Map<String, Object> otherProps() {
        return otherProps;
    }
}

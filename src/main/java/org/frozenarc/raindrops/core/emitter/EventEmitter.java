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


import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.codec.CodecException;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.processor.Event;
import org.frozenarc.raindrops.core.store.EventStore;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.store.StoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;


/**
 * Sends events from outside processors (REST controllers, schedulers, ...): each event is stored first,
 * sent only if the store succeeded, then marked sent. Thread-safe.
 * Author: manan
 * Date: 27-10-2026 13:51
 */
public class EventEmitter {

    private static final Logger log = LoggerFactory.getLogger(EventEmitter.class);

    private final AMQPBroker broker;
    private final EventCodec codec;
    private final EventStore store;

    public EventEmitter(AMQPBroker broker, EventCodec codec, EventStore store) {
        this.broker = broker;
        this.codec = codec;
        this.store = store;
    }

    /**
     * The event class must carry @Event; its name is the event name.
     */
    public <T> void emit(T event, OutProps outProps) {
        Event annotation = event.getClass().getAnnotation(Event.class);
        if (annotation == null) {
            throw new EmitException(event.getClass().getName() + " has no @Event; use emit(eventName, event, outProps)");
        }
        emit(annotation.name(), event, outProps);
    }

    /**
     * Throws EmitException if the event cannot be encoded, stored or sent. To try again, call it with the same
     * OutProps, so the event keeps its id.
     */
    public <T> void emit(String eventName, T event, OutProps outProps) {
        Storable storable;
        try {
            storable = new Storable(outProps.eventId(), eventName, outProps.correlationId(),
                                    null, outProps.emittedBy(), outProps.emittedAt(),
                                    outProps.headers(), codec.encode(event));
            store.saveSending(storable);
            emitRaw(eventName, storable.event(), outProps);
        } catch (AMQPException | CodecException | StoreException ex) {
            log.error("correlationId={} eventName={} eventId={} event=emit_failed",
                      outProps.correlationId(), eventName, outProps.eventId(), ex);
            throw new EmitException(ex);
        }
        try {
            store.markSent(storable);
        } catch (StoreException ex) {
            log.warn("correlationId={} eventName={} eventId={} event=mark_sent_failed",
                     outProps.correlationId(), eventName, outProps.eventId(), ex);
        }
    }

    /**
     * Sends already encoded bytes without storing them; used by the engine, which stores before it sends.
     */
    public void emitRaw(String eventName, byte[] raw, OutProps props) throws AMQPException {
        broker.send(eventName, raw,
                    new AMQPProps(props.correlationId(), props.eventId(), props.emittedBy(),
                                  Instant.parse(props.emittedAt()), eventName, null,
                                  props.otherProps(), withEmittedAt(props.headers(), props.emittedAt()), -1, false));
        log.debug("correlationId={} eventName={} eventId={} event=emitted", props.correlationId(), eventName, props.eventId());
    }

    /**
     * Sends a stored event again with its original id, time and headers.
     */
    public void resend(Storable event) throws AMQPException {
        broker.send(event.eventName(), event.event(),
                    new AMQPProps(event.correlationId(), event.eventId(), event.emittedBy(),
                                  Instant.parse(event.emittedAt()), event.eventName(), null,
                                  Map.of(), withEmittedAt(event.headers(), event.emittedAt()), -1, false));
        log.debug("correlationId={} eventName={} eventId={} event=resent", event.correlationId(), event.eventName(), event.eventId());
    }

    public void sendDeadLetter(byte[] raw, AMQPProps props) throws AMQPException {
        broker.send(DeadLetter.NAME, raw, props);
        log.debug("correlationId={} eventId={} event=dead_letter_sent", props.correlationId(), props.messageId());
    }

    /**
     * The AMQP timestamp keeps whole seconds only; this header keeps the exact ISO time.
     * A copy, so the caller's headers are not changed.
     */
    private static Map<String, Object> withEmittedAt(Map<String, Object> headers, String emittedAt) {
        Map<String, Object> copy = new HashMap<>(headers);
        copy.put(AMQPProps.EMITTED_AT, emittedAt);
        return copy;
    }
}

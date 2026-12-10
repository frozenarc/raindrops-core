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


import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.processor.Delivery;
import org.frozenarc.raindrops.core.store.EventStore;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.store.StoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Stores each received event and acks it; a foreign message or one that cannot be stored goes to the dead letter queue.
 * An event the processor's `on` does not take is acked and dropped.
 * Author: manan
 * Date: 07-12-2026 14:23
 */
public class EventPersistor {

    private static final Logger log = LoggerFactory.getLogger(EventPersistor.class);
    private static final Duration NACK_DELAY = Duration.ofSeconds(10);

    private final EventStore store;
    private final EventEmitter emitter;

    public EventPersistor(EventStore store, EventEmitter emitter) {
        this.store = store;
        this.emitter = emitter;
    }

    /**
     * Returns all events of the group once its last expected event is stored; otherwise null or an empty list.
     */
    public List<Storable> persistReceived(ProcessorDescriptor descriptor, byte[] event, AMQPProps props, Delivery delivery) {
        String ctx = ProcessorUtil.ctx(props, descriptor);
        String foreign = ProcessorUtil.foreignReason(props);
        if (foreign != null) {
            log.warn("{} reason=\"{}\" event=foreign_event_rejected", ctx, foreign);
            sendDeadLetter(descriptor, event, props, delivery, new IllegalArgumentException("Not a RainDrops event: " + foreign));
            return null;
        }
        if (!descriptor.takes(props.type())) {
            // e.g. a binding left from an event removed from `on`: dropped, so it never counts towards a group
            log.warn("{} event=unexpected_event_rejected", ctx);
            try {
                delivery.ack();
            } catch (AMQPException ex) {
                log.warn("{} event=ack_failed", ctx, ProcessorUtil.getRootCause(ex));
            }
            return null;
        }
        Storable storable = new Storable(props.messageId(), props.type(), props.correlationId(),
                                         descriptor.eventProcessor().name(),
                                         props.appId(), ProcessorUtil.emittedAt(props),
                                         ProcessorUtil.eventHeaders(props), event);
        List<Storable> storedEvents;
        try {
            storedEvents = store.saveReceived(storable, descriptor.eventParams().size());
        } catch (StoreException ex) {
            log.error("{} event=receive_store_failed", ctx, ProcessorUtil.getRootCause(ex));
            sendDeadLetter(descriptor, event, props, delivery, ex);
            return null;
        }
        log.debug("{} complete={} event=received", ctx, !storedEvents.isEmpty());
        try {
            delivery.ack();
        } catch (AMQPException ex) {
            log.warn("{} event=ack_failed", ctx, ProcessorUtil.getRootCause(ex));
        }
        return storedEvents;
    }

    private void sendDeadLetter(ProcessorDescriptor descriptor, byte[] event, AMQPProps props, Delivery delivery, Exception ex) {
        String ctx = ProcessorUtil.ctx(props, descriptor);
        try {
            Map<String, Object> headers = new HashMap<>(props.headers());
            headers.keySet().removeIf(key -> key.startsWith(AMQPProps.BROKER_HEADER_PREFIX));
            headers.put(DeadLetter.PROCESSOR_NAME, descriptor.eventProcessor().name());
            headers.put(DeadLetter.ERROR, String.valueOf(ProcessorUtil.getRootCause(ex).getMessage()));
            emitter.sendDeadLetter(event, new AMQPProps(props.correlationId(), props.messageId(), props.appId(), props.timestamp(),
                                                        props.type(), null, props.otherProps(), Collections.unmodifiableMap(headers), -1, false));
            log.warn("{} event=dead_lettered", ctx);
        } catch (AMQPException ae1) {
            log.error("{} event=dead_letter_send_failed", ctx, ProcessorUtil.getRootCause(ae1));
            pauseBeforeNack();
            try {
                delivery.nack();
                log.warn("{} event=nacked", ctx);
            } catch (AMQPException ae2) {
                // the channel is most likely gone already; the broker redelivers the message anyway
                log.error("{} event=nack_failed", ctx, ProcessorUtil.getRootCause(ae2));
            }
            return;
        }
        try {
            delivery.ack();
        } catch (AMQPException ae) {
            log.warn("{} event=ack_failed", ctx, ProcessorUtil.getRootCause(ae));
        }
    }

    /**
     * The nacked message is redelivered at once; the pause keeps a failing store and dead letter queue from
     * turning that into a tight loop. It holds the consumer thread, so the queue waits too.
     */
    private static void pauseBeforeNack() {
        try {
            Thread.sleep(NACK_DELAY);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}

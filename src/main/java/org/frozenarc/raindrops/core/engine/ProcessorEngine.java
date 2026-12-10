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


import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.store.EventStore;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.store.StoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Author: manan
 * Date: 23-11-2026 19:08
 */
public class ProcessorEngine {

    private static final Logger log = LoggerFactory.getLogger(ProcessorEngine.class);

    private final ProcessorRegistry registry;
    private final EventStore store;
    private final EventEmitter emitter;
    private final EventPersistor persistor;
    private final EventHandler eventHandler;
    private final ErrorHandler errorHandler;

    public ProcessorEngine(AMQPBroker broker,
                           ProcessorRegistry registry,
                           EventCodec eventCodec,
                           EventStore store,
                           EventEmitter emitter) {
        this.registry = registry;
        this.store = store;
        this.emitter = emitter;
        this.persistor = new EventPersistor(store, emitter);
        this.eventHandler = new EventHandler(eventCodec, emitter, store);
        this.errorHandler = new ErrorHandler(eventCodec);

        broker.bindQueue(ProcessorUtil.DEAD_LETTER_QUEUE, DeadLetter.NAME);
        registry.forEach(descriptor -> descriptor.eventParams()
                                                 .stream()
                                                 .map(ep -> ep.event().name())
                                                 .forEach(routingKey -> broker.bindQueue(descriptor.eventProcessor().name(), routingKey)));
    }

    public void startProcessors(EventListener listener) {
        registry.forEach(descriptor -> {
            if (isErrorProcessor(descriptor)) {
                listener.listenFor(descriptor.eventProcessor().name(),
                                   (event, props, delivery) -> errorHandler.handle(descriptor, event, props, delivery));
            } else {
                listener.listenFor(descriptor.eventProcessor().name(),
                                   (event, props, delivery) -> {
                                       List<Storable> events = persistor.persistReceived(descriptor, event, props, delivery);
                                       if (events != null && !events.isEmpty()) {
                                           eventHandler.onEventsWorker(descriptor, events, props.correlationId());
                                       }
                                   });
            }
        });
    }

    public boolean rerun(String correlationId, String processorName) {
        ProcessorDescriptor descriptor = registry.find(processorName)
                                                 .filter(d -> !isErrorProcessor(d))
                                                 .orElseThrow(() -> new IllegalArgumentException("No event processor " + processorName));
        String ctx = ProcessorUtil.ctx(correlationId, processorName);
        List<Storable> events;
        try {
            events = store.findUnfinished(correlationId, processorName);
        } catch (StoreException ex) {
            log.error("{} event=find_unfinished_failed", ctx, ProcessorUtil.getRootCause(ex));
            return false;
        }
        if (events.isEmpty()) {
            log.info("{} event=rerun_nothing_to_run", ctx);
            return false;
        }
        log.info("{} events={} event=rerun_started", ctx, events.size());
        boolean completed = eventHandler.rerun(descriptor, events, correlationId);
        log.info("{} completed={} event=rerun_finished", ctx, completed);
        return completed;
    }

    /**
     * Sends again, with their original ids, stored events not marked sent and stored more than olderThan ago.
     * Returns how many were sent.
     */
    public int resendUnsent(Duration olderThan, int limit) {
        List<Storable> unsent;
        try {
            unsent = store.findUnsent(Instant.now().minus(olderThan), limit);
        } catch (StoreException ex) {
            log.error("event=find_unsent_failed", ProcessorUtil.getRootCause(ex));
            return 0;
        }
        int sent = 0;
        for (Storable event : unsent) {
            String ctx = "correlationId=%s eventName=%s eventId=%s".formatted(event.correlationId(), event.eventName(), event.eventId());
            try {
                emitter.resend(event);
            } catch (AMQPException ex) {
                log.error("{} event=resend_failed", ctx, ProcessorUtil.getRootCause(ex));
                continue;
            }
            sent++;
            try {
                store.markSent(event);
            } catch (StoreException ex) {
                log.warn("{} event=mark_sent_failed", ctx, ProcessorUtil.getRootCause(ex));
            }
        }
        log.info("found={} sent={} event=resend_unsent_finished", unsent.size(), sent);
        return sent;
    }

    private static boolean isErrorProcessor(ProcessorDescriptor descriptor) {
        return descriptor.eventParams().stream().anyMatch(ep -> ep.event().name().equals(ErrorEvent.NAME));
    }

    public void shutdown() {
        eventHandler.shutdown();
    }
}

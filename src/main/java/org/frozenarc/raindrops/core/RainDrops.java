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

package org.frozenarc.raindrops.core;


import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.engine.EventListener;
import org.frozenarc.raindrops.core.engine.ProcessorEngine;
import org.frozenarc.raindrops.core.engine.ProcessorRegistry;
import org.frozenarc.raindrops.core.processor.EventReceiver;
import org.frozenarc.raindrops.core.store.EventStore;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * Author: manan
 * Date: 28-10-2026 13:29
 */
public class RainDrops {

    private final ProcessorEngine engine;
    private final EventListener listener;
    private final EventEmitter emitter;

    public RainDrops(Set<Class<?>> processorClasses,
                     List<Object> injectees,
                     AMQPBroker broker,
                     EventCodec eventCodec,
                     EventStore store) {

        this.emitter = new EventEmitter(broker, eventCodec, store);
        this.listener = new EventListener(broker);
        ProcessorRegistry registry = new ProcessorRegistry(processorClasses, injectees == null ? List.of() : injectees);
        this.engine = new ProcessorEngine(broker, registry, eventCodec, store, emitter);
        engine.startProcessors(listener);
    }

    /**
     * For events sent from outside processors, such as REST controllers; thread-safe.
     * Each event is stored, then sent. Processors do not use it: they return their events.
     */
    public EventEmitter getEmitter() {
        return emitter;
    }

    /**
     * Runs the processor again, on the calling thread, with the stored events of a group whose `on` threw.
     * Returns true if the run completed; false if there is no such group, `on` threw again
     * (a new unhandled_error is emitted), or it timed out.
     * Do not call it from inside the same processor: it waits for one of the processor's worker slots.
     */
    public boolean rerun(String correlationId, String processorName) {
        return engine.rerun(correlationId, processorName);
    }

    /**
     * Sends again the stored events that were never marked sent (the broker failed, or the process stopped after
     * storing them), with their original ids. Only events stored more than olderThan ago are taken, so sends still in
     * progress are left alone; at most limit events per call. Returns how many were sent.
     * RainDrops never calls it by itself: the application decides when, e.g. at startup or on a schedule.
     * An event may arrive twice; receivers keep the first copy of each event name per group.
     */
    public int resendUnsent(Duration olderThan, int limit) {
        return engine.resendUnsent(olderThan, limit);
    }

    /**
     * Consumes the dead_letter queue; the receiver must ack or nack each delivery.
     */
    public void listenDeadLetter(EventReceiver receiver) {
        listener.listenDeadLetter(receiver);
    }

    /**
     * Takes one message from the dead_letter queue, if any; the receiver must ack or nack it.
     */
    public void getDeadLetter(EventReceiver receiver) {
        listener.getDeadLetter(receiver);
    }

    /**
     * Stops consuming, waits up to 30 s for the deliveries being handled, then stops the processors as
     * ProcessorEngine.shutdown does. Call it before closing the broker and the store.
     */
    public void shutdown() {
        listener.stop(Duration.ofSeconds(30));
        engine.shutdown();
    }
}

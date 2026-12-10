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
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.processor.Delivery;
import org.frozenarc.raindrops.core.processor.EventReceiver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Consumes the queues and counts the deliveries being handled, so stop can wait for them.
 * Author: mpanchal
 * Date: 24-11-2026 12:25
 */
public class EventListener {

    private static final Logger log = LoggerFactory.getLogger(EventListener.class);

    private final AMQPBroker broker;
    private final Set<String> queues = ConcurrentHashMap.newKeySet();
    private final Phaser inFlight = new Phaser(1);     // the one registered party is stop's
    private volatile boolean stopping;

    public EventListener(AMQPBroker broker) {
        this.broker = broker;
    }

    /**
     * The processor's queue has the processor's name.
     */
    public void listenFor(String processorName, EventReceiver receiver) {
        listen(processorName, receiver);
    }

    public void listenDeadLetter(EventReceiver receiver) {
        listen(ProcessorUtil.DEAD_LETTER_QUEUE, receiver);
    }

    public void getDeadLetter(EventReceiver receiver) {
        DeadLetter deadLetter = broker.get(ProcessorUtil.DEAD_LETTER_QUEUE);
        if (deadLetter.event() != null) {
            receiver.accept(deadLetter.event(), deadLetter.props(), new Delivery(broker, deadLetter.props()));
        }
    }

    /**
     * Cancels every consumer, then waits up to timeout for the deliveries being handled to finish.
     * A delivery that starts after stop began is nacked, so the broker keeps it for the next start.
     */
    public void stop(Duration timeout) {
        stopping = true;
        queues.forEach(queue -> {
            try {
                broker.cancel(queue);
            } catch (AMQPException ex) {
                log.warn("queue={} event=cancel_failed", queue, ProcessorUtil.getRootCause(ex));
            }
        });
        try {
            inFlight.awaitAdvanceInterruptibly(inFlight.arrive(), timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            log.warn("timeout={} event=stop_deliveries_still_running", timeout);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private void listen(String queue, EventReceiver receiver) {
        queues.add(queue);
        broker.receive(queue, (event, props) -> {
            inFlight.register();
            try {
                Delivery delivery = new Delivery(broker, props);
                if (stopping) {
                    nack(delivery, props);
                    return;
                }
                receiver.accept(event, props, delivery);
            } finally {
                inFlight.arriveAndDeregister();
            }
        });
    }

    private static void nack(Delivery delivery, AMQPProps props) {
        try {
            delivery.nack();
        } catch (AMQPException ex) {
            log.warn("queue={} eventId={} event=stop_nack_failed", props.queue(), props.messageId(), ProcessorUtil.getRootCause(ex));
        }
    }
}

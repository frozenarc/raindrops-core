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
import org.frozenarc.raindrops.core.processor.EventReceiver;
import org.frozenarc.raindrops.core.testkit.Await;
import org.frozenarc.raindrops.core.testkit.InMemoryBroker;
import org.frozenarc.raindrops.core.testkit.Probe;
import org.frozenarc.raindrops.core.testkit.TestData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventListenerTest {

    private final InMemoryBroker broker = new InMemoryBroker();
    private final EventListener listener = new EventListener(broker);
    private final Probe probe = new Probe();

    private final EventReceiver blocking = (event, props, delivery) -> {
        probe.enter();
        try {
            probe.awaitGateUninterruptibly();
            delivery.ack();
        } catch (AMQPException e) {
            throw new IllegalStateException(e);
        } finally {
            probe.exit();
        }
    };

    @AfterEach
    void tearDown() {
        probe.open();
        broker.close();
    }

    @Test
    void stopCancelsConsumersAndWaitsForDeliveriesBeingHandled() throws Exception {
        broker.bindQueue("p", "a");
        listener.listenFor("p", blocking);
        listener.listenDeadLetter((event, props, delivery) -> {
        });
        broker.send("a", new byte[]{1}, TestData.received("c1", "a", 0));
        Await.until(() -> probe.running() == 1);

        CompletableFuture<Void> stopped = CompletableFuture.runAsync(() -> listener.stop(Duration.ofSeconds(5)));
        Await.pause(200);

        assertFalse(stopped.isDone());
        assertEquals(Set.of("p", ProcessorUtil.DEAD_LETTER_QUEUE), broker.cancelled());

        probe.open();
        stopped.get();

        assertEquals(1, broker.acked().size());
    }

    @Test
    void stopGivesUpAfterTimeout() throws Exception {
        broker.bindQueue("p", "a");
        listener.listenFor("p", blocking);
        broker.send("a", new byte[]{1}, TestData.received("c1", "a", 0));
        Await.until(() -> probe.running() == 1);
        long started = System.nanoTime();

        listener.stop(Duration.ofMillis(200));

        assertTrue(Duration.ofNanos(System.nanoTime() - started).toMillis() < 2_000);
        assertEquals(1, probe.running());
    }

    @Test
    void getDeadLetterGivesWaitingMessageToReceiver() throws Exception {
        broker.bindQueue(ProcessorUtil.DEAD_LETTER_QUEUE, "dead_letter");
        broker.send("dead_letter", new byte[]{1}, TestData.received("c1", "a", 0));
        AtomicBoolean received = new AtomicBoolean();

        listener.getDeadLetter((event, props, delivery) -> received.set(true));

        assertTrue(received.get());
    }

    @Test
    void getDeadLetterOnEmptyQueueDoesNothing() {
        AtomicBoolean received = new AtomicBoolean();

        listener.getDeadLetter((event, props, delivery) -> received.set(true));

        assertFalse(received.get());
    }
}

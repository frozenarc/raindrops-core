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

import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Direct exchange in memory: send routes to every queue bound to the routing key.
 * A consumed queue delivers in order on its own thread; a queue without a consumer keeps its messages for get.
 * Acks and nacks are only recorded; a nacked message is not redelivered.
 */
public final class InMemoryBroker implements AMQPBroker, AutoCloseable {

    public record Sent(String routingKey, byte[] event, AMQPProps props) {
    }

    private record Consumer(ExecutorService executor, BiConsumer<byte[], AMQPProps> receiver) {
    }

    private final Map<String, Set<String>> bindings = new HashMap<>();
    private final Map<String, Deque<DeadLetter>> waiting = new HashMap<>();
    private final Map<String, Consumer> consumers = new HashMap<>();
    private final List<Consumer> cancelledConsumers = new CopyOnWriteArrayList<>();
    private final Set<String> cancelled = ConcurrentHashMap.newKeySet();
    private final List<Sent> sent = new CopyOnWriteArrayList<>();
    private final Set<Long> acked = ConcurrentHashMap.newKeySet();
    private final Set<Long> nacked = ConcurrentHashMap.newKeySet();
    private final Set<String> failingRoutingKeys = ConcurrentHashMap.newKeySet();
    private final AtomicLong deliveryTags = new AtomicLong();

    @Override
    public void send(String routingKey, byte[] event, AMQPProps props) throws AMQPException {
        if (failingRoutingKeys.contains(routingKey)) {
            throw new AMQPException("Send to " + routingKey + " failed");
        }
        sent.add(new Sent(routingKey, event, props));
        synchronized (this) {
            bindings.getOrDefault(routingKey, Set.of())
                    .forEach(queue -> route(queue, event, props));
        }
    }

    private void route(String queue, byte[] event, AMQPProps props) {
        AMQPProps delivered = new AMQPProps(props.correlationId(),
                                            props.messageId(),
                                            props.appId(),
                                            props.timestamp(),
                                            props.type(),
                                            queue,
                                            props.otherProps(),
                                            Collections.unmodifiableMap(new HashMap<>(props.headers())),
                                            deliveryTags.incrementAndGet(),
                                            false);
        Consumer consumer = consumers.get(queue);
        if (consumer == null) {
            waiting.computeIfAbsent(queue, q -> new ArrayDeque<>()).add(new DeadLetter(event, delivered));
        } else {
            consumer.executor().execute(() -> consumer.receiver().accept(event, delivered));
        }
    }

    @Override
    public synchronized void receive(String queue, BiConsumer<byte[], AMQPProps> receiver) {
        Consumer consumer = new Consumer(Executors.newSingleThreadExecutor(Thread.ofPlatform()
                                                                                 .daemon()
                                                                                 .name("test-consumer-" + queue)
                                                                                 .factory()),
                                         receiver);
        consumers.put(queue, consumer);
        Optional.ofNullable(waiting.remove(queue))
                .ifPresent(pending -> pending.forEach(m -> consumer.executor().execute(() -> receiver.accept(m.event(), m.props()))));
    }

    /**
     * New messages for the queue wait for get; deliveries already handed to the consumer still run.
     */
    @Override
    public synchronized void cancel(String queue) {
        Consumer consumer = consumers.remove(queue);
        if (consumer != null) {
            consumer.executor().shutdown();
            cancelledConsumers.add(consumer);
            cancelled.add(queue);
        }
    }

    @Override
    public synchronized boolean bindQueue(String queue, String routingKey) {
        bindings.computeIfAbsent(routingKey, k -> new LinkedHashSet<>()).add(queue);
        return true;
    }

    @Override
    public void ack(long deliveryTag, AMQPProps props) {
        acked.add(deliveryTag);
    }

    @Override
    public void nack(long deliveryTag, AMQPProps props) {
        nacked.add(deliveryTag);
    }

    @Override
    public synchronized DeadLetter get(String queue) {
        DeadLetter next = Optional.ofNullable(waiting.get(queue)).map(Deque::poll).orElse(null);
        return next != null ? next : new DeadLetter(null, null);
    }

    public void failSendsTo(String routingKey) {
        failingRoutingKeys.add(routingKey);
    }

    public void restoreSendsTo(String routingKey) {
        failingRoutingKeys.remove(routingKey);
    }

    public List<Sent> sent() {
        return List.copyOf(sent);
    }

    public List<Sent> sent(String routingKey) {
        return sent.stream().filter(s -> s.routingKey().equals(routingKey)).toList();
    }

    public synchronized Set<String> queuesBoundTo(String routingKey) {
        return Set.copyOf(bindings.getOrDefault(routingKey, Set.of()));
    }

    public Set<String> cancelled() {
        return Set.copyOf(cancelled);
    }

    public Set<Long> acked() {
        return Set.copyOf(acked);
    }

    public Set<Long> nacked() {
        return Set.copyOf(nacked);
    }

    @Override
    public synchronized void close() {
        consumers.values().forEach(c -> c.executor().shutdownNow());
        cancelledConsumers.forEach(c -> c.executor().shutdownNow());
    }
}

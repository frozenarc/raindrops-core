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

package org.frozenarc.raindrops.core.amqp;


import java.util.function.BiConsumer;

/**
 * Author: manan
 * Date: 27-10-2026 13:26
 */
public interface AMQPBroker {

    void send(String routingKey, byte[] event, AMQPProps props) throws AMQPException;

    void receive(String queue, BiConsumer<byte[], AMQPProps> consumer);

    /**
     * Stops new deliveries from the queue for good; the consumer is not resubscribed. Deliveries already handed
     * to the consumer can still be acked or nacked. Does nothing if the queue is not being consumed.
     */
    void cancel(String queue) throws AMQPException;

    boolean bindQueue(String queue, String routingKey);

    void ack(long deliveryTag, AMQPProps props) throws AMQPException;

    void nack(long deliveryTag, AMQPProps props) throws AMQPException;

    DeadLetter get(String queue);
}

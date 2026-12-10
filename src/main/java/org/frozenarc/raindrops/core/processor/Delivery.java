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

package org.frozenarc.raindrops.core.processor;

import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;

/**
 * Author: mpanchal
 * Date: 24-11-2026 12:31
 */
public class Delivery {

    private final AMQPBroker broker;
    private final AMQPProps props;

    public Delivery(AMQPBroker broker, AMQPProps props) {
        this.broker = broker;
        this.props = props;
    }

    public void ack() throws AMQPException {
        broker.ack(props.deliveryTag(), props);
    }

    public void nack() throws AMQPException {
        broker.nack(props.deliveryTag(), props);
    }
}

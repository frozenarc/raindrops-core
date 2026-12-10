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


import java.time.Instant;
import java.util.Map;

/**
 * The AMQP message properties RainDrops uses. timestamp maps to the standard AMQP timestamp, which keeps only whole
 * seconds; the broker converts it to and from Date. The exact time travels in the EMITTED_AT header.
 * Author: manan
 * Date: 30-10-2026 21:55
 */
public record AMQPProps(String correlationId,
                        String messageId,
                        String appId,
                        Instant timestamp,
                        String type,
                        String queue,
                        Map<String, Object> otherProps,
                        Map<String, Object> headers,
                        long deliveryTag,
                        boolean isRedelivered) {

    public static final String CAUSE_EVENT_IDS = "x-rd-cause-event-ids";
    public static final String EMITTED_AT = "x-rd-emitted-at";
    public static final String BROKER_HEADER_PREFIX = "x-rd-broker-";

}

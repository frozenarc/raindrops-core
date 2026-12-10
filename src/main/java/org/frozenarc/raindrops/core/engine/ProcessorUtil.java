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

import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Author: mpanchal
 * Date: 24-11-2026 12:17
 */
public class ProcessorUtil {

    public static final String DEAD_LETTER_QUEUE = DeadLetter.NAME;

    /**
     * Log context of a received message.
     */
    public static String ctx(AMQPProps props, ProcessorDescriptor descriptor) {
        return "correlationId=%s processor=%s eventName=%s eventId=%s".formatted(props.correlationId(), descriptor.eventProcessor().name(),
                                                                                props.type(), props.messageId());
    }

    /**
     * Log context of a processor run.
     */
    public static String ctx(String correlationId, String processorName) {
        return "correlationId=%s processor=%s".formatted(correlationId, processorName);
    }

    /**
     * When the event was emitted, as an ISO instant: the exact time from the EMITTED_AT header, or the AMQP
     * timestamp (whole seconds) when the header is missing.
     */
    public static String emittedAt(AMQPProps props) {
        Object exact = props.headers().get(AMQPProps.EMITTED_AT);
        return exact != null ? String.valueOf(exact) : props.timestamp().toString();
    }

    /**
     * The headers of a received message, as plain values, without the broker's own headers and without EMITTED_AT
     * (it is kept as emittedAt).
     */
    public static Map<String, Object> eventHeaders(AMQPProps props) {
        Map<String, Object> headers = props.headers()
                                           .entrySet()
                                           .stream()
                                           .filter(e -> !e.getKey().startsWith(AMQPProps.BROKER_HEADER_PREFIX))
                                           .filter(e -> !e.getKey().equals(AMQPProps.EMITTED_AT))
                                           .collect(Collectors.toMap(Map.Entry::getKey, e -> plain(e.getValue())));
        headers.putIfAbsent(AMQPProps.CAUSE_EVENT_IDS, List.of());
        return Map.copyOf(headers);
    }

    public static Object plain(Object value) {
        if (value instanceof Map<?, ?> map) {
            return map.entrySet()
                      .stream()
                      .collect(Collectors.toUnmodifiableMap(e -> String.valueOf(e.getKey()), e -> plain(e.getValue())));
        }
        if (value instanceof List<?> list) {
            return list.stream().map(ProcessorUtil::plain).toList();
        }
        return value instanceof Number || value instanceof Boolean ? value : String.valueOf(value);
    }

    public static Throwable getRootCause(Throwable ex) {
        if (ex.getCause() == null) {
            return ex;
        } else {
            return getRootCause(ex.getCause());
        }
    }

    /**
     * The exception the processor threw: the cause of the first InvocationTargetException in the chain,
     * or the root cause if there is none.
     */
    public static Throwable processorCause(Throwable ex) {
        if (ex instanceof InvocationTargetException && ex.getCause() != null) {
            return ex.getCause();
        }
        return ex.getCause() == null ? ex : processorCause(ex.getCause());
    }

    public static Object instantiate(Constructor<?> constructor, List<Object> args) throws InvocationTargetException, InstantiationException, IllegalAccessException {
        return constructor.newInstance(args.toArray());
    }

    /**
     * Why the message is not a RainDrops event, or null if it is one.
     */
    public static String foreignReason(AMQPProps props) {
        if (props.messageId() == null) return "no messageId";
        if (props.correlationId() == null) return "no correlationId";
        if (props.type() == null) return "no type";
        if (props.appId() == null) return "no appId";
        if (props.timestamp() == null) return "no timestamp";
        return null;
    }
}

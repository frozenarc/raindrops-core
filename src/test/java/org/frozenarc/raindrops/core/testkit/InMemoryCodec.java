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

import org.frozenarc.raindrops.core.codec.CodecException;
import org.frozenarc.raindrops.core.codec.EventCodec;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Encodes an event as the id of the kept object, so any type round-trips without a serializer.
 * Decoding bytes it did not produce, or into the wrong type, fails with CodecException.
 */
public final class InMemoryCodec implements EventCodec {

    private final Map<Long, Object> events = new ConcurrentHashMap<>();
    private final AtomicLong ids = new AtomicLong();

    @Override
    public byte[] encode(Object event) throws CodecException {
        if (event == null) {
            throw new CodecException("Unable to encode null");
        }
        long id = ids.incrementAndGet();
        events.put(id, event);
        return ByteBuffer.allocate(Long.BYTES).putLong(id).array();
    }

    @Override
    public Object decode(byte[] raw, Class<?> eventClass) throws CodecException {
        Object event = raw == null || raw.length != Long.BYTES ? null : events.get(ByteBuffer.wrap(raw).getLong());
        if (!eventClass.isInstance(event)) {
            throw new CodecException("Unable to decode into " + eventClass.getName());
        }
        return event;
    }
}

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

package org.frozenarc.raindrops.core.emitter;


import org.frozenarc.raindrops.core.processor.Event;

/**
 * One event a processor returns from `on` or `timeout`; RainDrops stores it, then sends it.
 * Author: manan
 * Date: 07-12-2026 17:02
 */
public class Emittable {

    private final String eventName;
    private final Object event;
    private final OutProps props;

    /**
     * The event class must carry @Event; its name is the event name.
     */
    public Emittable(Object event, OutProps props) {
        Event annotation = event.getClass().getAnnotation(Event.class);
        if (annotation == null) {
            throw new EmitException(event.getClass().getName() + " has no @Event; use Emittable(eventName, event, props)");
        }
        this.eventName = annotation.name();
        this.event = event;
        this.props = props;
    }

    public Emittable(String eventName, Object event, OutProps props) {
        this.eventName = eventName;
        this.event = event;
        this.props = props;
    }

    public String eventName() {
        return eventName;
    }

    public Object event() {
        return event;
    }

    public OutProps props() {
        return props;
    }
}

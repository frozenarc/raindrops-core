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


import org.frozenarc.raindrops.core.processor.EventProcessor;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.List;

/**
 * Author: manan
 * Date: 28-10-2026 13:30
 */
public record ProcessorDescriptor(EventProcessor eventProcessor,
                                  Constructor<?> constructor,
                                  List<Object> args,
                                  Method on,
                                  List<EventParam> eventParams,
                                  boolean withInProps,
                                  Method timeout,
                                  List<EventParam> timeoutParams,
                                  boolean timeoutWithInProps) {

    /**
     * Whether `on` takes an event of this name.
     */
    public boolean takes(String eventName) {
        return eventParams.stream().anyMatch(ep -> ep.event().name().equals(eventName));
    }
}

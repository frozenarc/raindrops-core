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


import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.TimeUnit;

/**
 * Author: manan
 * Date: 27-10-2026 13:19
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface EventProcessor {

    String name();

    /**
     * 0 means no timeout. When `on` runs longer, the processor's `timeout` method (if any) runs on a new instance,
     * then the group is marked TIMEDOUT together with the events it returned. If the group was already finished
     * (e.g. by a rerun), `timeout` has still run, but its events are not kept.
     */
    int timeout() default 0;

    TimeUnit timeUnit() default TimeUnit.SECONDS;

    int workerCount() default 1;
}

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


/**
 * Author: manan
 * Date: 27-11-2026 20:25
 */
public record DeadLetter(byte[] event, AMQPProps props) {

    public static final String NAME = "dead_letter";

    /**
     * Added to the original event's properties and headers when it is dead-lettered.
     */
    public static final String PROCESSOR_NAME = "x-rd-processor-name";
    public static final String ERROR = "x-rd-error";
}

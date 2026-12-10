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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorEventTest {

    @Test
    void carriesStackTraceOfCause() {
        ErrorEvent error = ErrorEvent.of("c1", "buggy", ErrorEvent.FailedIn.TIMEOUT, new IllegalStateException("boom"));

        assertEquals("c1", error.correlationId());
        assertEquals("buggy", error.processorName());
        assertEquals(ErrorEvent.FailedIn.TIMEOUT, error.failedIn());
        assertTrue(error.stackTrace().startsWith("java.lang.IllegalStateException: boom"));
        assertTrue(error.stackTrace().contains(ErrorEventTest.class.getName()));
    }

    @Test
    void isAnnotatedWithItsName() {
        assertEquals(ErrorEvent.NAME, ErrorEvent.class.getAnnotation(Event.class).name());
    }
}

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

import org.frozenarc.raindrops.core.processor.Event;

/**
 * Events shared by the tests.
 */
public final class Events {

    private Events() {
    }

    @Event(name = "a")
    public record A(String value) {
    }

    @Event(name = "b")
    public record B(String value) {
    }

    @Event(name = "c")
    public record C(String value) {
    }

    @Event(name = "d")
    public record D(String value) {
    }
}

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


import java.io.ByteArrayOutputStream;
import java.io.PrintStream;

/**
 * Author: manan
 * Date: 02-11-2026 20:45
 */
@Event(name = ErrorEvent.NAME)
public record ErrorEvent(String correlationId, String processorName, FailedIn failedIn, String stackTrace) {

    public static final String NAME = "unhandled_error";

    public enum FailedIn {
        ON,
        TIMEOUT
    }

    public static ErrorEvent of(String correlationId, String processorName, FailedIn failedIn, Throwable ex) {
        return new ErrorEvent(correlationId, processorName, failedIn, strStackTrace(ex));
    }

    private static String strStackTrace(Throwable ex) {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        PrintStream printStream = new PrintStream(outputStream);
        ex.printStackTrace(printStream);
        return outputStream.toString();
    }
}

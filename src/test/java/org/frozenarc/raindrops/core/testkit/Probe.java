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

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Injected into test processors: records what they saw, counts concurrent runs and holds them at a gate.
 */
public final class Probe {

    private static final long GATE_TIMEOUT_SECONDS = 10;

    private final List<Object> calls = new CopyOnWriteArrayList<>();
    private final CountDownLatch gate = new CountDownLatch(1);
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();

    public void record(Object call) {
        calls.add(call);
    }

    public List<Object> calls() {
        return List.copyOf(calls);
    }

    public <T> List<T> calls(Class<T> type) {
        return calls.stream().filter(type::isInstance).map(type::cast).toList();
    }

    public void enter() {
        maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
    }

    public void exit() {
        running.decrementAndGet();
    }

    public int running() {
        return running.get();
    }

    public int maxRunning() {
        return maxRunning.get();
    }

    public void open() {
        gate.countDown();
    }

    public void awaitGate() throws InterruptedException {
        if (!gate.await(GATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Gate not opened within " + GATE_TIMEOUT_SECONDS + " s");
        }
    }

    /**
     * Waits through interrupts, as a processor that ignores cancellation would; restores the interrupt afterwards.
     */
    public void awaitGateUninterruptibly() {
        boolean interrupted = false;
        while (true) {
            try {
                awaitGate();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}

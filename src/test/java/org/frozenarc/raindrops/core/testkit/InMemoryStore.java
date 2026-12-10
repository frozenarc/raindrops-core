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

import org.frozenarc.raindrops.core.store.EventStore;
import org.frozenarc.raindrops.core.store.FinalStatus;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.store.StoreException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * EventStore in memory with the rules of the EventStore contract:
 * a group is PENDING until its last expected event arrives, then RUNNING; repeated event names are ignored;
 * only a RUNNING group can finish, and finishing stores the returned events as unsent in the same step.
 * Sent events are kept once per id. Each operation can be made to fail with StoreException.
 */
public final class InMemoryStore implements EventStore {

    public enum Op {
        SAVE_SENDING,
        SAVE_RECEIVED,
        MARK_FINISHED,
        FIND_UNFINISHED,
        MARK_SENT,
        FIND_UNSENT
    }

    public enum Status {
        PENDING,
        RUNNING,
        COMPLETED,
        TIMEDOUT
    }

    private record Key(String correlationId, String processorName) {
    }

    private static final class Group {
        private final long expectedCount;
        private final Map<String, Storable> events = new LinkedHashMap<>();
        private Status status = Status.PENDING;

        private Group(long expectedCount) {
            this.expectedCount = expectedCount;
        }
    }

    private static final class Outgoing {
        private final Storable event;
        private final Instant storedAt;
        private boolean sent;

        private Outgoing(Storable event, Instant storedAt) {
            this.event = event;
            this.storedAt = storedAt;
        }
    }

    private final Map<Key, Group> groups = new HashMap<>();
    private final Map<String, Outgoing> outgoing = new LinkedHashMap<>();
    private final List<FinalStatus> finishCalls = new ArrayList<>();
    private final Set<Op> failing = ConcurrentHashMap.newKeySet();

    @Override
    public synchronized boolean saveSending(Storable event) throws StoreException {
        failIfSet(Op.SAVE_SENDING);
        return addOutgoing(event);
    }

    @Override
    public synchronized List<Storable> saveReceived(Storable event, long expectedEventCount) throws StoreException {
        failIfSet(Op.SAVE_RECEIVED);
        Group group = groups.computeIfAbsent(new Key(event.correlationId(), event.processorName()),
                                             k -> new Group(expectedEventCount));
        if (group.status != Status.PENDING || group.events.containsKey(event.eventName())) {
            return List.of();
        }
        group.events.put(event.eventName(), event);
        if (group.events.size() < group.expectedCount) {
            return List.of();
        }
        group.status = Status.RUNNING;
        return List.copyOf(group.events.values());
    }

    @Override
    public synchronized boolean markFinished(String correlationId, String processorName, List<Storable> events, FinalStatus status)
            throws StoreException {
        failIfSet(Op.MARK_FINISHED);
        finishCalls.add(status);
        Group group = groups.get(new Key(correlationId, processorName));
        if (group == null || group.status != Status.RUNNING) {
            return false;
        }
        group.status = switch (status) {
            case COMPLETED -> Status.COMPLETED;
            case TIMEDOUT -> Status.TIMEDOUT;
        };
        for (Storable event : events) {
            addOutgoing(event);
        }
        return true;
    }

    @Override
    public synchronized List<Storable> findUnfinished(String correlationId, String processorName) throws StoreException {
        failIfSet(Op.FIND_UNFINISHED);
        Group group = groups.get(new Key(correlationId, processorName));
        return group != null && group.status == Status.RUNNING ? List.copyOf(group.events.values()) : List.of();
    }

    @Override
    public synchronized boolean markSent(Storable event) throws StoreException {
        failIfSet(Op.MARK_SENT);
        Outgoing stored = outgoing.get(event.eventId());
        if (stored == null || stored.sent) {
            return false;
        }
        stored.sent = true;
        return true;
    }

    @Override
    public synchronized List<Storable> findUnsent(Instant storedBefore, int limit) throws StoreException {
        failIfSet(Op.FIND_UNSENT);
        return outgoing.values()
                       .stream()
                       .filter(o -> !o.sent && !o.storedAt.isAfter(storedBefore))
                       .sorted(Comparator.comparing(o -> o.storedAt))
                       .limit(limit)
                       .map(o -> o.event)
                       .toList();
    }

    public void fail(Op op) {
        failing.add(op);
    }

    public void recover(Op op) {
        failing.remove(op);
    }

    public synchronized Optional<Status> status(String correlationId, String processorName) {
        return Optional.ofNullable(groups.get(new Key(correlationId, processorName))).map(g -> g.status);
    }

    /**
     * An event stored for sending (emitted directly or returned by a run).
     */
    public synchronized Optional<Storable> outgoing(String eventId) {
        return Optional.ofNullable(outgoing.get(eventId)).map(o -> o.event);
    }

    public synchronized boolean isSent(String eventId) {
        return Optional.ofNullable(outgoing.get(eventId)).map(o -> o.sent).orElse(false);
    }

    public synchronized List<String> unsentIds() {
        return outgoing.values().stream().filter(o -> !o.sent).map(o -> o.event.eventId()).toList();
    }

    public synchronized List<FinalStatus> finishCalls() {
        return List.copyOf(finishCalls);
    }

    private boolean addOutgoing(Storable event) throws StoreException {
        Outgoing existing = outgoing.get(event.eventId());
        if (existing == null) {
            outgoing.put(event.eventId(), new Outgoing(event, Instant.now()));
            return true;
        }
        if (!Objects.equals(existing.event.correlationId(), event.correlationId())
            || !Objects.equals(existing.event.eventName(), event.eventName())) {
            throw new StoreException("Event id " + event.eventId() + " is already stored with another identity");
        }
        return false;
    }

    private void failIfSet(Op op) throws StoreException {
        if (failing.contains(op)) {
            throw new StoreException(op + " failed");
        }
    }
}

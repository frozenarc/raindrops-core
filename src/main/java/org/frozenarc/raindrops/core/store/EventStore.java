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

package org.frozenarc.raindrops.core.store;


import java.time.Instant;
import java.util.List;

/**
 * Author: manan
 * Date: 28-10-2026 16:44
 */
public interface EventStore {

    /**
     * Stores an event emitted directly (not returned by a processor) as not yet sent.
     * Returns false if an event with the same id and identity is already stored.
     */
    boolean saveSending(Storable event) throws StoreException;

    /**
     * Stores a received event for its processor's group; returns all events of the group only to the call that
     * adds the last expected one, otherwise an empty list.
     */
    List<Storable> saveReceived(Storable event, long expectedEventCount) throws StoreException;

    /**
     * In one transaction: sets the final status of the group if it is still running, and stores the events the
     * run returned as not yet sent. Returns false, and stores nothing, if the group was not running.
     */
    boolean markFinished(String correlationId, String processorName, List<Storable> events, FinalStatus status) throws StoreException;

    /**
     * The events of a group that is still running (its `on` failed, or the process stopped during the run).
     */
    List<Storable> findUnfinished(String correlationId, String processorName) throws StoreException;

    /**
     * Marks the event as sent; returns false if it was already marked.
     */
    boolean markSent(Storable event) throws StoreException;

    /**
     * Stored events not marked sent, stored before the given time, oldest first, at most limit of them.
     */
    List<Storable> findUnsent(Instant storedBefore, int limit) throws StoreException;
}

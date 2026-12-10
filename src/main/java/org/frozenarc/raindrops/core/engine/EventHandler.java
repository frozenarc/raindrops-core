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

import org.frozenarc.raindrops.core.codec.CodecException;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.emitter.Emittable;
import org.frozenarc.raindrops.core.emitter.EventEmitter;
import org.frozenarc.raindrops.core.emitter.OutProps;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.processor.EventMeta;
import org.frozenarc.raindrops.core.processor.InProps;
import org.frozenarc.raindrops.core.store.EventStore;
import org.frozenarc.raindrops.core.store.FinalStatus;
import org.frozenarc.raindrops.core.store.Storable;
import org.frozenarc.raindrops.core.store.StoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Author: mpanchal
 * Date: 24-11-2026 14:22
 */
public class EventHandler {

    private static final Logger log = LoggerFactory.getLogger(EventHandler.class);

    private final EventCodec eventCodec;
    private final EventEmitter emitter;
    private final EventStore store;
    private final ExecutorService workerExecutor;
    private final ExecutorService runExecutor;

    private final Map<String, Semaphore> semaphoreMap = new ConcurrentHashMap<>();

    public EventHandler(EventCodec eventCodec,
                        EventEmitter emitter,
                        EventStore store) {
        this.workerExecutor = cachedPool("rd-worker-");     // waits for on, runs timeout
        this.runExecutor = cachedPool("rd-processor-");     // runs on, including late runs
        this.eventCodec = eventCodec;
        this.emitter = emitter;
        this.store = store;
    }

    public void onEventsWorker(ProcessorDescriptor descriptor, List<Storable> events, String correlationId) {
        Semaphore semaphore = semaphoreOf(descriptor);
        semaphore.acquireUninterruptibly();
        try {
            workerExecutor.execute(() -> {
                try {
                    onEventsRunner(descriptor, events, correlationId);
                } finally {
                    semaphore.release();
                }
            });
        } catch (RejectedExecutionException ex) {
            semaphore.release();
            log.error("{} event=processing_rejected", ProcessorUtil.ctx(correlationId, descriptor.eventProcessor().name()), ex);
        }
    }

    /**
     * Runs the processor on the caller's thread, holding one of its worker slots.
     * Returns true if the run ended COMPLETED.
     */
    public boolean rerun(ProcessorDescriptor descriptor, List<Storable> events, String correlationId) {
        Semaphore semaphore = semaphoreOf(descriptor);
        semaphore.acquireUninterruptibly();
        try {
            return onEventsRunner(descriptor, events, correlationId);
        } finally {
            semaphore.release();
        }
    }

    /**
     * Returns true if the run ended COMPLETED.
     */
    private boolean onEventsRunner(ProcessorDescriptor descriptor, List<Storable> events, String correlationId) {
        String processorName = descriptor.eventProcessor().name();
        String ctx = ProcessorUtil.ctx(correlationId, processorName);
        InProps inProps = inPropsOf(descriptor, events, correlationId);
        Future<List<Concludable>> future = null;
        log.debug("{} event=processing_started", ctx);
        try {
            future = runExecutor.submit(() -> onEvents(descriptor, events, inProps));
            if (descriptor.eventProcessor().timeout() > 0) {
                try {
                    future.get(descriptor.eventProcessor().timeout(), descriptor.eventProcessor().timeUnit());
                } catch (TimeoutException ex) {
                    if (future.cancel(true)) {
                        return onTimedOut(descriptor, events, inProps);
                    }
                    // `on` finished between the timeout and the cancel: its result is kept below
                    log.debug("{} event=finished_at_timeout", ctx);
                }
            }
            return concludeRun(correlationId, processorName, future.get(), FinalStatus.COMPLETED);
        } catch (RejectedExecutionException ex) {
            log.error("{} event=processing_rejected", ctx, ex);
            return false;
        } catch (InterruptedException ex) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            log.warn("{} event=processing_interrupted", ctx);
            return false;
        } catch (ExecutionException ex) {
            Throwable cause = ProcessorUtil.processorCause(ex);
            log.error("{} failedIn=ON event=processing_failed", ctx, cause);
            sendErrorEvent(descriptor, cause, inProps, ErrorEvent.FailedIn.ON);
            return false;
        }
    }

    /**
     * Runs `timeout`, then stores TIMEDOUT together with the events it returned, in one transaction.
     * `timeout` runs before the status is checked, so if the group is no longer RUNNING (e.g. a rerun just
     * finished it), its side effects still happen but its events are not kept. Always returns false.
     */
    private boolean onTimedOut(ProcessorDescriptor descriptor, List<Storable> events, InProps inProps) {
        String ctx = ProcessorUtil.ctx(inProps.correlationId(), inProps.processorName());
        log.warn("{} timeout={} timeUnit={} event=processing_timed_out", ctx,
                 descriptor.eventProcessor().timeout(), descriptor.eventProcessor().timeUnit());
        List<Concludable> concludables = List.of();
        try {
            concludables = onTimeout(descriptor, events, inProps);
        } catch (Exception ex) {
            Throwable cause = ProcessorUtil.processorCause(ex);
            log.error("{} failedIn=TIMEOUT event=processing_failed", ctx, cause);
            sendErrorEvent(descriptor, cause, inProps, ErrorEvent.FailedIn.TIMEOUT);
        }
        concludeRun(inProps.correlationId(), inProps.processorName(), concludables, FinalStatus.TIMEDOUT);
        return false;
    }

    private Semaphore semaphoreOf(ProcessorDescriptor descriptor) {
        return semaphoreMap.computeIfAbsent(descriptor.eventProcessor().name(),
                                            _ -> new Semaphore(descriptor.eventProcessor().workerCount()));
    }

    private List<Concludable> getConcludables(ProcessorDescriptor descriptor, List<Emittable> emittables) throws CodecException {
        if (emittables == null) {
            return List.of();
        }
        List<Concludable> concludables = new ArrayList<>();
        for (Emittable e : emittables) {
            concludables.add(new Concludable(new Storable(e.props().eventId(), e.eventName(),
                                                          e.props().correlationId(),
                                                          descriptor.eventProcessor().name(),
                                                          e.props().emittedBy(),
                                                          e.props().emittedAt(),
                                                          e.props().headers(),
                                                          eventCodec.encode(e.event())),
                                             e));
        }
        return concludables;
    }

    /**
     * Stores the final status with the returned events, then sends them. Returns true if this run set the final
     * status; an event that could not be sent stays stored as not sent.
     */
    private boolean concludeRun(String correlationId, String processorName, List<Concludable> concludables, FinalStatus status) {
        String ctx = ProcessorUtil.ctx(correlationId, processorName);
        try {
            if (!store.markFinished(correlationId, processorName,
                                    concludables.stream().map(Concludable::storable).toList(),
                                    status)) {
                log.warn("{} status={} event=already_finished", ctx, status);
                return false;
            }
        } catch (StoreException ex) {
            log.error("{} status={} events={} event=mark_finished_failed", ctx, status, concludables.size(), ProcessorUtil.getRootCause(ex));
            return false;
        }
        for (Concludable concludable : concludables) {
            Storable storable = concludable.storable();
            try {
                emitter.emitRaw(storable.eventName(), storable.event(), concludable.emittable().props());
            } catch (Exception ex) {
                log.error("{} eventName={} eventId={} event=send_failed", ctx, storable.eventName(), storable.eventId(), ProcessorUtil.getRootCause(ex));
                continue;
            }
            try {
                store.markSent(storable);
            } catch (StoreException ex) {
                log.warn("{} eventName={} eventId={} event=mark_sent_failed", ctx, storable.eventName(), storable.eventId(), ProcessorUtil.getRootCause(ex));
            }
        }
        log.debug("{} status={} events={} event=processing_finished", ctx, status, concludables.size());
        return true;
    }

    private void sendErrorEvent(ProcessorDescriptor descriptor, Throwable ex, InProps inProps, ErrorEvent.FailedIn failedIn) {
        try {
            emitter.emit(ErrorEvent.NAME,
                         ErrorEvent.of(inProps.correlationId(), descriptor.eventProcessor().name(), failedIn, ex),
                         OutProps.of(inProps));
        } catch (Exception e) {
            log.error("{} failedIn={} event=error_event_send_failed",
                      ProcessorUtil.ctx(inProps.correlationId(), descriptor.eventProcessor().name()), failedIn, ProcessorUtil.getRootCause(e));
        }
    }

    @SuppressWarnings("unchecked")
    private List<Concludable> onEvents(ProcessorDescriptor descriptor, List<Storable> events, InProps inProps) {
        try {
            Object processor = ProcessorUtil.instantiate(descriptor.constructor(), descriptor.args());
            List<Emittable> emittables = (List<Emittable>) descriptor.on().invoke(processor, argsOf(descriptor.eventParams(), descriptor.withInProps(), events, inProps));
            return getConcludables(descriptor, emittables);
        } catch (Exception ex) {
            throw new ProcessException(ex);
        }
    }

    /**
     * Runs on a new processor instance, not the one `on` ran on.
     */
    @SuppressWarnings("unchecked")
    private List<Concludable> onTimeout(ProcessorDescriptor descriptor, List<Storable> events, InProps inProps) {
        if (descriptor.timeout() == null) {
            return List.of();
        }
        try {
            Object processor = ProcessorUtil.instantiate(descriptor.constructor(), descriptor.args());
            List<Emittable> emittables = (List<Emittable>) descriptor.timeout().invoke(processor, argsOf(descriptor.timeoutParams(), descriptor.timeoutWithInProps(), events, inProps));
            return getConcludables(descriptor, emittables);
        } catch (Exception ex) {
            throw new ProcessException(ex);
        }
    }

    private static ExecutorService cachedPool(String namePrefix) {
        return new ThreadPoolExecutor(0, Integer.MAX_VALUE,
                                      10, TimeUnit.MINUTES,
                                      new SynchronousQueue<>(),
                                      Thread.ofPlatform().name(namePrefix, 0).factory());
    }

    private Object[] argsOf(List<EventParam> eventParams, boolean withInProps, List<Storable> events, InProps inProps) throws CodecException {
        Map<String, Storable> eventMap = events.stream().collect(Collectors.toMap(Storable::eventName, Function.identity()));
        List<Object> args = new ArrayList<>();
        for (EventParam ep : eventParams) {
            args.add(eventCodec.decode(eventMap.get(ep.event().name()).event(), ep.type()));
        }
        if (withInProps) {
            args.add(inProps);
        }
        return args.toArray();
    }

    private static InProps inPropsOf(ProcessorDescriptor descriptor, List<Storable> events, String correlationId) {
        return new InProps(correlationId,
                           descriptor.eventProcessor().name(),
                           events.stream()
                                 .collect(Collectors.toUnmodifiableMap(Storable::eventName,
                                                                       s -> new EventMeta(s.eventId(), s.eventName(), s.correlationId(),
                                                                                          s.emittedBy(), s.emittedAt(), s.headers()))));
    }

    /**
     * Stops taking new runs; waits up to 30 s for running workers, then stops the run pool.
     */
    public void shutdown() {
        workerExecutor.shutdown();
        try {
            if (!workerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                log.warn("event=shutdown_workers_still_running");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        runExecutor.shutdown();
    }
}

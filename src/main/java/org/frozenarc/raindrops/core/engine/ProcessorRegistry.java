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


import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.frozenarc.raindrops.core.emitter.Emittable;
import org.frozenarc.raindrops.core.processor.ErrorEvent;
import org.frozenarc.raindrops.core.processor.Event;
import org.frozenarc.raindrops.core.processor.EventProcessor;
import org.frozenarc.raindrops.core.processor.InProps;

import java.lang.reflect.*;
import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Author: manan
 * Date: 23-11-2026 14:11
 */
public class ProcessorRegistry {

    private final List<ProcessorDescriptor> processorDescriptors = new ArrayList<>();

    public ProcessorRegistry(Set<Class<?>> processorClasses, List<Object> injectees) {
        Set<String> descriptorSet = new HashSet<>();
        for (Class<?> clazz : processorClasses) {
            EventProcessor eventProcessor = clazz.getAnnotation(EventProcessor.class);
            if (eventProcessor.name().isBlank()) {
                throw new RuntimeException("Processor " + clazz.getName() + " has a blank name");
            }
            if (eventProcessor.name().equals(DeadLetter.NAME)) {
                throw new RuntimeException("Processor " + clazz.getName() + " uses the reserved name " + DeadLetter.NAME);
            }
            long onCount = Arrays.stream(clazz.getDeclaredMethods())
                                 .filter(m -> !m.isBridge() && !m.isSynthetic())
                                 .map(Method::getName)
                                 .filter(n -> n.equals("on"))
                                 .count();
            if (onCount != 1) {
                throw new RuntimeException("Processor " + clazz.getName() + " must contain exactly one `on` method");
            }
            long timeoutCount = Arrays.stream(clazz.getDeclaredMethods())
                                      .filter(m -> !m.isBridge() && !m.isSynthetic())
                                      .map(Method::getName)
                                      .filter(n -> n.equals("timeout"))
                                      .count();
            if (timeoutCount > 1) {
                throw new RuntimeException("Processor " + clazz.getName() + " can contain only one `timeout` method");
            }
            if (eventProcessor.timeout() < 0) {
                throw new RuntimeException("Processor " + clazz.getName() + " has a negative timeout " + eventProcessor.timeout());
            }
            if (timeoutCount == 1 && eventProcessor.timeout() == 0) {
                throw new RuntimeException("Processor " + clazz.getName() + " has a `timeout` method but @EventProcessor sets no timeout");
            }
            if (eventProcessor.workerCount() < 1) {
                throw new RuntimeException("Processor " + clazz.getName() + " has workerCount " + eventProcessor.workerCount() + "; it must be at least 1");
            }
            Arrays.stream(clazz.getDeclaredMethods())
                  .filter(m -> !m.isBridge() && !m.isSynthetic())
                  .filter(m -> m.getName().equals("on"))
                  .forEach(method -> {
                      List<EventParam> eventParams = eventParamsOf(clazz, method);
                      if (eventParams.isEmpty()) {
                          throw new RuntimeException("No event specified on the processor " + clazz.getName() + ".on");
                      }
                      List<String> duplicates = eventParams.stream()
                                                           .collect(Collectors.groupingBy(ep -> ep.event().name(), Collectors.counting()))
                                                           .entrySet()
                                                           .stream()
                                                           .filter(e -> e.getValue() > 1)
                                                           .map(Map.Entry::getKey)
                                                           .sorted()
                                                           .toList();
                      if (!duplicates.isEmpty()) {
                          throw new RuntimeException("Processor " + clazz.getName() + ".on takes the same event more than once: " + duplicates);
                      }
                      if (eventParams.stream().anyMatch(ep -> ep.event().name().equals(ErrorEvent.NAME))
                          && eventParams.size() > 1) {
                          throw new RuntimeException("Processor " + clazz.getName() + " is error processor; its `on` must take only one " + ErrorEvent.NAME + " event and/or one InProps");
                      }
                      if (eventParams.stream().anyMatch(ep -> ep.event().name().equals(ErrorEvent.NAME))
                          && eventProcessor.workerCount() != 1) {
                          throw new RuntimeException("Processor " + clazz.getName() + " is error processor; its workerCount must be 1");
                      }
                      if (eventParams.stream().anyMatch(ep -> ep.event().name().equals(ErrorEvent.NAME))
                          && eventProcessor.timeout() != 0) {
                          throw new RuntimeException("Processor " + clazz.getName() + " is error processor; it cannot set a timeout");
                      }
                      if (eventParams.stream().anyMatch(ep -> ep.event().name().equals(ErrorEvent.NAME))
                          && method.getReturnType() != void.class) {
                          throw new RuntimeException("Processor " + clazz.getName() + " is error processor; its `on` must return void");
                      }
                      checkReturnType(clazz, method);
                      method.setAccessible(true);
                      Optional<Method> timeout = Arrays.stream(clazz.getDeclaredMethods())
                                                       .filter(m -> !m.isBridge() && !m.isSynthetic())
                                                       .filter(m -> m.getName().equals("timeout"))
                                                       .findAny();
                      timeout.ifPresent(m -> checkReturnType(clazz, m));
                      timeout.ifPresent(m -> m.setAccessible(true));
                      List<EventParam> timeoutParams = timeout.map(m -> eventParamsOf(clazz, m)).orElse(List.of());
                      Set<String> onEvents = eventParams.stream().map(ep -> ep.event().name()).collect(Collectors.toSet());
                      timeoutParams.stream()
                                   .filter(ep -> !onEvents.contains(ep.event().name()))
                                   .findAny()
                                   .ifPresent(ep -> {
                                       throw new RuntimeException("Processor " + clazz.getName() + ".timeout takes " + ep.event().name() + " which `on` does not take");
                                   });
                      if (descriptorSet.contains(eventProcessor.name())) {
                          throw new RuntimeException("Duplicate processor name " + eventProcessor.name() + " on " + clazz.getName());
                      }
                      Constructor<?>[] constructors = clazz.getConstructors();
                      if (constructors.length != 1) {
                          throw new RuntimeException("Processor " + clazz.getName() + " must have exactly one public constructor, found " + constructors.length);
                      }
                      List<Object> args = Arrays.stream(constructors[0].getParameterTypes())
                                            .map(type -> injecteeOf(clazz, type, injectees))
                                            .toList();
                      ProcessorDescriptor descriptor = new ProcessorDescriptor(eventProcessor,
                                                                               constructors[0],
                                                                               args,
                                                                               method,
                                                                               eventParams,
                                                                               method.getParameterCount() > eventParams.size(),
                                                                               timeout.orElse(null),
                                                                               timeoutParams,
                                                                               timeout.map(m -> m.getParameterCount() > timeoutParams.size()).orElse(false));
                      descriptorSet.add(eventProcessor.name());
                      processorDescriptors.add(descriptor);
                  });
        }
    }

    public void forEach(Consumer<ProcessorDescriptor> consumer) {
        processorDescriptors.forEach(consumer);
    }

    public Optional<ProcessorDescriptor> find(String processorName) {
        return processorDescriptors.stream().filter(d -> d.eventProcessor().name().equals(processorName)).findFirst();
    }

    private static List<EventParam> eventParamsOf(Class<?> clazz, Method method) {
        List<EventParam> eventParams = new ArrayList<>();
        Parameter[] params = method.getParameters();
        for (int i = 0; i < params.length; i++) {
            Event event = findEvent(params[i]);
            if (event != null) {
                eventParams.add(new EventParam(i, params[i].getType(), event));
            } else if (i < params.length - 1) {
                throw new RuntimeException("Parameter " + i + " of " + clazz.getName() + "." + method.getName() + " is not an event; only the last parameter may be InProps");
            } else if (params[i].getType() != InProps.class) {
                throw new RuntimeException("InProps must be the last parameter of " + clazz.getName() + "." + method.getName());
            }
        }
        return List.copyOf(eventParams);
    }

    /**
     * `on` and `timeout` return void (nothing to send) or List&lt;Emittable&gt;.
     */
    private static void checkReturnType(Class<?> clazz, Method method) {
        if (method.getReturnType() == void.class) {
            return;
        }
        boolean emittables = method.getReturnType() == List.class
                             && method.getGenericReturnType() instanceof ParameterizedType type
                             && isEmittable(type.getActualTypeArguments()[0]);
        if (!emittables) {
            throw new RuntimeException("Processor " + clazz.getName() + "." + method.getName() + " must return void or List<Emittable>, not "
                                       + method.getGenericReturnType().getTypeName());
        }
    }

    private static boolean isEmittable(Type type) {
        if (type instanceof WildcardType wildcard) {
            return wildcard.getUpperBounds().length == 1 && wildcard.getUpperBounds()[0] == Emittable.class;
        }
        return type == Emittable.class;
    }

    private static Event findEvent(Parameter param) {
        Event onParam = param.getAnnotation(Event.class);
        return onParam != null ? onParam : param.getType().getAnnotation(Event.class);
    }

    private static Object injecteeOf(Class<?> clazz, Class<?> type, List<Object> injectees) {
        List<Object> matching = injectees.stream().filter(type::isInstance).toList();
        if (matching.size() != 1) {
            throw new RuntimeException("Processor " + clazz.getName() + " needs exactly one injectee of type " + type.getName() + ", found " + matching.size());
        }
        return matching.get(0);
    }
}

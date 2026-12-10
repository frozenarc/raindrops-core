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
import org.frozenarc.raindrops.core.testkit.Events.A;
import org.frozenarc.raindrops.core.testkit.Events.B;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessorRegistryTest {

    // ---- valid processors ----

    @EventProcessor(name = "single")
    public static class Single {
        void on(A a) {
        }
    }

    @EventProcessor(name = "with-in-props")
    public static class WithInProps {
        void on(A a, InProps in) {
        }
    }

    @EventProcessor(name = "param-annotated")
    public static class ParamAnnotated {
        void on(@Event(name = "raw") String raw) {
        }
    }

    @EventProcessor(name = "join")
    public static class Join {
        void on(A a, B b, InProps in) {
        }
    }

    @EventProcessor(name = "timed", timeout = 1)
    public static class Timed {
        void on(A a, B b) {
        }

        void timeout(B b, InProps in) {
        }
    }

    @EventProcessor(name = "injected")
    public static class Injected {
        private final String value;

        public Injected(String value) {
            this.value = value;
        }

        void on(A a) {
        }
    }

    @EventProcessor(name = "errors")
    public static class Errors {
        void on(ErrorEvent error, InProps in) {
        }
    }

    // ---- invalid processors ----

    @EventProcessor(name = " ")
    public static class BlankName {
        void on(A a) {
        }
    }

    @EventProcessor(name = DeadLetter.NAME)
    public static class ReservedName {
        void on(A a) {
        }
    }

    @EventProcessor(name = "no-on")
    public static class NoOn {
        void handle(A a) {
        }
    }

    @EventProcessor(name = "two-on")
    public static class TwoOn {
        void on(A a) {
        }

        void on(B b) {
        }
    }

    @EventProcessor(name = "two-timeouts", timeout = 1)
    public static class TwoTimeouts {
        void on(A a, B b) {
        }

        void timeout(A a) {
        }

        void timeout(B b) {
        }
    }

    @EventProcessor(name = "negative-timeout", timeout = -1)
    public static class NegativeTimeout {
        void on(A a) {
        }
    }

    @EventProcessor(name = "timeout-not-set")
    public static class TimeoutNotSet {
        void on(A a) {
        }

        void timeout(A a) {
        }
    }

    @EventProcessor(name = "no-workers", workerCount = 0)
    public static class NoWorkers {
        void on(A a) {
        }
    }

    @EventProcessor(name = "no-event")
    public static class NoEvent {
        void on(InProps in) {
        }
    }

    @EventProcessor(name = "duplicate-event")
    public static class DuplicateEvent {
        void on(A first, A second) {
        }
    }

    @EventProcessor(name = "error-with-other-event")
    public static class ErrorWithOtherEvent {
        void on(ErrorEvent error, A a) {
        }
    }

    @EventProcessor(name = "error-with-workers", workerCount = 2)
    public static class ErrorWithWorkers {
        void on(ErrorEvent error) {
        }
    }

    @EventProcessor(name = "error-with-timeout", timeout = 1)
    public static class ErrorWithTimeout {
        void on(ErrorEvent error) {
        }
    }

    @EventProcessor(name = "timeout-takes-other-event", timeout = 1)
    public static class TimeoutTakesOtherEvent {
        void on(A a) {
        }

        void timeout(B b) {
        }
    }

    @EventProcessor(name = "dup")
    public static class DuplicateNameOne {
        void on(A a) {
        }
    }

    @EventProcessor(name = "dup")
    public static class DuplicateNameTwo {
        void on(B b) {
        }
    }

    @EventProcessor(name = "non-event-first")
    public static class NonEventFirst {
        void on(String text, A a) {
        }
    }

    @EventProcessor(name = "last-not-in-props")
    public static class LastNotInProps {
        void on(A a, String text) {
        }
    }

    @EventProcessor(name = "two-constructors")
    public static class TwoConstructors {
        public TwoConstructors() {
        }

        public TwoConstructors(String value) {
        }

        void on(A a) {
        }
    }

    @EventProcessor(name = "no-public-constructor")
    public static class NoPublicConstructor {
        private NoPublicConstructor() {
        }

        void on(A a) {
        }
    }

    @EventProcessor(name = "returns-emittables")
    public static class ReturnsEmittables {
        List<Emittable> on(A a) {
            return List.of();
        }
    }

    @EventProcessor(name = "returns-wildcard")
    public static class ReturnsWildcard {
        List<? extends Emittable> on(A a) {
            return List.of();
        }
    }

    @EventProcessor(name = "returns-string")
    public static class ReturnsString {
        String on(A a) {
            return "";
        }
    }

    @EventProcessor(name = "returns-list-of-string")
    public static class ReturnsListOfString {
        List<String> on(A a) {
            return List.of();
        }
    }

    @EventProcessor(name = "timeout-returns-string", timeout = 1)
    public static class TimeoutReturnsString {
        void on(A a) {
        }

        String timeout(A a) {
            return "";
        }
    }

    @EventProcessor(name = "error-returns-emittables")
    public static class ErrorReturnsEmittables {
        List<Emittable> on(ErrorEvent error) {
            return List.of();
        }
    }

    // ---- valid ----

    @Test
    void registersProcessorWithOneEvent() {
        ProcessorDescriptor descriptor = only(Single.class);

        assertEquals("single", descriptor.eventProcessor().name());
        assertEquals(List.of("a"), eventNames(descriptor.eventParams()));
        assertEquals(A.class, descriptor.eventParams().get(0).type());
        assertFalse(descriptor.withInProps());
        assertNull(descriptor.timeout());
        assertEquals(List.of(), descriptor.timeoutParams());
        assertEquals(Single.class, descriptor.constructor().getDeclaringClass());
        assertEquals(List.of(), descriptor.args());
        assertTrue(descriptor.takes("a"));
        assertFalse(descriptor.takes("b"));
    }

    @Test
    void detectsInProps() {
        assertTrue(only(WithInProps.class).withInProps());
    }

    @Test
    void readsEventNameFromParameterAnnotation() {
        ProcessorDescriptor descriptor = only(ParamAnnotated.class);

        assertEquals(List.of("raw"), eventNames(descriptor.eventParams()));
        assertEquals(String.class, descriptor.eventParams().get(0).type());
    }

    @Test
    void registersJoinWithParameterIndexes() {
        ProcessorDescriptor descriptor = only(Join.class);

        assertEquals(List.of("a", "b"), eventNames(descriptor.eventParams()));
        assertEquals(List.of(0, 1), descriptor.eventParams().stream().map(EventParam::index).toList());
        assertTrue(descriptor.withInProps());
    }

    @Test
    void registersTimeoutMethod() {
        ProcessorDescriptor descriptor = only(Timed.class);

        assertEquals("timeout", descriptor.timeout().getName());
        assertEquals(List.of("b"), eventNames(descriptor.timeoutParams()));
        assertTrue(descriptor.timeoutWithInProps());
        assertFalse(descriptor.withInProps());
    }

    @Test
    void injectsConstructorArguments() {
        ProcessorDescriptor descriptor = only(new ProcessorRegistry(classes(Injected.class), List.of(1, "value")));

        assertEquals(List.of("value"), descriptor.args());
    }

    @Test
    void acceptsProcessorsReturningEmittables() {
        assertEquals(2, descriptors(new ProcessorRegistry(classes(ReturnsEmittables.class, ReturnsWildcard.class), List.of())).size());
    }

    @Test
    void registersErrorProcessor() {
        assertEquals(List.of(ErrorEvent.NAME), eventNames(only(Errors.class).eventParams()));
    }

    @Test
    void findsProcessorByName() {
        ProcessorRegistry registry = new ProcessorRegistry(classes(Single.class, Join.class), List.of());

        Optional<ProcessorDescriptor> found = registry.find("join");

        assertTrue(found.isPresent());
        assertEquals(Join.class, found.get().constructor().getDeclaringClass());
        assertTrue(registry.find("missing").isEmpty());
        assertEquals(2, descriptors(registry).size());
    }

    // ---- invalid ----

    @Test
    void rejectsOnReturningOtherType() {
        assertRejected(".on must return void or List<Emittable>, not java.lang.String", ReturnsString.class);
    }

    @Test
    void rejectsOnReturningListOfOtherType() {
        assertRejected(".on must return void or List<Emittable>, not java.util.List<java.lang.String>", ReturnsListOfString.class);
    }

    @Test
    void rejectsTimeoutReturningOtherType() {
        assertRejected(".timeout must return void or List<Emittable>", TimeoutReturnsString.class);
    }

    @Test
    void rejectsErrorProcessorReturningEvents() {
        assertRejected("its `on` must return void", ErrorReturnsEmittables.class);
    }

    @Test
    void rejectsBlankName() {
        assertRejected("has a blank name", BlankName.class);
    }

    @Test
    void rejectsReservedName() {
        assertRejected("uses the reserved name dead_letter", ReservedName.class);
    }

    @Test
    void rejectsMissingOn() {
        assertRejected("must contain exactly one `on` method", NoOn.class);
    }

    @Test
    void rejectsOverloadedOn() {
        assertRejected("must contain exactly one `on` method", TwoOn.class);
    }

    @Test
    void rejectsTwoTimeoutMethods() {
        assertRejected("can contain only one `timeout` method", TwoTimeouts.class);
    }

    @Test
    void rejectsNegativeTimeout() {
        assertRejected("has a negative timeout -1", NegativeTimeout.class);
    }

    @Test
    void rejectsTimeoutMethodWithoutTimeout() {
        assertRejected("has a `timeout` method but @EventProcessor sets no timeout", TimeoutNotSet.class);
    }

    @Test
    void rejectsZeroWorkers() {
        assertRejected("has workerCount 0; it must be at least 1", NoWorkers.class);
    }

    @Test
    void rejectsOnWithoutEvent() {
        assertRejected("No event specified", NoEvent.class);
    }

    @Test
    void rejectsSameEventTwice() {
        assertRejected("takes the same event more than once: [a]", DuplicateEvent.class);
    }

    @Test
    void rejectsErrorProcessorWithOtherEvent() {
        assertRejected("its `on` must take only one", ErrorWithOtherEvent.class);
    }

    @Test
    void rejectsErrorProcessorWithWorkers() {
        assertRejected("its workerCount must be 1", ErrorWithWorkers.class);
    }

    @Test
    void rejectsErrorProcessorWithTimeout() {
        assertRejected("it cannot set a timeout", ErrorWithTimeout.class);
    }

    @Test
    void rejectsTimeoutTakingEventOnDoesNotTake() {
        assertRejected(".timeout takes b which `on` does not take", TimeoutTakesOtherEvent.class);
    }

    @Test
    void rejectsDuplicateProcessorName() {
        assertRejected("Duplicate processor name dup", DuplicateNameOne.class, DuplicateNameTwo.class);
    }

    @Test
    void rejectsNonEventBeforeLastParameter() {
        assertRejected("Parameter 0 of", NonEventFirst.class);
    }

    @Test
    void rejectsLastParameterOtherThanInProps() {
        assertRejected("InProps must be the last parameter", LastNotInProps.class);
    }

    @Test
    void rejectsTwoPublicConstructors() {
        assertRejected("must have exactly one public constructor, found 2", TwoConstructors.class);
    }

    @Test
    void rejectsMissingPublicConstructor() {
        assertRejected("must have exactly one public constructor, found 0", NoPublicConstructor.class);
    }

    @Test
    void rejectsMissingInjectee() {
        assertRejected("needs exactly one injectee of type java.lang.String, found 0", List.of(), Injected.class);
    }

    @Test
    void rejectsAmbiguousInjectee() {
        assertRejected("needs exactly one injectee of type java.lang.String, found 2", List.of("x", "y"), Injected.class);
    }

    // ---- helpers ----

    private static LinkedHashSet<Class<?>> classes(Class<?>... classes) {
        return new LinkedHashSet<>(List.of(classes));
    }

    private static ProcessorDescriptor only(Class<?> processorClass) {
        return only(new ProcessorRegistry(classes(processorClass), List.of()));
    }

    private static ProcessorDescriptor only(ProcessorRegistry registry) {
        List<ProcessorDescriptor> descriptors = descriptors(registry);
        assertEquals(1, descriptors.size());
        return descriptors.get(0);
    }

    private static List<ProcessorDescriptor> descriptors(ProcessorRegistry registry) {
        List<ProcessorDescriptor> descriptors = new ArrayList<>();
        registry.forEach(descriptors::add);
        return descriptors;
    }

    private static List<String> eventNames(List<EventParam> eventParams) {
        return eventParams.stream().map(ep -> ep.event().name()).toList();
    }

    private static void assertRejected(String messagePart, Class<?>... processorClasses) {
        assertRejected(messagePart, List.of(), processorClasses);
    }

    private static void assertRejected(String messagePart, List<Object> injectees, Class<?>... processorClasses) {
        RuntimeException ex = assertThrows(RuntimeException.class,
                                           () -> new ProcessorRegistry(classes(processorClasses), injectees));
        assertTrue(ex.getMessage().contains(messagePart), () -> "Unexpected message: " + ex.getMessage());
    }
}

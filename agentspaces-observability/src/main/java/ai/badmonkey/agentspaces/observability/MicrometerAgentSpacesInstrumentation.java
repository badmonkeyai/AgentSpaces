/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.badmonkey.agentspaces.observability;

import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.api.observation.SpaceProcessContext;
import ai.badmonkey.agentspaces.api.observation.SpaceWriteContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * {@link AgentSpacesInstrumentation} over a Micrometer {@link ObservationRegistry} (srad/otel.md OT-O-01), after
 * Embabel's {@code MicrometerAgentInstrumentation}. A write context becomes {@code agentspaces.space.write} and a
 * process context {@code agentspaces.agent.process}, named by their conventions; the registry's handlers (in
 * Spring Boot, the OpenTelemetry bridge and the meter handler) turn them into spans and timers.
 *
 * <p>Fault isolation (OT-O-04): a fault in the observation machinery (a handler that throws while starting,
 * scoping or stopping) never fails the work. The work runs unobserved and the fault is logged once per exception
 * class. Exceptions from the work itself propagate unchanged.
 */
public final class MicrometerAgentSpacesInstrumentation implements AgentSpacesInstrumentation {

    private static final System.Logger LOG = System.getLogger(MicrometerAgentSpacesInstrumentation.class.getName());

    private final ObservationRegistry registry;
    private final AgentSpacesObservabilityProperties properties;
    private final SpaceWriteObservationConvention writeConvention;
    private final SpaceProcessObservationConvention processConvention;
    private final Set<String> warned = ConcurrentHashMap.newKeySet();

    /**
     * Creates the instrumentation with the default conventions.
     *
     * @param registry   the registry
     * @param properties the properties
     */
    public MicrometerAgentSpacesInstrumentation(ObservationRegistry registry,
                                                AgentSpacesObservabilityProperties properties) {
        this(registry, properties, null, null);
    }

    /**
     * Creates the instrumentation.
     *
     * @param registry          the registry
     * @param properties        the properties
     * @param writeConvention   a convention replacing the default for writes, or null
     * @param processConvention a convention replacing the default for processing, or null
     */
    public MicrometerAgentSpacesInstrumentation(ObservationRegistry registry,
                                                AgentSpacesObservabilityProperties properties,
                                                SpaceWriteObservationConvention writeConvention,
                                                SpaceProcessObservationConvention processConvention) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.writeConvention = writeConvention;
        this.processConvention = processConvention;
    }

    @Override
    public <C extends Observation.Context, T> T observe(Supplier<C> context, Function<? super C, T> work) {
        if (registry.isNoop()) {
            return work.apply(null);
        }
        C observed;
        Observation observation;
        try {
            observed = context.get();
            observation = create(observed).start();
        } catch (RuntimeException fault) {
            warnOnce("start", fault);
            return work.apply(null);
        }
        Observation.Scope scope = null;
        try {
            scope = observation.openScope();
        } catch (RuntimeException fault) {
            warnOnce("scope", fault);
        }
        try {
            // a predicate that declined leaves a no-op observation: the work proceeds as if unobserved
            return work.apply(observation.isNoop() ? null : observed);
        } catch (RuntimeException | Error failure) {
            Observation failed = observation;
            quietly("error", () -> failed.error(failure));
            throw failure;
        } finally {
            Observation.Scope opened = scope;
            if (opened != null) {
                quietly("scope", opened::close);
            }
            Observation done = observation;
            quietly("stop", done::stop);
        }
    }

    @Override
    public <T> Supplier<T> wrap(Supplier<T> work) {
        Observation current;
        try {
            current = registry.getCurrentObservation();
        } catch (RuntimeException fault) {
            warnOnce("wrap", fault);
            return work;
        }
        if (current == null) {
            return work;
        }
        return () -> {
            Observation.Scope scope = null;
            try {
                scope = current.openScope();
            } catch (RuntimeException fault) {
                warnOnce("scope", fault);
            }
            try {
                return work.get();
            } finally {
                Observation.Scope opened = scope;
                if (opened != null) {
                    quietly("scope", opened::close);
                }
            }
        };
    }

    private Observation create(Observation.Context context) {
        if (context instanceof SpaceWriteContext write) {
            write.carry(properties.isCarryTraceContext());
            return AgentSpacesObservationDocumentation.WRITE.observation(writeConvention,
                    DefaultSpaceWriteObservationConvention.INSTANCE, () -> write, registry);
        }
        if (context instanceof SpaceProcessContext process) {
            return AgentSpacesObservationDocumentation.PROCESS.observation(processConvention,
                    DefaultSpaceProcessObservationConvention.INSTANCE, () -> process, registry);
        }
        String name = context.getName() == null ? "agentspaces.work" : context.getName();
        return Observation.createNotStarted(name, () -> context, registry);
    }

    private void quietly(String phase, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException fault) {
            warnOnce(phase, fault);
        }
    }

    private void warnOnce(String phase, RuntimeException fault) {
        if (warned.add(phase + ":" + fault.getClass().getName())) {
            LOG.log(System.Logger.Level.WARNING, "observation " + phase + " failed; the work runs unobserved"
                    + " (logged once per cause; agentspaces.observability.enabled=false turns observing off)", fault);
        }
    }

    /** @return the registry observed into */
    public ObservationRegistry registry() {
        return registry;
    }

    @Override
    public String toString() {
        return "MicrometerAgentSpacesInstrumentation[" + registry + "]";
    }
}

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
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.beans.factory.ObjectProvider;
import ai.badmonkey.agentspaces.agent.AgentSpaces;
import org.springframework.context.SmartLifecycle;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Binds AgentSpaces observability in Spring Boot (srad/otel.md OT-B-01), after Embabel's observability
 * auto-configuration. With {@code spring-boot-starter-opentelemetry} on the classpath, the observations become
 * OpenTelemetry spans and timers with no application code. {@code agentspaces.observability.enabled=false}
 * defines none of these beans, so every peer keeps the no-op.
 */
@AutoConfiguration
@ConditionalOnClass(name = "io.micrometer.observation.ObservationRegistry")
@ConditionalOnProperty(prefix = "agentspaces.observability", name = "enabled", havingValue = "true",
        matchIfMissing = true)
@EnableConfigurationProperties(AgentSpacesObservabilityProperties.class)
public class AgentSpacesObservabilityAutoConfiguration {

    /**
     * The instrumentation: Micrometer over the application's registry, or the no-op when there is none.
     *
     * @param registry          the application's observation registry
     * @param properties        the properties
     * @param writeConvention   a write convention replacing the default
     * @param processConvention a process convention replacing the default
     * @return the instrumentation
     */
    @Bean
    @ConditionalOnMissingBean
    public AgentSpacesInstrumentation agentSpacesInstrumentation(
            ObjectProvider<ObservationRegistry> registry, AgentSpacesObservabilityProperties properties,
            ObjectProvider<SpaceWriteObservationConvention> writeConvention,
            ObjectProvider<SpaceProcessObservationConvention> processConvention) {
        ObservationRegistry available = registry.getIfAvailable();
        if (available == null) {
            return AgentSpacesInstrumentation.NOOP;
        }
        return new MicrometerAgentSpacesInstrumentation(available, properties, writeConvention.getIfAvailable(),
                processConvention.getIfAvailable());
    }

    /**
     * Hands the instrumentation to the {@code AgentSpaces} facade once every singleton exists, at the earliest
     * lifecycle phase (§10.15 of srad/springai-callback-updates.md: a post-processor on the facade built the
     * observation registry, and a fleet-aware observation handler, while the facade was still being created).
     *
     * @param spaces          the facade
     * @param instrumentation the instrumentation, resolved at the hand-off
     * @return the hand-off
     */
    @Bean
    public SmartLifecycle agentSpacesInstrumentationHandOff(ObjectProvider<AgentSpaces> spaces,
            ObjectProvider<AgentSpacesInstrumentation> instrumentation) {
        return new InstrumentationHandOff(spaces,
                () -> instrumentation.getIfAvailable(() -> AgentSpacesInstrumentation.NOOP));
    }

    /**
     * Applies the trace flags.
     *
     * @param properties the properties
     * @return the predicate
     */
    @Bean
    @ConditionalOnMissingBean
    public AgentSpacesObservationPredicate agentSpacesObservationPredicate(
            AgentSpacesObservabilityProperties properties) {
        return new AgentSpacesObservationPredicate(properties);
    }

    /**
     * Puts MDC keys while a take is processed, when SLF4J is present.
     *
     * @return the handler
     */
    @Bean
    @ConditionalOnClass(name = "org.slf4j.MDC")
    @ConditionalOnProperty(prefix = "agentspaces.observability", name = "mdc-propagation", havingValue = "true",
            matchIfMissing = true)
    public ObservationHandler<SpaceProcessContext> agentSpacesMdcObservationHandler() {
        return new AgentSpacesMdcObservationHandler();
    }
}

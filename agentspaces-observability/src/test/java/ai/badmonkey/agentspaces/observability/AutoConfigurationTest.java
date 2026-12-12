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

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import java.time.InstantSource;

import static org.assertj.core.api.Assertions.assertThat;

/** OT-B-01, OT-Q-AVL-01: the beans' branches, without a Spring context (the IT boots real Spring). */
class AutoConfigurationTest {

    private static <T> ObjectProvider<T> provider(T value) {
        return new ObjectProvider<>() {
            @Override
            public T getObject() {
                return value;
            }

            @Override
            public T getIfAvailable() {
                return value;
            }
        };
    }

    private final AgentSpacesObservabilityAutoConfiguration configuration = new AgentSpacesObservabilityAutoConfiguration();

    @Test
    void noRegistryMeansTheNoOp() {
        assertThat(configuration.agentSpacesInstrumentation(provider(null), AgentSpacesObservabilityProperties.defaults(),
                provider(null), provider(null))).isSameAs(AgentSpacesInstrumentation.NOOP);
    }

    @Test
    void aRegistryMeansMicrometerAndTheHandOffBindsTheFacadeAtTheEarliestPhase() throws Exception {
        AgentSpacesInstrumentation instrumentation = configuration.agentSpacesInstrumentation(
                provider(ObservationRegistry.create()), AgentSpacesObservabilityProperties.defaults(),
                provider(null), provider(null));
        assertThat(instrumentation).isInstanceOf(MicrometerAgentSpacesInstrumentation.class);
        try (AgentSpaces spaces = new AgentSpaces(PeerIdentity.generate(), InstantSource.system())) {
            var handOff = configuration.agentSpacesInstrumentationHandOff(provider(spaces), provider(instrumentation));
            assertThat(spaces.instrumentation()).as("nothing is resolved before the hand-off starts")
                    .isSameAs(AgentSpacesInstrumentation.NOOP);
            assertThat(handOff.getPhase()).isEqualTo(Integer.MIN_VALUE);
            handOff.start();
            assertThat(handOff.isRunning()).isTrue();
            assertThat(spaces.instrumentation()).isSameAs(instrumentation);
        }
        try (AgentSpaces spaces = new AgentSpaces(PeerIdentity.generate(), InstantSource.system())) {
            configuration.agentSpacesInstrumentationHandOff(provider(spaces), provider(null)).start();
            assertThat(spaces.instrumentation()).isSameAs(AgentSpacesInstrumentation.NOOP);
        }
    }

    @Test
    void thePredicateFollowsTheFlags() {
        AgentSpacesObservabilityProperties properties = AgentSpacesObservabilityProperties.defaults();
        AgentSpacesObservationPredicate predicate = configuration.agentSpacesObservationPredicate(properties);
        assertThat(predicate.test("agentspaces.space.write", null)).isTrue();
        properties.setTraceSpaceWrites(false);
        properties.setTraceAgentProcess(false);
        assertThat(predicate.test("agentspaces.space.write", null)).isFalse();
        assertThat(predicate.test("agentspaces.agent.process", null)).isFalse();
        assertThat(predicate.test("http.server.requests", null)).isTrue();
    }
}

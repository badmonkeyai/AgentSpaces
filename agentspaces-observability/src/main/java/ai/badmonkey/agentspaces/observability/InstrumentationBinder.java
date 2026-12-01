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
import org.springframework.beans.factory.config.BeanPostProcessor;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Hands the instrumentation to the {@link AgentSpaces} facade once it is built (srad/otel.md OT-B-01), the Spring
 * idiom for instrumenting a framework object without a proxy. The facade passes it to every group's binder and
 * spaces.
 */
final class InstrumentationBinder implements BeanPostProcessor {

    private final Supplier<AgentSpacesInstrumentation> instrumentation;

    InstrumentationBinder(Supplier<AgentSpacesInstrumentation> instrumentation) {
        this.instrumentation = Objects.requireNonNull(instrumentation, "instrumentation");
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (bean instanceof AgentSpaces spaces) {
            AgentSpacesInstrumentation bound = instrumentation.get();
            if (bound != null && bound != AgentSpacesInstrumentation.NOOP) {
                spaces.instrumentation(bound);
            }
        }
        return bean;
    }
}

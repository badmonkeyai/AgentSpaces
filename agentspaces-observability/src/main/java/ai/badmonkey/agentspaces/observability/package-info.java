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
/**
 * Micrometer Observation instrumentation for AgentSpaces (srad/otel.md), after Embabel's
 * {@code embabel-agent-observability}: {@link ai.badmonkey.agentspaces.observability.MicrometerAgentSpacesInstrumentation}
 * implements the core's {@code AgentSpacesInstrumentation}; the conventions name the observations; a predicate
 * applies the trace flags; an optional handler puts MDC keys; and
 * {@link ai.badmonkey.agentspaces.observability.AgentSpacesObservabilityAutoConfiguration} binds it all in Spring
 * Boot, switched off by {@code agentspaces.observability.enabled=false}. Stability: API.
 */
package ai.badmonkey.agentspaces.observability;

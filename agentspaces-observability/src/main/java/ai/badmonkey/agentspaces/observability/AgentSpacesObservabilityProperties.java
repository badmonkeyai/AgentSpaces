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

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code agentspaces.observability.*} (srad/otel.md §3.4), shaped after Embabel's
 * {@code embabel.agent.platform.observability.*}. {@code enabled} is the master switch: false binds nothing, so
 * every space and binder keeps the no-op.
 */
@ConfigurationProperties(prefix = "agentspaces.observability")
public class AgentSpacesObservabilityProperties {

    /** The master switch; false leaves every peer on the no-op (no observation, no trace tag). */
    private boolean enabled = true;
    /** Observe entry writes ({@code agentspaces.space.write}). */
    private boolean traceSpaceWrites = true;
    /** Observe take processing ({@code agentspaces.agent.process}). */
    private boolean traceAgentProcess = true;
    /** Write W3C trace context into written entries' tags. */
    private boolean carryTraceContext = true;
    /** Put the agent, space and entry id into the SLF4J MDC while a take is processed. */
    private boolean mdcPropagation = true;

    /**
     * The defaults, for hosts without Spring.
     *
     * @return properties with every flag at its default
     */
    public static AgentSpacesObservabilityProperties defaults() {
        return new AgentSpacesObservabilityProperties();
    }

    /** @return the master switch */
    public boolean isEnabled() {
        return enabled;
    }

    /** @param enabled the master switch */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** @return whether writes are observed */
    public boolean isTraceSpaceWrites() {
        return traceSpaceWrites;
    }

    /** @param traceSpaceWrites whether writes are observed */
    public void setTraceSpaceWrites(boolean traceSpaceWrites) {
        this.traceSpaceWrites = traceSpaceWrites;
    }

    /** @return whether take processing is observed */
    public boolean isTraceAgentProcess() {
        return traceAgentProcess;
    }

    /** @param traceAgentProcess whether take processing is observed */
    public void setTraceAgentProcess(boolean traceAgentProcess) {
        this.traceAgentProcess = traceAgentProcess;
    }

    /** @return whether trace context is written into entries */
    public boolean isCarryTraceContext() {
        return carryTraceContext;
    }

    /** @param carryTraceContext whether trace context is written into entries */
    public void setCarryTraceContext(boolean carryTraceContext) {
        this.carryTraceContext = carryTraceContext;
    }

    /** @return whether MDC keys are put */
    public boolean isMdcPropagation() {
        return mdcPropagation;
    }

    /** @param mdcPropagation whether MDC keys are put */
    public void setMdcPropagation(boolean mdcPropagation) {
        this.mdcPropagation = mdcPropagation;
    }
}

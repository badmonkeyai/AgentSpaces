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

import io.micrometer.common.docs.KeyName;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationConvention;
import io.micrometer.observation.docs.ObservationDocumentation;

/**
 * The AgentSpaces observations and their keys (srad/otel.md §3.3). Low-cardinality keys go on the span and the
 * timer; high-cardinality keys go on the span only. No key ever carries an entry's payload.
 */
public enum AgentSpacesObservationDocumentation implements ObservationDocumentation {

    /** One entry write: {@code agentspaces.space.write}, span {@code send {space}}. */
    WRITE {
        @Override
        public String getName() {
            return "agentspaces.space.write";
        }

        @Override
        public Class<? extends ObservationConvention<? extends Observation.Context>> getDefaultConvention() {
            return DefaultSpaceWriteObservationConvention.class;
        }

        @Override
        public KeyName[] getLowCardinalityKeyNames() {
            return new KeyName[] {LowCardinalityKeys.MESSAGING_SYSTEM, LowCardinalityKeys.MESSAGING_OPERATION,
                    LowCardinalityKeys.DESTINATION, LowCardinalityKeys.GROUP, LowCardinalityKeys.ENTRY_TYPE};
        }

        @Override
        public KeyName[] getHighCardinalityKeyNames() {
            return HighCardinalityKeys.values();
        }
    },

    /** One taken entry's processing by an agent: {@code agentspaces.agent.process}, span {@code process {space}}. */
    PROCESS {
        @Override
        public String getName() {
            return "agentspaces.agent.process";
        }

        @Override
        public Class<? extends ObservationConvention<? extends Observation.Context>> getDefaultConvention() {
            return DefaultSpaceProcessObservationConvention.class;
        }

        @Override
        public KeyName[] getLowCardinalityKeyNames() {
            return LowCardinalityKeys.values();
        }

        @Override
        public KeyName[] getHighCardinalityKeyNames() {
            return HighCardinalityKeys.values();
        }
    };

    /** Keys on the span and the timer. */
    public enum LowCardinalityKeys implements KeyName {
        /** Always {@code agentspaces} (OTel messaging conventions). */
        MESSAGING_SYSTEM("messaging.system"),
        /** {@code send} or {@code process}. */
        MESSAGING_OPERATION("messaging.operation.type"),
        /** The space name. */
        DESTINATION("messaging.destination.name"),
        /** The group id. */
        GROUP("agentspaces.group"),
        /** The entry's schema name. */
        ENTRY_TYPE("agentspaces.entry.type"),
        /** The processing agent's local name (process only). */
        AGENT("agentspaces.agent.name"),
        /** {@code ok} or {@code error} (process only). */
        OUTCOME("agentspaces.outcome");

        private final String key;

        LowCardinalityKeys(String key) {
            this.key = key;
        }

        @Override
        public String asString() {
            return key;
        }
    }

    /** Keys on the span only. */
    public enum HighCardinalityKeys implements KeyName {
        /** The entry id. */
        ENTRY_ID("agentspaces.entry.id"),
        /** The entry's {@code correlationId} tag, when it has one. */
        CORRELATION_KEY("agentspaces.correlation.key");

        private final String key;

        HighCardinalityKeys(String key) {
            this.key = key;
        }

        @Override
        public String asString() {
            return key;
        }
    }
}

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
package ai.badmonkey.agentspaces.it.policy;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * srad/otel.md OT-I-05: the core instruments itself through {@code AgentSpacesInstrumentation} and Micrometer's
 * Observation API only. Tracing and OpenTelemetry belong to the host and to {@code agentspaces-observability}.
 */
class ObservabilityPolicyTest {

    @Test
    void coreMainCodeNeverReachesForTracingOrOpenTelemetry() {
        JavaClasses core = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("ai.badmonkey.agentspaces");
        noClasses().that().resideOutsideOfPackage("ai.badmonkey.agentspaces.observability..")
                .should().dependOnClassesThat().resideInAnyPackage("io.micrometer.tracing..", "io.opentelemetry..")
                .because("the core calls AgentSpacesInstrumentation; the host's SDK does the tracing (srad/otel.md OT-I-05)")
                .check(core);
    }
}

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

import com.tngtech.archunit.ArchConfiguration;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.ToolProvider;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/otel.md OT-I-05: the core instruments itself through {@code AgentSpacesInstrumentation} and Micrometer's
 * Observation API only. Tracing and OpenTelemetry belong to the host and to {@code agentspaces-observability}.
 */
class ObservabilityPolicyTest {

    static final ArchRule NO_TRACING = noClasses().that().resideOutsideOfPackage("ai.badmonkey.agentspaces.observability..")
            .should().dependOnClassesThat().resideInAnyPackage("io.micrometer.tracing..", "io.opentelemetry..")
            .because("the core calls AgentSpacesInstrumentation; the host's SDK does the tracing (srad/otel.md OT-I-05)");

    @Test
    void coreMainCodeNeverReachesForTracingOrOpenTelemetry() {
        JavaClasses core = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("ai.badmonkey.agentspaces");
        NO_TRACING.check(core);
    }

    @TempDir
    Path probes;

    /**
     * The rule refuses a core class that holds an OpenTelemetry or a Micrometer tracing type, and lets the observability
     * module hold one (regression 2026-12-23, "ArchUnit on JDK 27: every rule proven"). The probes are compiled for Java
     * 21 against stand-in types and imported with the JDK left as stubs, as ArchUnit 1.4.1 leaves it on JDK 27.
     */
    @Test
    void theRuleCatchesACoreClassThatReachesForTracing() throws IOException {
        Map<String, String> tracers = Map.of("io.opentelemetry.api.trace.Tracer", "public interface Tracer {}",
                "io.micrometer.tracing.Tracer", "public interface Tracer {}");
        assertThat(NO_TRACING.evaluate(compiled(tracers, "ai.badmonkey.agentspaces.peering.Traced",
                "public final class Traced { io.opentelemetry.api.trace.Tracer tracer; }")).hasViolation()).as("OpenTelemetry").isTrue();
        assertThat(NO_TRACING.evaluate(compiled(tracers, "ai.badmonkey.agentspaces.space.Traced",
                "public final class Traced { io.micrometer.tracing.Tracer tracer; }")).hasViolation()).as("Micrometer tracing").isTrue();
        assertThat(NO_TRACING.evaluate(compiled(tracers, "ai.badmonkey.agentspaces.observability.Traced",
                "public final class Traced { io.opentelemetry.api.trace.Tracer tracer; }")).hasViolation()).as("the observability module").isFalse();
    }

    private JavaClasses compiled(Map<String, String> stubs, String className, String source) throws IOException {
        Map<String, String> sources = new java.util.HashMap<>(stubs);
        sources.put(className, source);
        Path root = Files.createTempDirectory(probes, "probe");
        Path out = Files.createDirectories(root.resolve("out"));
        List<String> args = new ArrayList<>(List.of("--release", "21", "-cp", System.getProperty("java.class.path"), "-d", out.toString()));
        for (Map.Entry<String, String> s : sources.entrySet()) {
            Path file = root.resolve("src").resolve(s.getKey().replace('.', '/') + ".java");
            Files.createDirectories(file.getParent());
            args.add(Files.writeString(file, "package " + s.getKey().substring(0, s.getKey().lastIndexOf('.')) + ";\n"
                    + s.getValue() + "\n").toString());
        }
        assertThat(ToolProvider.getSystemJavaCompiler().run(null, null, null, args.toArray(String[]::new))).as("javac").isZero();
        // the stand-in tracers are imported too; they depend on nothing, so only the probe class can break the rule
        return ArchConfiguration.withThreadLocalScope(config -> {
            config.setResolveMissingDependenciesFromClassPath(false);
            return new ClassFileImporter().importPath(out);
        });
    }
}

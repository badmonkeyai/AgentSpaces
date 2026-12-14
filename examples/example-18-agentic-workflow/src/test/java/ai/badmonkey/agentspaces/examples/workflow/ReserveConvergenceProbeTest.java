/* Copyright 2026 Bad Monkey, Inc. Licensed under the Apache License, Version 2.0. */
package ai.badmonkey.agentspaces.examples.workflow;

import org.junit.jupiter.api.Test;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.assertThat;

class ReserveConvergenceProbeTest {
    @Test
    void convergenceBeforeStageEightIsRetainedInsteadOfBecomingAnImmediateWait() {
        AtomicLong nanos = new AtomicLong();
        AtomicReference<OptionalDouble> estimate = new AtomicReference<>(OptionalDouble.empty());
        var probe = new ReserveConvergenceProbe(Set.of("a", "b"), 10, nanos::get, estimate::get);
        probe.input("a", 2);
        estimate.set(OptionalDouble.of(10));
        probe.sample();
        assertThat(probe.elapsed()).as("an early matching plateau lacks the final input").isEmpty();
        nanos.set(100);
        probe.input("b", 18);
        estimate.set(OptionalDouble.of(14));
        probe.sample();
        assertThat(probe.elapsed()).isEmpty();
        nanos.set(300);
        estimate.set(OptionalDouble.of(10));
        probe.sample();
        nanos.set(10_000); // stage 8 is reached much later
        probe.sample();
        assertThat(probe.elapsed().orElseThrow().toNanos()).isEqualTo(200);
        probe.input("b", 18); // replicated duplicate is not a new input
        probe.input("unrelated", 999);
        assertThat(probe.elapsed().orElseThrow().toNanos()).isEqualTo(200);
    }

    @Test
    void anInputChangedWhileTheEstimateIsReadCannotCompleteTheOldWindow() {
        AtomicLong nanos = new AtomicLong(100);
        AtomicReference<ReserveConvergenceProbe> holder = new AtomicReference<>();
        var probe = new ReserveConvergenceProbe(Set.of("a"), 10, nanos::get, () -> {
            holder.get().input("a", 20);
            return OptionalDouble.of(10);
        });
        holder.set(probe);
        probe.input("a", 10);
        nanos.set(200);
        probe.sample();
        assertThat(probe.elapsed()).isEmpty();
        nanos.set(500);
        probe.sample();
        assertThat(probe.elapsed().orElseThrow().toNanos()).isEqualTo(300);
    }
}

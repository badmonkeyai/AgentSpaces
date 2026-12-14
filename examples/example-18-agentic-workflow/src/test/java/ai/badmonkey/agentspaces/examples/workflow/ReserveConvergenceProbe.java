/* Copyright 2026 Bad Monkey, Inc. Licensed under the Apache License, Version 2.0. */
package ai.badmonkey.agentspaces.examples.workflow;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Test observation from the last required priced input seen at peer-c, independent of stage-8 arrival. */
final class ReserveConvergenceProbe implements AutoCloseable {
    private final Set<String> expectedInputs;
    private final double expected;
    private final LongSupplier nanos;
    private final Supplier<OptionalDouble> estimate;
    private final Map<String, Double> inputs = new HashMap<>();
    private long revision;
    private long lastInput;
    private Duration elapsed;
    private volatile Throwable failure;
    private Thread worker;

    ReserveConvergenceProbe(Set<String> expectedInputs, double expected, LongSupplier nanos,
                            Supplier<OptionalDouble> estimate) {
        this.expectedInputs = Set.copyOf(expectedInputs);
        this.expected = expected;
        this.nanos = nanos;
        this.estimate = estimate;
    }

    synchronized void input(String id, double value) {
        if (!expectedInputs.contains(id) || java.util.Objects.equals(inputs.get(id), value)) {
            return; // duplicate writes/reactions do not restart the timing
        }
        inputs.put(id, value);
        lastInput = nanos.getAsLong();
        revision++;
        elapsed = null;
    }

    void sample() {
        long version;
        synchronized (this) {
            if (elapsed != null || !inputs.keySet().containsAll(expectedInputs)) {
                return;
            }
            version = revision;
        }
        OptionalDouble value = estimate.get(); // no external calls under the input listener's lock
        long now = nanos.getAsLong();
        synchronized (this) {
            if (version == revision && elapsed == null && value.isPresent()
                    && Math.abs(value.getAsDouble() - expected) < Math.abs(expected) * 0.02) {
                elapsed = Duration.ofNanos(now - lastInput);
            }
        }
    }

    synchronized Optional<Duration> elapsed() {
        if (failure != null) {
            throw new IllegalStateException("reserve convergence observer failed", failure);
        }
        return Optional.ofNullable(elapsed);
    }

    void start() {
        worker = Thread.ofVirtual().name("reserve-convergence-probe").start(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    sample();
                    Thread.sleep(200);
                }
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException | Error e) {
                failure = e;
            }
        });
    }

    @Override
    public void close() throws InterruptedException {
        if (worker != null) {
            worker.interrupt();
            worker.join(); // the enclosing workflow test owns the generous overall timeout
        }
    }
}

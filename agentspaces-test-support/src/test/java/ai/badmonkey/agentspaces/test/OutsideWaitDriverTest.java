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
package ai.badmonkey.agentspaces.test;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The driver never moves the time past the instant that released its owner (srad/agentspaces-event-loop.md
 * EL-Q-TST-03). A released owner stays marked as waiting until its thread runs again, which under load comes many steps
 * later; before, every one of those steps advanced the fleet, so work due after the release (a fetch's failure, a retry)
 * ran before the owner looked, and {@code InlineDeltaTest} counted a late head twice in a loaded core gate (2026-12-17).
 * Here the owner is held from running by the monitor its wait must take back, so the steps are counted, not timed.
 */
@Timeout(30)
class OutsideWaitDriverTest {

    private static final Duration STEP = Duration.ofMillis(10);

    @Test
    void aNotifiedOwnerThatHasNotRunYetStopsTheTimeWhereItsWaitEnded() throws Exception {
        VirtualTime time = VirtualTime.create();
        Object monitor = new Object();
        Semaphore steps = new Semaphore(0);
        AtomicReference<OutsideWaitDriver> driver = new AtomicReference<>();
        CompletableFuture<Boolean> notified = new CompletableFuture<>();
        Thread owner = Thread.ofPlatform().name("outside-owner").start(() -> {
            try (OutsideWaitDriver mine = OutsideWaitDriver.forCurrentThread(time, () -> {
                if (driver.get().ownerWaiting()) {
                    time.advance(STEP);
                }
                steps.release();
            })) {
                driver.set(mine);
                synchronized (monitor) {
                    notified.complete(time.waitOn(monitor, time.monoNanos() + Duration.ofHours(1).toNanos()));
                }
            } catch (Throwable t) {
                notified.completeExceptionally(t);
            }
        });

        // the driver moves the time for the owner, a step at a time, once it is parked in its wait
        long startedAt = time.monoNanos();
        while (time.monoNanos() == startedAt) {
            steps.acquire();
        }

        long released;
        long after;
        synchronized (monitor) {
            monitor.notifyAll(); // the wait ends here; the owner cannot run until this block lets the monitor go
            steps.drainPermits();
            steps.acquire(); // a step under way when the notify came ends
            released = time.monoNanos();
            steps.acquire(5); // five more steps while the owner is still marked as waiting
            after = time.monoNanos();
            assertThat(time.waitingOutside(owner)).as("still marked: its thread has not run since the notify").isTrue();
            assertThat(owner.getState()).isEqualTo(Thread.State.BLOCKED);
        }
        assertThat(notified.get(10, TimeUnit.SECONDS)).as("ended by the notify, not its deadline").isTrue();
        owner.join();
        assertThat(Duration.ofNanos(after - released)).as("no step moved the time after the notify released the owner")
                .isEqualTo(Duration.ZERO);
    }

    @Test
    void aWaitEndedByItsDeadlineReturnsAtTheDeadlineAndIsNoLongerMarked() throws Exception {
        VirtualTime time = VirtualTime.create();
        Object monitor = new Object();
        AtomicReference<OutsideWaitDriver> driver = new AtomicReference<>();
        CompletableFuture<long[]> outcome = new CompletableFuture<>();
        Thread owner = Thread.ofPlatform().name("outside-deadline").start(() -> {
            try (OutsideWaitDriver mine = OutsideWaitDriver.forCurrentThread(time, () -> {
                if (driver.get().ownerWaiting()) {
                    time.advance(STEP);
                }
            })) {
                driver.set(mine);
                long start = time.monoNanos();
                boolean notified;
                synchronized (monitor) {
                    notified = time.waitOn(monitor, start + Duration.ofMillis(100).toNanos());
                }
                outcome.complete(new long[]{notified ? 1 : 0, time.monoNanos() - start});
            } catch (Throwable t) {
                outcome.completeExceptionally(t);
            }
        });
        long[] result = outcome.get(10, TimeUnit.SECONDS);
        owner.join();
        assertThat(result[0]).as("ended by its deadline").isZero();
        // the tenth step ends on the deadline itself; no step runs after the deadline released the owner
        assertThat(Duration.ofNanos(result[1])).isEqualTo(Duration.ofMillis(100));
        assertThat(time.waitingOutside(owner)).isFalse();
    }
}

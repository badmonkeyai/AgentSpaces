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

package ai.badmonkey.agentspaces.pdt.store;

import ai.badmonkey.agentspaces.content.tree.Cids;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A thread interrupted inside a store read or write fails, and the store stays usable for every other thread (found by
 * the full core gate of 2026-12-16: example 33 failed with {@code ClosedChannelException}). A {@code FileChannel} is
 * interruptible: an interrupted reader closes it for everyone, and a pack's channel is shared. The test is
 * deterministic: a thread whose interrupt status is set closes an interruptible channel on its first read or write.
 */
class PackNodeStoreInterruptTest {

    private static String put(PackNodeStore store, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        String cid = Cids.of(bytes, Cids.RAW);
        store.put(cid, bytes, 1);
        return cid;
    }

    /** Runs {@code work} on a thread whose interrupt status is set, and returns what it threw. */
    private static Throwable interrupted(Runnable work) throws InterruptedException {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean stillInterrupted = new AtomicBoolean();
        Thread t = Thread.ofPlatform().start(() -> {
            Thread.currentThread().interrupt();
            try {
                work.run();
            } catch (Throwable e) {
                thrown.set(e);
            }
            stillInterrupted.set(Thread.currentThread().isInterrupted());
        });
        t.join();
        assertThat(stillInterrupted).as("the interrupted thread keeps its interrupt").isTrue();
        return thrown.get();
    }

    @Test
    void aReaderInterruptedInsideAReadDoesNotCloseTheStoreForOthers(@TempDir Path dir) throws Exception {
        try (PackNodeStore store = PackNodeStore.open(dir)) {
            String a = put(store, "node a");
            String b = put(store, "node b");

            Throwable failed = interrupted(() -> store.get(a, 2));
            assertThat(failed).as("the interrupted reader itself stops").isInstanceOf(UncheckedIOException.class)
                    .hasCauseInstanceOf(ClosedByInterruptException.class);

            assertThat(store.get(b, 3)).as("another reader, after the interrupt").map(String::new).contains("node b");
            assertThat(store.get(a, 4)).map(String::new).contains("node a");
            String c = put(store, "node c");
            assertThat(store.get(c, 5)).as("a write and a read after it").map(String::new).contains("node c");
        }
    }

    @Test
    void aWriterInterruptedInsideAWriteLeavesTheStoreWhole(@TempDir Path dir) throws Exception {
        try (PackNodeStore store = PackNodeStore.open(dir)) {
            String a = put(store, "node a");

            Throwable failed = interrupted(() -> put(store, "node lost"));
            assertThat(failed).as("the interrupted writer itself stops").isInstanceOf(UncheckedIOException.class)
                    .hasCauseInstanceOf(ClosedByInterruptException.class);

            String b = put(store, "node b");
            assertThat(store.get(a, 2)).map(String::new).contains("node a");
            assertThat(store.get(b, 3)).as("the next write lands where the failed one did not").map(String::new)
                    .contains("node b");
        }
        // and the store opens again with both nodes, and without the one whose write failed
        try (PackNodeStore reopened = PackNodeStore.open(dir)) {
            assertThat(reopened.cids()).hasSize(2);
        }
    }

    @Test
    void aClosedStoreStillRefusesReads(@TempDir Path dir) throws IOException {
        PackNodeStore store = PackNodeStore.open(dir);
        String a = put(store, "node a");
        store.close();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> store.get(a, 1))
                .as("reopening a channel is for an open store only").isInstanceOf(IllegalStateException.class);
    }
}

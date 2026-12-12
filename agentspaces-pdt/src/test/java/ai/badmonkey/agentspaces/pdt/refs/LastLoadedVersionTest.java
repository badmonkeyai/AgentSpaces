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
package ai.badmonkey.agentspaces.pdt.refs;

import ai.badmonkey.agentspaces.agent.pdt.PRef;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.pdt.NodeStore;
import ai.badmonkey.agentspaces.pdt.values.PMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A reader whose newer versions are still loading (example 33, 2026-12-11; the Python and Ruby readers first). The
 * writer superseded and then cancelled the version this reader held, and the one live head left is still loading, so
 * the reader used to answer no heads and deref the empty value. A read now answers the last heads it found loaded (or
 * the latest version it holds) until a newer one loads. The newer version here is one whose nodes no member serves,
 * so its fetch stays unfinished until the test lands the nodes in the reader's store; nothing sleeps.
 */
class LastLoadedVersionTest {

    private static final String NAME = "facts";
    private static final Duration LEASE = Duration.ofMinutes(10);

    private final RefFleet fleet = new RefFleet();

    @AfterEach
    void tearDown() {
        fleet.close();
    }

    private static PMap<String, String> grow(PMap<String, String> base, int bytes, long seed) {
        Random random = new Random(seed);
        PMap<String, String> out = base;
        for (int i = 0; i * 120 < bytes; i++) {
            out = out.assoc("k-" + seed + "-" + i, RefFleet.value(100, random));
        }
        return out;
    }

    private static RefFleet.Spec quick() {
        return RefFleet.Spec.defaults().pdt(b -> b.loadTimeout(Duration.ofMillis(300)));
    }

    /** Writes a head on the writer by hand, with every node of the value inline, and keeps its handle. */
    private static EntryHandle writeInline(RefFleet.Peer writer, PMap<String, String> value, long seq) {
        List<byte[]> nodes = new ArrayList<>();
        for (String cid : writer.store().reachable(value.root())) {
            nodes.add(writer.store().get(cid).orElseThrow());
        }
        PRef head = new PRef(PRef.VERSION, NAME, PRef.KIND_MAP, value.root(), List.of(), seq, value.count(), nodes,
                PRef.MODE_MULTI, PRef.SEALING_NONE, null, null);
        return writer.refSpace().write(head, Lease.of(LEASE), head.tags());
    }

    /** Writes a head for a version only the detached store holds: no member serves it, so its fetch never finishes. */
    private static void writeUnserved(RefFleet.Peer writer, PMap<String, String> value, String base, long seq) {
        PRef head = new PRef(PRef.VERSION, NAME, PRef.KIND_MAP, value.root(), base == null ? List.of() : List.of(base),
                seq, value.count(), null, PRef.MODE_MULTI, PRef.SEALING_NONE, null, null);
        writer.refSpace().write(head, Lease.of(LEASE), head.tags());
    }

    /** The test lands a slow fetch: the newer version's nodes reach the reader's store. */
    private static void land(NodeStore from, RefFleet.Peer reader, String root) {
        for (String cid : from.reachable(root)) {
            reader.store().putVerified(cid, from.get(cid).orElseThrow());
        }
    }

    @Test
    void aReadAnswersTheLastLoadedVersionWhileEveryLiveHeadIsStillLoading() throws Exception {
        RefFleet.Peer w = fleet.newPeer("w", 470, quick());
        RefFleet.Peer r = fleet.newPeer("r", 471, quick(), "w");
        fleet.settle(6);
        Ref<PMap<String, String>> onR = r.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        PMap<String, String> v1 = PMap.empty(w.store(), RefFleet.STR, RefFleet.STR).assoc("alpha", "1");
        EntryHandle h1 = writeInline(w, v1, 1);
        assertThat(fleet.runUntil(Duration.ofSeconds(10), () -> onR.heads().roots().equals(List.of(v1.root()))))
                .as("the reader loaded v1 from its inline delta").isTrue();
        assertThat(fleet.call(Duration.ofSeconds(10), onR::deref).value().root()).isEqualTo(v1.root());

        // v2 supersedes v1 and loads slowly; the writer cancels v1, so the one live head is still loading
        NodeStore detached = NodeStore.inMemory();
        PMap<String, String> v2 = grow(PMap.empty(detached, RefFleet.STR, RefFleet.STR), 150_000, 1);
        writeUnserved(w, v2, v1.root(), 2);
        h1.cancel();
        assertThat(fleet.runUntil(Duration.ofSeconds(10), () -> RefFleet.headEntries(r, NAME).stream()
                .map(e -> e.value().root()).toList().equals(List.of(v2.root())))).as("only v2 is live at the reader").isTrue();
        assertThat(r.store().complete(v2.root())).isFalse();

        // the defect: no heads, and the empty value
        assertThat(onR.heads().roots()).as("the last loaded heads").containsExactly(v1.root());
        PMap<String, String> read = fleet.call(Duration.ofSeconds(10), onR::deref).value();
        assertThat(read.root()).as("the last loaded version, not the empty map").isEqualTo(v1.root());
        assertThat(read.get("alpha")).contains("1");
        assertThat(r.pdt().refs().headsLate().total()).as("v2 still counts late").isPositive();
        assertThat(fleet.call(Duration.ofSeconds(10), onR::deref).value().root()).as("a second read too").isEqualTo(v1.root());

        // the fetch lands: the newer version is the read's at once
        land(detached, r, v2.root());
        assertThat(onR.heads().roots()).containsExactly(v2.root());
        assertThat(fleet.call(Duration.ofSeconds(10), onR::deref).value().root()).isEqualTo(v2.root());
    }

    @Test
    void aReaderThatNeverLoadedAVersionStillReadsTheEmptyValue() throws Exception {
        RefFleet.Peer w = fleet.newPeer("w", 472, quick());
        RefFleet.Peer r = fleet.newPeer("r", 473, quick(), "w");
        fleet.settle(6);
        Ref<PMap<String, String>> onR = r.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        PMap<String, String> v1 = grow(PMap.empty(NodeStore.inMemory(), RefFleet.STR, RefFleet.STR), 150_000, 2);
        writeUnserved(w, v1, null, 1);
        assertThat(fleet.runUntil(Duration.ofSeconds(10), () -> RefFleet.headEntries(r, NAME).size() == 1)).isTrue();
        assertThat(onR.heads().isEmpty()).isTrue();
        PMap<String, String> read = fleet.call(Duration.ofSeconds(10), onR::deref).value();
        assertThat(read.root()).isEqualTo(PMap.empty(NodeStore.inMemory(), RefFleet.STR, RefFleet.STR).root());
    }

    @Test
    void aSwapWhileTheNewerVersionLoadsContinuesFromTheLastLoadedVersionNotTheEmptyValue() throws Exception {
        RefFleet.Peer w = fleet.newPeer("w", 474, quick());
        RefFleet.Peer r = fleet.newPeer("r", 475, quick(), "w");
        fleet.settle(6);
        Ref<PMap<String, String>> onR = r.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        PMap<String, String> v1 = PMap.empty(w.store(), RefFleet.STR, RefFleet.STR).assoc("alpha", "1");
        EntryHandle h1 = writeInline(w, v1, 1);
        assertThat(fleet.runUntil(Duration.ofSeconds(10), () -> onR.heads().roots().equals(List.of(v1.root())))).isTrue();
        NodeStore detached = NodeStore.inMemory();
        PMap<String, String> v2 = grow(PMap.empty(detached, RefFleet.STR, RefFleet.STR).assoc("alpha", "1"), 150_000, 3);
        writeUnserved(w, v2, v1.root(), 2);
        h1.cancel();
        assertThat(fleet.runUntil(Duration.ofSeconds(10), () -> RefFleet.headEntries(r, NAME).size() == 1)).isTrue();

        PMap<String, String> mine = fleet.call(Duration.ofSeconds(10), () -> onR.swap(m -> m.assoc("beta", "2"))).value();
        assertThat(mine.get("alpha")).as("the swap read v1, not the empty map").contains("1");
        assertThat(mine.get("beta")).contains("2");
        PRef written = RefFleet.headEntries(r, NAME).stream().map(e -> e.value())
                .filter(h -> h.root().equals(mine.root())).findFirst().orElseThrow();
        assertThat(written.base()).containsExactly(v1.root());
        assertThat(written.seq()).isEqualTo(2);

        // once v2 lands the reader merges the fork against v1 and keeps every key of both
        land(detached, r, v2.root());
        PMap<String, String> merged = fleet.call(Duration.ofSeconds(10), onR::deref).value();
        assertThat(merged.get("alpha")).contains("1");
        assertThat(merged.get("beta")).contains("2");
        assertThat(merged.count()).isEqualTo(v2.count() + 1);
        assertThat(onR.heads().roots()).containsExactlyInAnyOrder(v2.root(), mine.root());
    }
}

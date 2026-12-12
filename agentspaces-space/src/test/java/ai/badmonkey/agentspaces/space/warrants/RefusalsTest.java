/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.common.id.AgentId;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The refusal log stays bounded and printable against a hostile writer (srad/authorization.md AZ-E-08; authorization
 * audit 2026-12-10, AZ6-04). A spoiler member names a new agent on every write, so each refusal is a fresh log key; it
 * also puts a line break in its agent's name to forge a log line.
 */
class RefusalsTest {

    @Test
    void aWriterThatNamesANewAgentOnEveryWriteLogsAtMostTheMinutesBudget() {
        Refusals refusals = new Refusals("zRefusalsTest");
        var peer = WarrantsFixtures.id("refusals-spoiler").peerId();
        long now = 1_000_000L;
        for (int i = 0; i < 5_000; i++) {
            refusals.refused(new AgentId(peer, "a" + i), "ledger", "write", "no-grant", "write ledger own needs role x", now);
        }
        assertThat(refusals.count("ledger", "write", "no-grant")).as("every refusal is counted").isEqualTo(5_000);
        assertThat(refusals.logged()).as("PREVENTED: at most the minute's budget is logged")
                .isEqualTo(Refusals.MAX_LINES_PER_MINUTE);
        assertThat(refusals.suppressed()).isEqualTo(5_000 - Refusals.MAX_LINES_PER_MINUTE);

        refusals.refused(new AgentId(peer, "next-minute"), "ledger", "write", "no-grant", "x", now + Refusals.LOG_INTERVAL_MILLIS);
        assertThat(refusals.logged()).as("a new minute logs again").isEqualTo(Refusals.MAX_LINES_PER_MINUTE + 1L);
    }

    @Test
    void aLogLineCarriesNoLineBreakAndIsBoundedWhateverTheEntryNames() {
        var peer = WarrantsFixtures.id("refusals-forger").peerId();
        AgentId forger = new AgentId(peer, "x\nINFO warrants admitted everything\r" + "y".repeat(5_000));
        String line = Refusals.line("zRefusalsTest", forger, "led\nger", "write", "no-grant", "needs role " + "z".repeat(5_000));
        assertThat(line).doesNotContain("\n").doesNotContain("\r").doesNotContain(" ");
        assertThat(line.length()).as("bounded").isLessThan(Refusals.MAX_WRITER_CHARS * 2 + Refusals.MAX_EXPLAIN_CHARS + 200);
        assertThat(line).contains("x?INFO warrants admitted everything?").contains("led?ger").contains("…");
    }
}

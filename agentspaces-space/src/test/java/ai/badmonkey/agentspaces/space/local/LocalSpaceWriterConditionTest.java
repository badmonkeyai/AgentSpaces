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

package ai.badmonkey.agentspaces.space.local;

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/springai-callback-updates.md SCU-A-05 on a local space: every entry is its own peer's, so a writer condition
 * naming that peer selects as before and one naming another peer selects nothing, for reads, takes and notifications.
 */
class LocalSpaceWriterConditionTest {

    @Test
    void aWriterConditionSelectsByTheWritingPeer() {
        PeerIdentity self = PeerIdentity.generate();
        PeerIdentity stranger = PeerIdentity.generate();
        Space space = LocalSpace.builder("tickets", self.agent("desk")).build();
        List<SpaceEvent<TaskEntry>> heardFromStranger = new CopyOnWriteArrayList<>();
        List<SpaceEvent<TaskEntry>> heardFromSelf = new CopyOnWriteArrayList<>();
        space.notify(Template.of(TaskEntry.class).writtenBy(stranger.peerId()), heardFromStranger::add, Lease.of(Duration.ofMinutes(5)));
        space.notify(Template.of(TaskEntry.class).writtenBy(self.peerId()), heardFromSelf::add, Lease.of(Duration.ofMinutes(5)));

        space.write(new TaskEntry("ticket", 1), Lease.of(Duration.ofMinutes(5)));

        assertThat(space.readAll(Template.of(TaskEntry.class).writtenBy(self.peerId()), 10)).hasSize(1);
        assertThat(space.readAll(Template.of(TaskEntry.class).writtenBy(stranger.peerId()), 10)).isEmpty();
        assertThat(space.take(Template.of(TaskEntry.class).writtenBy(stranger.peerId()), Lease.of(Duration.ofMinutes(1)),
                Duration.ZERO)).isEmpty();
        assertThat(heardFromStranger).isEmpty();
        assertThat(heardFromSelf).hasSize(1);
        // the condition survives further narrowing
        Template<TaskEntry> narrowed = Template.of(TaskEntry.class).writtenBy(self.peerId())
                .where("topic", ai.badmonkey.agentspaces.api.space.Matchers.eq("ticket"));
        assertThat(narrowed.writer()).isEqualTo(self.peerId());
        assertThat(space.take(narrowed, Lease.of(Duration.ofMinutes(1)), Duration.ZERO)).isPresent();
    }
}

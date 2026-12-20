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
package ai.badmonkey.agentspaces.peering.transport;

import ai.badmonkey.agentspaces.api.spi.Transport;
import ai.badmonkey.agentspaces.api.spi.TransportConnection;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A link that finishes sending before it closes (TransportConnection#finishSending, srad/agentspaces-gradle.md §10.4,
 * gap E, 2026-12-18): the far end reads every frame, the last one included, while it is still sending to this end,
 * and closes; this end is told of that close. A close made at once with the far end's frames unread here resets the
 * connection, and the kernel discards what this end had not yet transmitted.
 */
class LinkFinishTest {

    private static final int RUNS = 20;
    /** Larger than the loopback socket buffers, so part of it is still in this end's kernel when the send returns. */
    private static final int LAST_FRAME_BYTES = 4 * 1024 * 1024;

    @Test
    @Timeout(120)
    void aTcpLinkThatFinishesSendingDeliversItsLastFrameWhileTheFarEndStillSends() throws Exception {
        assertLastFrameArrives(new TcpTransport(), new TcpTransport());
    }

    @Test
    @Timeout(120)
    void aTlsLinkThatFinishesSendingDeliversItsLastFrameWhileTheFarEndStillSends() throws Exception {
        assertLastFrameArrives(new TlsTcpTransport(PeerIdentity.generate()), new TlsTcpTransport(PeerIdentity.generate()));
    }

    private void assertLastFrameArrives(Transport listening, Transport dialing) throws Exception {
        List<String> missed = new ArrayList<>();
        List<Long> toldMillis = new ArrayList<>();
        int atOnceLost = 0;
        for (int run = 0; run < RUNS; run++) {
            Outcome finished = oneRun(listening, dialing, true);
            if (!finished.arrived()) {
                missed.add("run " + run);
            }
            toldMillis.add(finished.toldMillis());
            if (!oneRun(listening, dialing, false).arrived()) {
                atOnceLost++;
            }
        }
        System.out.printf("link-finish %s: finished lost %d of %d (far end's close told after %s ms); "
                + "closed at once lost %d of %d%n", listening.scheme(), missed.size(), RUNS, toldMillis, atOnceLost, RUNS);
        assertThat(missed).as("every last frame arrived when the link finished sending first").isEmpty();
        assertThat(toldMillis).as("the far end's close was told within the bound").allMatch(ms -> ms >= 0 && ms < 2_000);
    }

    private record Outcome(boolean arrived, long toldMillis) {
    }

    private Outcome oneRun(Transport listening, Transport dialing, boolean finish) throws Exception {
        int port = ai.badmonkey.agentspaces.test.Ports.free();
        BlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        AtomicBoolean flooding = new AtomicBoolean(true);
        try (AutoCloseable listener = listening.listen("127.0.0.1:" + port, far -> {
            far.onReceive(frame -> received.add(frame.length));
            // The far end keeps sending, so this end always has its frames unread when it closes.
            Thread.ofVirtual().start(() -> {
                byte[] chunk = new byte[16 * 1024];
                while (flooding.get()) {
                    try {
                        far.send(chunk);
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        })) {
            TransportConnection near = dialing.dial("127.0.0.1:" + port);
            CountDownLatch told = new CountDownLatch(1);
            near.onClose(told::countDown);
            near.onReceive(frame -> { });
            near.send(new byte[16]);
            assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo(16);
            near.send(new byte[LAST_FRAME_BYTES]);
            long toldMillis = -1;
            if (finish) {
                long start = System.nanoTime();
                assertThat(near.finishSending()).as("TCP and TLS half-close").isTrue();
                if (told.await(2, TimeUnit.SECONDS)) {
                    toldMillis = (System.nanoTime() - start) / 1_000_000;
                }
            }
            near.close();
            Integer last = received.poll(3, TimeUnit.SECONDS);
            flooding.set(false);
            return new Outcome(last != null && last == LAST_FRAME_BYTES, toldMillis);
        }
    }
}

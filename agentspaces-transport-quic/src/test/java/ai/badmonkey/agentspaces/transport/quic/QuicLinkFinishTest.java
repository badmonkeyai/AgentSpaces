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
package ai.badmonkey.agentspaces.transport.quic;

import ai.badmonkey.agentspaces.api.spi.TransportConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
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
 * A QUIC link that finishes sending before it closes (TransportConnection#finishSending, srad/agentspaces-gradle.md
 * §10.4, gap E, 2026-12-18): a FIN on the stream after the last frame; the far end reads every frame while it is still
 * sending to this end, and closes; this end is told of that close. A close made at once sends CONNECTION_CLOSE.
 */
class QuicLinkFinishTest {

    private static final int RUNS = 10;
    private static final int LAST_FRAME_BYTES = 4 * 1024 * 1024;

    @BeforeAll
    static void requireNative() {
        QuicNative.assumeAvailable();
    }

    private final QuicTransport transport = new QuicTransport();

    @AfterEach
    void tearDown() {
        transport.close();
    }

    @Test
    @Timeout(180)
    void aQuicLinkThatFinishesSendingDeliversItsLastFrameWhileTheFarEndStillSends() throws Exception {
        List<String> missed = new ArrayList<>();
        List<Long> toldMillis = new ArrayList<>();
        int atOnceLost = 0;
        for (int run = 0; run < RUNS; run++) {
            long[] told = new long[1];
            if (!oneRun(true, told)) {
                missed.add("run " + run);
            }
            toldMillis.add(told[0]);
            if (!oneRun(false, told)) {
                atOnceLost++;
            }
        }
        System.out.printf("link-finish quic: finished lost %d of %d (far end's close told after %s ms); "
                + "closed at once lost %d of %d%n", missed.size(), RUNS, toldMillis, atOnceLost, RUNS);
        assertThat(missed).as("every last frame arrived when the link finished sending first").isEmpty();
        assertThat(toldMillis).as("the far end's close was told within the bound").allMatch(ms -> ms >= 0 && ms < 2_000);
    }

    private boolean oneRun(boolean finish, long[] toldMillis) throws Exception {
        int port = ai.badmonkey.agentspaces.test.Ports.free();
        BlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        AtomicBoolean flooding = new AtomicBoolean(true);
        CountDownLatch farTold = new CountDownLatch(1);
        AutoCloseable listener = transport.listen("127.0.0.1:" + port, far -> {
            far.onClose(farTold::countDown);
            far.onReceive(frame -> received.add(frame.length));
            Thread.ofVirtual().start(() -> { // the far end keeps sending to this end
                byte[] chunk = new byte[16 * 1024];
                while (flooding.get()) {
                    try {
                        far.send(chunk);
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        });
        try {
            TransportConnection near = QuicNative.dial(transport, "127.0.0.1:" + port);
            CountDownLatch told = new CountDownLatch(1);
            near.onClose(told::countDown);
            near.onReceive(frame -> { });
            near.send(new byte[16]);
            assertThat(received.poll(15, TimeUnit.SECONDS)).isEqualTo(16);
            near.send(new byte[LAST_FRAME_BYTES]);
            toldMillis[0] = -1;
            if (finish) {
                long start = System.nanoTime();
                assertThat(near.finishSending()).as("QUIC half-closes its stream").isTrue();
                if (told.await(2, TimeUnit.SECONDS)) {
                    toldMillis[0] = (System.nanoTime() - start) / 1_000_000;
                }
                assertThat(farTold.await(2, TimeUnit.SECONDS)).as("the far end ended its stream at the FIN").isTrue();
            }
            near.close();
            Integer last = received.poll(5, TimeUnit.SECONDS);
            return last != null && last == LAST_FRAME_BYTES;
        } finally {
            flooding.set(false);
            listener.close();
        }
    }
}

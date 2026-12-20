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
package ai.badmonkey.agentspaces.transport.http;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A ws link that finishes sending before it closes (TransportConnection#finishSending, srad/agentspaces-gradle.md
 * §10.4, gap E, 2026-12-18): a Close frame after the last frame, the connection left open; the far end reads every
 * frame while it is still sending to this end, answers the Close and ends the connection, and this end is told.
 */
class WsLinkFinishTest {

    private static final int RUNS = 10;
    private static final int LAST_FRAME_BYTES = 4 * 1024 * 1024;

    @Test
    @Timeout(180)
    void aWsLinkThatFinishesSendingDeliversItsLastFrameWhileTheFarEndStillSends() throws Exception {
        List<String> missed = new ArrayList<>();
        List<Long> toldMillis = new ArrayList<>();
        for (int run = 0; run < RUNS; run++) {
            try (WebSocketTransport ws = new WebSocketTransport(); Wire wire = Wire.of(ws, ws, "/aspace")) {
                AtomicBoolean flooding = new AtomicBoolean(true);
                Thread flood = Thread.ofVirtual().start(() -> { // the far end keeps sending to this end
                    byte[] chunk = new byte[16 * 1024];
                    while (flooding.get()) {
                        try {
                            wire.accepted.send(chunk);
                        } catch (IOException e) {
                            return;
                        }
                    }
                });
                CountDownLatch told = new CountDownLatch(1);
                wire.dialed.onClose(told::countDown);
                wire.dialed.send(new byte[LAST_FRAME_BYTES]);
                long start = System.nanoTime();
                assertThat(wire.dialed.finishSending()).as("ws sends its Close and keeps the connection").isTrue();
                toldMillis.add(told.await(2, TimeUnit.SECONDS) ? (System.nanoTime() - start) / 1_000_000 : -1);
                wire.dialed.close();
                byte[] last = wire.atListener.poll(5, TimeUnit.SECONDS);
                if (last == null || last.length != LAST_FRAME_BYTES) {
                    missed.add("run " + run);
                }
                flooding.set(false);
                flood.join();
            }
        }
        System.out.printf("link-finish ws: finished lost %d of %d (far end's close told after %s ms)%n",
                missed.size(), RUNS, toldMillis);
        assertThat(missed).as("every last frame arrived when the link finished sending first").isEmpty();
        assertThat(toldMillis).as("the far end's close was told within the bound").allMatch(ms -> ms >= 0 && ms < 2_000);
    }
}

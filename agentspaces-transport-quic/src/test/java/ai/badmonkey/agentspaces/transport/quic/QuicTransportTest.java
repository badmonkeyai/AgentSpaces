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
package ai.badmonkey.agentspaces.transport.quic;

import ai.badmonkey.agentspaces.api.spi.TransportConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.DatagramSocket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The QUIC transport as a frame channel: dial, exchange, framing bounds. */
class QuicTransportTest {

    @org.junit.jupiter.api.BeforeAll
    static void requireNative() {
        QuicNative.assumeAvailable();
    }

    private final QuicTransport transport = new QuicTransport();

    @AfterEach
    void tearDown() {
        transport.close();
    }

    @Test
    @Timeout(60)
    void framesFlowBothWaysOverOneQuicStream() throws Exception {
        int port = freeUdpPort();
        BlockingQueue<byte[]> serverReceived = new ArrayBlockingQueue<>(16);
        BlockingQueue<TransportConnection> accepted = new ArrayBlockingQueue<>(1);
        AutoCloseable listener = transport.listen("127.0.0.1:" + port, connection -> {
            connection.onReceive(serverReceived::add);
            accepted.add(connection);
        });
        try {
            TransportConnection dialed = transport.dial("127.0.0.1:" + port);
            BlockingQueue<byte[]> clientReceived = new ArrayBlockingQueue<>(16);
            dialed.onReceive(clientReceived::add);

            dialed.send("hello over quic".getBytes(StandardCharsets.UTF_8));
            byte[] atServer = serverReceived.poll(15, TimeUnit.SECONDS);
            assertThat(atServer).isNotNull();
            assertThat(new String(atServer, StandardCharsets.UTF_8))
                    .isEqualTo("hello over quic");

            TransportConnection server = accepted.poll(5, TimeUnit.SECONDS);
            assertThat(server).isNotNull();
            server.send("hello back".getBytes(StandardCharsets.UTF_8));
            byte[] atClient = clientReceived.poll(15, TimeUnit.SECONDS);
            assertThat(atClient).isNotNull();
            assertThat(new String(atClient, StandardCharsets.UTF_8)).isEqualTo("hello back");

            // A large frame survives QUIC's packetization intact.
            byte[] large = new byte[512 * 1024];
            for (int i = 0; i < large.length; i++) {
                large[i] = (byte) (i % 251);
            }
            dialed.send(large);
            byte[] largeAtServer = serverReceived.poll(20, TimeUnit.SECONDS);
            assertThat(largeAtServer).isEqualTo(large);

            dialed.close();
        } finally {
            listener.close();
        }
    }

    @Test
    @Timeout(30)
    void oversizeFramesAreRefusedAndUnreachablePeersFailFast() throws Exception {
        int port = freeUdpPort();
        AutoCloseable listener = transport.listen("127.0.0.1:" + port, connection -> {
        });
        try {
            TransportConnection dialed = transport.dial("127.0.0.1:" + port);
            assertThatThrownBy(() -> dialed.send(new byte[9 * 1024 * 1024]))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("frame exceeds");
            dialed.close();
        } finally {
            listener.close();
        }
        // Dialing a port nobody serves fails with an IOException, not a hang: at the dial timeout, set short here
        // (the 10 s default is pinned below without waiting it out) and judged relative to it.
        int deadPort = freeUdpPort();
        java.time.Duration timeout = java.time.Duration.ofSeconds(1);
        transport.dialTimeout(timeout);
        long start = System.nanoTime();
        assertThatThrownBy(() -> transport.dial("127.0.0.1:" + deadPort))
                .isInstanceOf(IOException.class);
        assertThat(java.time.Duration.ofNanos(System.nanoTime() - start)).isLessThan(timeout.plusSeconds(5));
    }

    @Test
    void theDialTimeoutDefaultsToTenSeconds() {
        try (QuicTransport fresh = new QuicTransport()) {
            assertThat(fresh.dialTimeout()).isEqualTo(QuicTransport.DEFAULT_DIAL_TIMEOUT)
                    .isEqualTo(java.time.Duration.ofSeconds(10));
            assertThat(fresh.dialTimeout(java.time.Duration.ofMillis(1_500)).dialTimeout())
                    .isEqualTo(java.time.Duration.ofMillis(1_500));
            assertThatThrownBy(() -> fresh.dialTimeout(java.time.Duration.ZERO))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    /**
     * macOS hands a wildcard socket an ephemeral port that a socket bound to
     * 127.0.0.1 already holds; a dialer on such a port never hears the
     * listener, whose replies go to the other socket. Five hundred held ports
     * catch a wildcard dialer about three dials in a hundred, so 150 dials
     * meet one almost every run; a stolen reply shows up at the held socket.
     */
    @Test
    @Timeout(120)
    void aLoopbackDialNeverSharesAPortWithAnotherLoopbackSocket() throws Exception {
        java.util.List<java.nio.channels.DatagramChannel> held = new java.util.ArrayList<>();
        int port = freeUdpPort();
        AutoCloseable listener = transport.listen("127.0.0.1:" + port, connection -> { });
        try {
            for (int i = 0; i < 500; i++) {
                java.nio.channels.DatagramChannel channel = java.nio.channels.DatagramChannel.open()
                        .bind(new java.net.InetSocketAddress("127.0.0.1", 0));
                channel.configureBlocking(false);
                held.add(channel);
            }
            java.util.List<String> failures = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
            for (int batch = 0; batch < 10; batch++) {
                java.util.List<Thread> dials = new java.util.ArrayList<>();
                for (int i = 0; i < 15; i++) {
                    dials.add(Thread.ofVirtual().start(() -> {
                        try {
                            transport.dial("127.0.0.1:" + port).close();
                        } catch (IOException e) {
                            failures.add(e.getMessage());
                        }
                    }));
                }
                for (Thread dial : dials) {
                    dial.join();
                }
            }
            // Only the listener's own replies count: a held ephemeral port can also catch a stray datagram from another
            // process's loopback peer (a FIT beside a core gate, 2026-12-18: one held port received a datagram while
            // the dialers bound 127.0.0.1), which says nothing about where this transport's dialers sat.
            java.net.InetSocketAddress listenerAddress = new java.net.InetSocketAddress("127.0.0.1", port);
            // A deliberate stray on every run: another socket sends to every 50th held port, so the drain below always
            // meets a sender that is not the listener and must leave it uncounted (task a55615d8).
            int noise = 0;
            try (java.nio.channels.DatagramChannel noisy = java.nio.channels.DatagramChannel.open()
                    .bind(new java.net.InetSocketAddress("127.0.0.1", 0))) {
                for (int i = 0; i < held.size(); i += 50) {
                    noisy.send(java.nio.ByteBuffer.wrap(new byte[] {1, 2, 3}), held.get(i).getLocalAddress());
                    noise++;
                }
            }
            java.util.List<Integer> stolen = new java.util.ArrayList<>();
            java.util.List<String> strays = new java.util.ArrayList<>();
            java.nio.ByteBuffer buffer = java.nio.ByteBuffer.allocate(65_536);
            for (java.nio.channels.DatagramChannel channel : held) {
                buffer.clear();
                java.net.SocketAddress from;
                while ((from = channel.receive(buffer)) != null) {
                    int heldPort = ((java.net.InetSocketAddress) channel.getLocalAddress()).getPort();
                    if (listenerAddress.equals(from)) {
                        stolen.add(heldPort);
                    } else {
                        strays.add(heldPort + "<-" + from);
                    }
                    buffer.clear();
                }
            }
            if (strays.size() > noise) {
                System.out.println("held loopback ports that caught datagrams from other senders: " + strays);
            }
            assertThat(strays).as("the deliberate strays were drained and not counted").hasSizeGreaterThanOrEqualTo(noise);
            assertThat(stolen).as("held loopback ports that received the listener's replies").isEmpty();
            assertThat(failures).isEmpty();
        } finally {
            listener.close();
            for (java.nio.channels.DatagramChannel channel : held) {
                channel.close();
            }
        }
    }

    private static int freeUdpPort() throws IOException {
        // below the ephemeral range, so no other process takes it before the test binds it (parallel forks)
        return ai.badmonkey.agentspaces.test.Ports.free();
    }
}

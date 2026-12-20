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
package ai.badmonkey.agentspaces.api.spi;

import java.io.IOException;
import java.util.function.Consumer;

/**
 * A bidirectional, frame-oriented connection between two peers. Frames are opaque
 * byte arrays; the wire protocol (spec §9) layers CBOR envelopes on top.
 */
public interface TransportConnection extends AutoCloseable {

    /** Returns the remote address in the transport's own format. */
    String remoteAddress();

    /**
     * Returns the PeerID this connection's remote end proved it controls, when
     * the transport authenticated the channel itself (spec §5.6): a TLS-backed
     * transport that verified the peer's channel certificate reports the bound
     * identity here, and the wire layer may then accept unsigned envelopes from
     * exactly that peer on exactly this connection. Transports without channel
     * authentication return empty, and every frame stays fully signed.
     *
     * @return the attested remote PeerID, or empty on unauthenticated channels
     */
    default java.util.Optional<ai.badmonkey.agentspaces.common.id.PeerId> attestedPeer() {
        return java.util.Optional.empty();
    }

    /**
     * Returns the certificate chain the remote end presented in this
     * connection's handshake, leaf first (SPEC §5.6, v0.1.13), whether or not
     * it attested: a node in the enterprise-CA mode judges it again when its
     * trust refreshes, and roots a peer revocation in the CA when the chain's
     * leaf is revoked. Empty on transports without a handshake.
     *
     * @return the presented chain, possibly empty
     */
    default java.security.cert.X509Certificate[] remoteChain() {
        return new java.security.cert.X509Certificate[0];
    }

    /**
     * Sends one frame.
     *
     * @param frame the frame bytes
     * @throws IOException if the connection has failed
     */
    void send(byte[] frame) throws IOException;

    /**
     * Registers the receiver for inbound frames. One receiver per connection;
     * registering replaces the previous receiver.
     *
     * @param receiver invoked for each inbound frame
     */
    void onReceive(Consumer<byte[]> receiver);

    /**
     * Registers a listener run once when this connection ends, whether the remote end closed
     * it, it failed, or {@link #close()} was called here (v0.1.17). A node uses it to drop the
     * connection and re-introduce itself on its next tick instead of waiting for a later send
     * to fail, so a peer cut off by the other end notices at once. Transports should call it
     * from their read loop's end; the default does nothing, for transports that cannot tell.
     *
     * @param listener the listener
     */
    default void onClose(Runnable listener) {
    }

    /**
     * Registers a listener run when bytes of an inbound frame arrive before the frame is whole (SPEC v0.1.37 §9.4, the
     * dead-seed rule): a large frame on a slow link shows the far end is writing, and counts as its answer as much as
     * a whole frame does. One listener per connection; registering replaces the previous one. It runs on the
     * transport's reader thread and must only note the time. A transport that delivers only whole frames, or cannot
     * tell, never calls it (the default). Local only: nothing on the wire changes.
     *
     * @param listener the listener
     */
    default void onProgress(Runnable listener) {
    }

    /**
     * Ends this end's sending half and keeps the receiving half open (a half-close, 2026-12-18): every frame already
     * sent still reaches the far end, which reads to the end of the stream and closes its end, and the listener of
     * {@link #onClose} then runs here as for any close. A node closing calls it on each link before it closes the link,
     * so its last frames are read, not cut off by a close that races them (srad/agentspaces-gradle.md §10.4, gap E).
     * Frames still arriving meanwhile are delivered as usual. It may wait for a send in progress; it never waits for
     * the far end. Local only: nothing on the wire changes, the far end sees the end of the stream as at any close.
     *
     * <p>A transport that cannot half-close returns false (the default) and the caller closes the connection at once.
     *
     * @return whether the sending half ended and the far end's close will be reported through {@link #onClose}
     */
    default boolean finishSending() {
        return false;
    }

    /** Closes the connection. Idempotent. */
    @Override
    void close();
}

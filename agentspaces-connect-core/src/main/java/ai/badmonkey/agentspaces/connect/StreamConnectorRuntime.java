/*
 * Copyright 2027 Bad Monkey, Inc.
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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.hitl.ApprovalGate;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import io.spring.streamsource.Sink;
import io.spring.streamsource.Source;
import io.spring.streamsource.task.SourceTask;

import java.io.IOException;
import java.time.Duration;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.function.Predicate;

/**
 * Alternative connector runtime that drives {@code aspace:cap/asset-invoke}
 * dispatch through Spring's experimental {@code io.spring.streamsource}
 * {@link SourceTask} pipeline (bounded backpressure from producer to consumer
 * dispatcher, concurrent execution gated by {@link #invokeConcurrency(int)},
 * claim renewal while buffered, per-id deduplication, and per-stripe write
 * serialization via {@link ConnectorRuntime#dispatchInvocation}).
 *
 * <p>Card publication, {@code data-query} serving, materialization, replica
 * mirroring, and refusal tracing are delegated to an internal
 * {@link ConnectorRuntime} instance with its own invoke loop disabled, so
 * callers can inject either {@link ConnectorRuntime} or
 * {@link StreamConnectorRuntime} appropriately.
 */
public final class StreamConnectorRuntime implements AutoCloseable {

    private static final System.Logger LOG =
            System.getLogger(StreamConnectorRuntime.class.getName());

    /** Default bounded buffer capacity between the invocation producer and consumer dispatcher. */
    public static final int DEFAULT_STREAM_CAPACITY = 32;

    private record DispatchedInvocation(
            Space space,
            TakenEntry<AssetInvocation> taken,
            Map<String, PeerId> requesters,
            ConnectorRuntime.HeldInvocation held) {
    }

    private final ConnectorRuntime delegate;
    private volatile int invokeConcurrency = ConnectorRuntime.DEFAULT_INVOKE_CONCURRENCY;
    private volatile int capacity = DEFAULT_STREAM_CAPACITY;
    private volatile ExecutorService invokeExecutor;
    private ExecutorService ownedProducerExecutor;
    private ExecutorService ownedInvokeExecutor;
    private volatile Semaphore dispatchPermits;
    private volatile int dispatchPermitsMax;
    /** Active claim renewers for entries currently buffered in {@link #streamSource}, closed on dequeue or close(). */
    private final Set<ConnectorRuntime.HeldInvocation> bufferedClaims = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;
    private Source<DispatchedInvocation> streamSource;
    private Thread dispatchThread;

    public StreamConnectorRuntime(Space dataSpace, DiscoveryService discovery,
                                  PeerIdentity identity, String connectorName,
                                  AssetProvider provider, GroupId group,
                                  InstantSource clock, Duration defaultFreshness) {
        this(dataSpace, dataSpace, discovery, identity, connectorName, provider, group,
                clock, defaultFreshness);
    }

    public StreamConnectorRuntime(Space dataSpace, Space changeSpace, DiscoveryService discovery,
                                  PeerIdentity identity, String connectorName,
                                  AssetProvider provider, GroupId group,
                                  InstantSource clock, Duration defaultFreshness) {
        this.delegate = new ConnectorRuntime(dataSpace, changeSpace, discovery, identity,
                connectorName, provider, group, clock, defaultFreshness)
                .externalInvokeDispatch(true);
    }

    /** Returns the underlying {@link ConnectorRuntime} delegate handling cards, queries, and materialization. */
    public ConnectorRuntime connectorRuntime() {
        return delegate;
    }

    public StreamConnectorRuntime invocationSpace(Space space) {
        delegate.invocationSpace(space);
        return this;
    }

    public StreamConnectorRuntime invokeLease(Duration lease) {
        delegate.invokeLease(lease);
        return this;
    }

    public StreamConnectorRuntime invocationRetention(Duration retention) {
        delegate.invocationRetention(retention);
        return this;
    }

    public StreamConnectorRuntime replicas(Predicate<PeerId> replicas) {
        delegate.replicas(replicas);
        return this;
    }

    public StreamConnectorRuntime selfServed(Set<String> operations) {
        delegate.selfServed(operations);
        return this;
    }

    public StreamConnectorRuntime approvalGate(ApprovalGate gate) {
        delegate.approvalGate(gate);
        return this;
    }

    public StreamConnectorRuntime authorizer(Authorizer authorizer) {
        delegate.authorizer(authorizer);
        return this;
    }

    /** Caps how many invocations run concurrently (1 executes inline on the dispatch thread). */
    public StreamConnectorRuntime invokeConcurrency(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("invokeConcurrency must be >= 1");
        }
        this.invokeConcurrency = max;
        delegate.invokeConcurrency(max);
        return this;
    }

    /** Sets the bounded queue capacity of the underlying {@link SourceTask}. */
    public StreamConnectorRuntime capacity(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be >= 1");
        }
        this.capacity = capacity;
        return this;
    }

    /** Supplies an external executor service (e.g. a Spring-managed virtual-thread executor); not shut down on close. */
    public StreamConnectorRuntime invokeExecutor(ExecutorService executor) {
        this.invokeExecutor = Objects.requireNonNull(executor, "executor");
        return this;
    }

    public synchronized void start() {
        delegate.externalInvokeDispatch(true).start();
        if (streamSource != null) {
            return;
        }
        int max = Math.max(1, invokeConcurrency);
        // Always dedicate a virtual-thread executor to the producer loop so a small bounded external
        // invokeExecutor (even a 1-thread pool) never loses a worker thread permanently to the producer.
        ownedProducerExecutor = Executors.newSingleThreadExecutor(
                Thread.ofVirtual().name("stream-connector-producer-" + delegate.connectorName() + "-", 0).factory());
        ExecutorService workerExec = invokeExecutor;
        if (workerExec == null && max > 1) {
            ownedInvokeExecutor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("stream-connector-invoke-" + delegate.connectorName() + "-", 0).factory());
            workerExec = ownedInvokeExecutor;
        }
        streamSource = SourceTask.fromProducer(this::produceInvocations, ownedProducerExecutor)
                .capacity(capacity)
                .start();
        Semaphore permits = new Semaphore(max, true);
        dispatchPermitsMax = max;
        dispatchPermits = permits;
        Source<DispatchedInvocation> source = streamSource;
        ExecutorService dispatchExec = workerExec;
        dispatchThread = Thread.ofVirtual()
                .name("stream-connector-dispatch-" + delegate.connectorName())
                .start(() -> dispatchLoop(source, dispatchExec, permits));
    }

    private void produceInvocations(Sink<DispatchedInvocation> sink) {
        while (running && delegate.isRunning()) {
            Space space = delegate.invocationSpace();
            Optional<TakenEntry<AssetInvocation>> taken;
            Map<String, PeerId> requesters;
            try {
                long seen = delegate.invokeAssetsSeen();
                Object[] assets = delegate.advertisedAssets();
                if (assets.length == 0) {
                    delegate.awaitInvokeAssets(seen);
                    continue;
                }
                Set<String> others = delegate.selfServedOps();
                Template<AssetInvocation> mine;
                Duration takeWait;
                if (delegate.isStripeQueueFull()) {
                    long queueSeen = delegate.stripeQueueSpaceSeen();
                    Set<String> readOnly = delegate.alwaysReadOnlyOps(assets, others);
                    if (readOnly.isEmpty()) {
                        if (delegate.isStripeQueueFull() && running && delegate.isRunning()) {
                            delegate.awaitStripeQueueSpace(queueSeen);
                        }
                        continue;
                    }
                    mine = Template.of(AssetInvocation.class)
                            .where("asset", Matchers.in(assets))
                            .where("operation", Matchers.predicate(op -> readOnly.contains(String.valueOf(op))));
                    takeWait = Duration.ofMillis(50);
                } else {
                    mine = Template.of(AssetInvocation.class)
                            .where("asset", Matchers.in(assets));
                    if (!others.isEmpty()) {
                        mine = mine.where("operation", Matchers.predicate(op -> !others.contains(String.valueOf(op))));
                    }
                    takeWait = Duration.ofSeconds(1);
                }
                requesters = new HashMap<>();
                if (ReplicatedSpace.replicaOf(space).isEmpty()) {
                    for (Space.Issued<AssetInvocation> issued : space.readAllIssued(mine, 64)) {
                        requesters.put(issued.entry().invocationId(), issued.issuer().peer());
                    }
                }
                taken = space.take(mine, Lease.of(delegate.invokeLease()), takeWait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sink.complete();
                return;
            } catch (RuntimeException e) {
                if (running && delegate.isRunning()) {
                    LOG.log(System.Logger.Level.WARNING, "stream invocation take failed", e);
                }
                continue;
            }
            if (taken.isEmpty()) {
                continue;
            }
            if (!running || !delegate.isRunning()) {
                sink.complete();
                return;
            }
            TakenEntry<AssetInvocation> entry = taken.get();
            // Renew the claim while the entry waits in the stream-source buffer so buffered claims
            // do not lapse past invokeLease and reappear as duplicates.
            ConnectorRuntime.HeldInvocation held = delegate.isAnswered(entry.entry().invocationId())
                    ? null
                    : delegate.startClaimRenewal(entry);
            if (held != null) {
                bufferedClaims.add(held);
                if (!running || !delegate.isRunning()) {
                    bufferedClaims.remove(held);
                    held.close();
                    sink.complete();
                    return;
                }
            }
            try {
                sink.send(new DispatchedInvocation(space, entry, requesters, held));
            } catch (InterruptedException e) {
                if (held != null) {
                    bufferedClaims.remove(held);
                    held.close();
                }
                Thread.currentThread().interrupt();
                sink.complete();
                return;
            } catch (IOException e) {
                if (held != null) {
                    bufferedClaims.remove(held);
                    held.close();
                }
                if (running && delegate.isRunning()) {
                    LOG.log(System.Logger.Level.WARNING, "stream invocation send failed", e);
                }
                sink.completeExceptionally(e);
                return;
            }
        }
        sink.complete();
    }

    private void dispatchLoop(Source<DispatchedInvocation> source, ExecutorService exec, Semaphore permits) {
        while (running) {
            try {
                permits.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!running) {
                permits.release();
                return;
            }
            boolean hasNext;
            try {
                hasNext = source.receiveNext();
            } catch (InterruptedException e) {
                permits.release();
                Thread.currentThread().interrupt();
                return;
            } catch (IOException e) {
                permits.release();
                if (running) {
                    LOG.log(System.Logger.Level.WARNING, "stream invocation receive failed", e);
                }
                return;
            }
            if (!hasNext) {
                permits.release();
                return;
            }
            DispatchedInvocation item = source.next();
            if (item.held() != null) {
                bufferedClaims.remove(item.held());
            }
            if (!running) {
                if (item.held() != null) {
                    item.held().close();
                }
                permits.release();
                return;
            }
            delegate.dispatchInvocation(item.space(), item.taken(), item.requesters(), item.held(), exec, permits);
        }
    }

    public int withdrawResults(String asset) {
        return delegate.withdrawResults(asset);
    }

    public void refreshCards() {
        delegate.refreshCards();
    }

    public long assetChanges() {
        return delegate.assetChanges();
    }

    public int invoked() {
        return delegate.invoked();
    }

    public int refused() {
        return delegate.refused();
    }

    public int repeated() {
        return delegate.repeated();
    }

    public int executed() {
        return delegate.executed();
    }

    public int typedAnswers() {
        return delegate.typedAnswers();
    }

    public int servedFromSpace() {
        return delegate.servedFromSpace();
    }

    public int mirrored() {
        return delegate.mirrored();
    }

    public int renewals() {
        return delegate.renewals();
    }

    public int withdrawn() {
        return delegate.withdrawn();
    }

    public int materialized() {
        return delegate.materialized();
    }

    @Override
    public synchronized void close() {
        running = false;
        delegate.stopRunning();
        if (streamSource != null) {
            streamSource.close();
            streamSource = null;
        }
        if (dispatchThread != null) {
            dispatchThread.interrupt();
            dispatchThread = null;
        }
        if (ownedProducerExecutor != null) {
            ownedProducerExecutor.shutdownNow();
            ownedProducerExecutor = null;
        }
        for (ConnectorRuntime.HeldInvocation held : bufferedClaims) {
            held.close();
        }
        bufferedClaims.clear();
        boolean drained = true;
        Semaphore permits = dispatchPermits;
        int max = dispatchPermitsMax;
        dispatchPermits = null;
        if (permits != null && max > 0) {
            drained = delegate.drainPermits(permits, max);
        }
        delegate.close();
        if (ownedInvokeExecutor != null) {
            if (drained) {
                ownedInvokeExecutor.shutdown();
            } else {
                ownedInvokeExecutor.shutdownNow();
            }
            ownedInvokeExecutor = null;
        }
    }
}

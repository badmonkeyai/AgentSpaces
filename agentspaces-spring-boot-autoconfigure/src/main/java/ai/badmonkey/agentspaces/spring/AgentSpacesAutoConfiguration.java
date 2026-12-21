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
package ai.badmonkey.agentspaces.spring;

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.ad.SpaceAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.api.spi.SchemaRegistry;
import ai.badmonkey.agentspaces.api.spi.BeaconHint;
import ai.badmonkey.agentspaces.api.spi.BeaconLocator;
import ai.badmonkey.agentspaces.api.spi.BeaconRequest;
import ai.badmonkey.agentspaces.api.spi.Transport;
import ai.badmonkey.agentspaces.peering.bootstrap.BootstrapChain;
import ai.badmonkey.agentspaces.peering.bootstrap.SeedsLocator;
import ai.badmonkey.agentspaces.peering.node.JoinCredentials;
import ai.badmonkey.agentspaces.capabilities.aggregate.PushSumAggregate;
import ai.badmonkey.agentspaces.capabilities.keywrap.GroupKeyDistributor;
import ai.badmonkey.agentspaces.capabilities.learn.GossipLearning;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityPipes;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityRuntime;
import ai.badmonkey.agentspaces.api.spi.Embedder;
import org.springframework.beans.factory.ObjectProvider;
import ai.badmonkey.agentspaces.capabilities.semantic.HashingEmbedder;
import ai.badmonkey.agentspaces.capabilities.semantic.SemanticDiscovery;
import ai.badmonkey.agentspaces.capabilities.vote.VoteCapability;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.crypto.GroupKey;
import ai.badmonkey.agentspaces.common.crypto.GroupKeyRing;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.FileKeystore;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupFounding;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.transport.TcpTransport;
import ai.badmonkey.agentspaces.peering.transport.TlsTcpTransport;
import ai.badmonkey.agentspaces.space.replicated.CredentialIndex;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/**
 * Boots the AgentSpaces fabric from {@link AgentSpacesProperties} (spec §10.1):
 * one {@link PeerIdentity} (keystore-backed or generated), one {@link PeerNode}
 * listening or dial-only (with the optional multicast beacon), one joined group
 * per configuration entry — founded locally from a string or joined by
 * self-certifying GroupId URI — with rendezvous-sized discovery, a block
 * exchange for bulk payloads (§6.1a), advertised and admission-controlled
 * replicated spaces (§7.5) registered with their writer ids, and the shipped
 * capability providers on a {@link CapabilityRuntime} (§10.5); all navigable
 * through the {@link AgentSpaces} fluent facade, with
 * {@link AgentSpacesLifecycle} driving ticks and card/capability refresh and
 * {@link AgentSpacesBeanPostProcessor} binding annotated beans.
 *
 * <p>With {@code agentspaces.pdt.enabled} (srad/agentspaces-pdt.md PD-C-02)
 * each group also gets a persistent-tree facade: its node store and
 * {@code Pdt} are built before the group's content swarm, the swarm takes the
 * facade's tree store, and the facade attaches after; the {@link Pdts} bean
 * holds them by group and the sole group's is the {@code Pdt} bean.
 *
 * <p>The security profile also selects the fleet's {@link Authorizer}
 * (TODO-EFG §4, TODO item 6): the {@link Authorizers} bean holds a
 * membership-rooted authorizer per group under {@code dev-local}/{@code mtls}
 * and one {@code OidcAuthorizer} under {@code mtls-oidc}/{@code zero-trust};
 * it is threaded into the key-wrap provider, the {@code admission: authorizer}
 * spaces, and the {@link DirectiveGates} bean, and exposed as the
 * {@link Authorizer} bean for the enforcement points an application wires
 * itself.
 *
 * <p>Every bean is {@code @ConditionalOnMissingBean}, so an application takes
 * over any piece (its own identity, its own node) by declaring the bean
 * itself; the rest of the wiring follows.
 */
@AutoConfiguration
@EnableConfigurationProperties(AgentSpacesProperties.class)
public class AgentSpacesAutoConfiguration {

    private static final System.Logger LOG =
            System.getLogger(AgentSpacesAutoConfiguration.class.getName());

    /** Host-provided content-store backends by group name (LB-T-07). */
    private volatile java.util.function.Function<String, List<ai.badmonkey.agentspaces.content.PieceStore>>
            hostPieceStores = group -> List.of();

    /**
     * Gives each group's content swarm backends the host provides, such as a store over a remote
     * service's objects (LB-T-07). A backend whose {@code kind()} appears in
     * {@code agentspaces.content.store.backends} takes that place in the read order; the others
     * follow the listed ones. Call before the facade is built.
     *
     * @param perGroup the backends for a group name; an empty list for none
     * @return this configuration
     */
    public AgentSpacesAutoConfiguration pieceStores(
            java.util.function.Function<String, List<ai.badmonkey.agentspaces.content.PieceStore>> perGroup) {
        this.hostPieceStores = java.util.Objects.requireNonNull(perGroup, "perGroup");
        return this;
    }

    /**
     * The profile's authorizer selection (TODO-EFG §4): membership-rooted per
     * group under {@code dev-local} and {@code mtls}, the identity provider's
     * under {@code mtls-oidc} and {@code zero-trust}, where
     * {@code agentspaces.security.oidc.{issuer, audience, jwks-url}} are all
     * required and startup fails fast naming the missing one.
     *
     * @param properties the starter configuration
     * @param identity   the peer identity
     * @return the holder
     */
    public Authorizers agentSpacesAuthorizers(AgentSpacesProperties properties,
                                              PeerIdentity identity) {
        return agentSpacesAuthorizers(properties, identity, ai.badmonkey.agentspaces.common.time.TimeSource.system());
    }

    /**
     * The authorizer selection as the bean, on the context's clock.
     *
     * @param properties the starter configuration
     * @param identity   the peer identity
     * @param clock      the fabric's clock
     * @return the holder
     */
    @Bean
    @ConditionalOnMissingBean
    public Authorizers agentSpacesAuthorizers(AgentSpacesProperties properties,
                                              PeerIdentity identity, InstantSource clock) {
        return new Authorizers(properties, identity, clock);
    }

    /**
     * The fabric's one time source (review M-8 of TODO-9-10-11; srad/agentspaces-event-loop.md EL-C-06): a
     * {@link ai.badmonkey.agentspaces.common.time.TimeSource}, which is an {@link InstantSource}, that the peer node,
     * the facade, its agents, the authorizers and the A2A task binding share, so an application or test can substitute
     * its own. An application {@link InstantSource} bean replaces it: a time source becomes the node's too, and a
     * plain clock (a test's) is the facade's while the node keeps the system's time source for its protocol rounds.
     *
     * @return the time source
     */
    @Bean
    @ConditionalOnMissingBean(InstantSource.class)
    public ai.badmonkey.agentspaces.common.time.TimeSource agentSpacesClock() {
        return ai.badmonkey.agentspaces.common.time.TimeSource.system();
    }

    /**
     * The node's time source for the context's clock (EL-C-06): the clock itself when it is a time source, the
     * system's for the system clock or a plain test clock (which the node never ran on), or the system's for none.
     *
     * @param clock the context's clock, or null
     * @return the node's time source
     */
    static ai.badmonkey.agentspaces.common.time.TimeSource nodeTime(InstantSource clock) {
        return clock instanceof ai.badmonkey.agentspaces.common.time.TimeSource source
                ? source : ai.badmonkey.agentspaces.common.time.TimeSource.system();
    }

    /**
     * The peer identity: loaded from the configured keystore directory, or
     * generated per process run when none is configured.
     *
     * @param properties the starter configuration
     * @return the identity
     */
    @Bean
    @ConditionalOnMissingBean
    public PeerIdentity agentSpacesIdentity(AgentSpacesProperties properties) {
        // Apply the signature-provider selection before any key material is
        // touched; this is the fabric's first cryptographic act.
        String signatureProvider = properties.getCrypto().getSignatureProvider();
        if (signatureProvider != null && !signatureProvider.isBlank()) {
            ai.badmonkey.agentspaces.common.crypto.Ed25519.select(signatureProvider.trim());
        }
        String keystore = properties.getKeystore();
        if (keystore == null || keystore.isBlank()) {
            return PeerIdentity.generate();
        }
        return FileKeystore.loadOrCreate(Path.of(keystore));
    }

    /**
     * The peer node: listening on the configured bind address, or dial-only
     * (the NAT-restricted posture, spec §5.4) when no bind is configured.
     *
     * @param properties the starter configuration
     * @param identity   the peer identity
     * @return the node
     */
    @Bean
    @ConditionalOnMissingBean
    public PeerNode agentSpacesNode(AgentSpacesProperties properties, PeerIdentity identity,
                                    ObjectProvider<Transport> transports,
                                    ObjectProvider<PeerNodeCustomizer> customizers,
                                    ObjectProvider<PeerNodeConfigurer> configurers,
                                    ObjectProvider<ai.badmonkey.agentspaces.peering.node.RelayPolicy> relayPolicy,
                                    ObjectProvider<InstantSource> clock) {
        return buildNode(properties, identity, transports.orderedStream().toList(),
                customizers.orderedStream().toList(), configurers.orderedStream().toList(),
                relayPolicy.getIfAvailable(), clock.getIfAvailable());
    }

    /**
     * The node with no application beans: the starter's transports and
     * settings alone. Hosts that collect beans themselves call the five-argument
     * form.
     */
    public PeerNode agentSpacesNode(AgentSpacesProperties properties, PeerIdentity identity) {
        return buildNode(properties, identity, List.of(), List.of(), List.of(), null);
    }

    /**
     * @deprecated since 0.4.0: the list form is {@link #buildNode}, a name of its own so a
     * host without Spring on its classpath resolves it without seeing the bean method's
     * {@code ObjectProvider} parameters (ISSUE-BootstrapCore FR-7). Removed in a later release.
     */
    @Deprecated(since = "0.4.0", forRemoval = true)
    public PeerNode agentSpacesNode(AgentSpacesProperties properties, PeerIdentity identity,
                                    List<Transport> transports,
                                    List<PeerNodeCustomizer> customizers,
                                    List<PeerNodeConfigurer> configurers) {
        return buildNode(properties, identity, transports, customizers, configurers, null);
    }

    /**
     * As the five-argument form, with the application's {@code RelayPolicy} bean when it
     * declares one (ISSUE-PeerRobustness-2, R2-3.2): asked before every frame the node relays,
     * after the membership check; null keeps the node's default, which allows every forward
     * the membership check allows. The keystore directory, when one is configured, is also
     * the node's state directory (R2-1.5), so the admission memory of each INVITE group
     * survives a restart beside the identity.
     *
     * @param properties   the properties
     * @param identity     the peer identity
     * @param transports   application transports, in order
     * @param customizers  builder hooks, in order
     * @param configurers  node hooks, in order
     * @param relayPolicy  the relay policy, or null for the default
     * @return the node
     */
    @Deprecated(since = "0.4.0", forRemoval = true)
    public PeerNode agentSpacesNode(AgentSpacesProperties properties, PeerIdentity identity,
                                    List<Transport> transports,
                                    List<PeerNodeCustomizer> customizers,
                                    List<PeerNodeConfigurer> configurers,
                                    ai.badmonkey.agentspaces.peering.node.RelayPolicy relayPolicy) {
        return buildNode(properties, identity, transports, customizers, configurers, relayPolicy);
    }

    /** One TTL floor per bound properties object, so an override is logged and a key warned once per context. */
    private static final Map<AgentSpacesProperties, ai.badmonkey.agentspaces.common.time.TtlFloor> TTL_FLOORS =
            java.util.Collections.synchronizedMap(new java.util.WeakHashMap<>());

    /**
     * The TTL floor of these properties ({@code agentspaces.ttl.*}, srad/agentspaces-event-loop.md EL-E-03, EL-E-04).
     *
     * @param properties the properties
     * @return the check, the same for the same properties
     */
    public static ai.badmonkey.agentspaces.common.time.TtlFloor ttlFloor(AgentSpacesProperties properties) {
        return TTL_FLOORS.computeIfAbsent(properties, p -> {
            try {
                return ai.badmonkey.agentspaces.common.time.TtlFloor.of(p.getTtl().isStrict(),
                        p.getTtl().getExpertOverrides() == null ? Map.of() : p.getTtl().getExpertOverrides());
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("agentspaces.ttl.expert-overrides: " + e.getMessage(), e);
            }
        });
    }

    /** Whether the one log of a non-default {@code tick-millis} was written in this process (EL-Q-MNT-02). */
    private static final java.util.concurrent.atomic.AtomicBoolean TICK_MILLIS_NOTED =
            new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * Logs once per process what a non-default {@code agentspaces.tick-millis} means since 0.7.0 (EL-Q-MNT-02): a
     * fleet tuned to a short tick for speed gets nothing for it now, and should be told so rather than guess.
     *
     * @param properties the properties
     * @return whether this call logged
     */
    static void resetTickMillisNote() { // for tests
        TICK_MILLIS_NOTED.set(false);
    }

    static boolean noteTickMillis(AgentSpacesProperties properties) {
        if (properties.getTickMillis() == 250 || !TICK_MILLIS_NOTED.compareAndSet(false, true)) {
            return false;
        }
        LOG.log(System.Logger.Level.INFO, "agentspaces.tick-millis=" + properties.getTickMillis() + " is set. Since"
                + " 0.7.0 it no longer paces the node: the node loop runs each piece of due work at its own deadline,"
                + " and Raft's election timeout is a fixed 1.25 to 2.25 s. It still sets the step of the deprecated"
                + " GroupRuntime.onTick adapters and the period startTicking is given; nothing else gets faster or"
                + " slower (srad/agentspaces-event-loop.md EL-T-02, EL-T-05, EL-Q-MNT-02)");
        return true;
    }

    /**
     * Applies {@code agentspaces.watchdog.*-millis}, {@code .escalate-after} and {@code agentspaces.loop.*} to the
     * process's watchdog and loop pool (srad/agentspaces-event-loop.md EL-O-10, EL-Q-MNT-02, §10.35): per process, so
     * set keys replace those bounds on the time source the node runs on; unset keys keep what the source holds (its
     * defaults, or the same system properties). A bound the watchdog or pool refuses stops the start, naming the key.
     *
     * @param properties the properties
     * @param time       the node's time source
     */
    public static void applyProcessBounds(AgentSpacesProperties properties, ai.badmonkey.agentspaces.common.time.TimeSource time) {
        AgentSpacesProperties.Watchdog w = properties.getWatchdog();
        if (w.getPeriodMillis() != null || w.getGraceMillis() != null || w.getSlowMillis() != null
                || w.getWedgeMillis() != null || w.getEscalateAfter() != null || w.getEscalateWindowMillis() != null
                || w.getFenceLimitMillis() != null) {
            ai.badmonkey.agentspaces.common.time.Watchdog dog = time.watchdog();
            ai.badmonkey.agentspaces.common.time.Watchdog.Options o = dog.options();
            try {
                dog.options(new ai.badmonkey.agentspaces.common.time.Watchdog.Options(
                        millis(w.getPeriodMillis(), o.period()), millis(w.getGraceMillis(), o.grace()),
                        millis(w.getSlowMillis(), o.slow()), millis(w.getWedgeMillis(), o.wedge()),
                        w.getEscalateAfter() == null ? o.escalateAfter() : w.getEscalateAfter(),
                        millis(w.getEscalateWindowMillis(), o.escalateWindow()),
                        millis(w.getFenceLimitMillis(), o.fenceLimit())));
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("agentspaces.watchdog: " + e.getMessage(), e);
            }
        }
        AgentSpacesProperties.Loop l = properties.getLoop();
        ai.badmonkey.agentspaces.common.time.LoopPool pool = time.loopPool();
        if (pool != null && (l.getPoolMax() != null || l.getPoolIdleMillis() != null || l.getGrowLatenessMillis() != null
                || l.getStretchLatenessMillis() != null || l.getStretchCap() != null)) {
            ai.badmonkey.agentspaces.common.time.LoopPool.Options o = pool.options();
            try {
                pool.options(new ai.badmonkey.agentspaces.common.time.LoopPool.Options(o.min(),
                        l.getPoolMax() == null || l.getPoolMax() <= 0 ? o.max() : l.getPoolMax(),
                        millis(l.getPoolIdleMillis(), o.idle()), millis(l.getGrowLatenessMillis(), o.growLateness()),
                        o.growTicks(), o.stuck(), millis(l.getStretchLatenessMillis(), o.stretchLateness()),
                        o.stretchTicks(), o.stretchClear(), l.getStretchCap() == null ? o.stretchCap() : l.getStretchCap()));
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("agentspaces.loop: " + e.getMessage(), e);
            }
        }
    }

    private static Duration millis(Long value, Duration fallback) {
        return value == null ? fallback : Duration.ofMillis(value);
    }

    /**
     * Checks the configured TTLs, leases and expiries against the floor (EL-E-03): each against its own default, which
     * the TTL register lists with its reason, so a default passes silently and a configured value under 60 s warns, or
     * refuses to start under {@code agentspaces.ttl.strict=true}, unless an expert override names its key.
     *
     * @param properties the properties
     * @throws IllegalStateException under a strict floor, naming the key
     */
    public static void checkTtls(AgentSpacesProperties properties) {
        ai.badmonkey.agentspaces.common.time.TtlFloor floor = ttlFloor(properties);
        for (TtlCheck c : ttlChecks(properties)) {
            floor.check(c.key(), c.value(), c.registeredDefault());
        }
    }

    /**
     * One configured TTL, lease or expiry the floor judges at start: its key, the value configured, and its default.
     *
     * @param key               the property
     * @param value             the configured value, or null when unset
     * @param registeredDefault the default the TTL register lists
     */
    public record TtlCheck(String key, java.time.Duration value, java.time.Duration registeredDefault) {
    }

    /**
     * What {@link #checkTtls} judges: every TTL, lease or expiry that is a property of this starter, read from the
     * properties. Only properties: the member TTL and the peer-advertisement TTL are not properties here (the core's
     * defaults and floors hold them, {@code TtlRegisterTest}), and the checks of them that compared two constants could
     * never fire (§10.33, removed in §10.35 under EL-A-04).
     *
     * @param properties the properties
     * @return the checks, in order
     */
    public static List<TtlCheck> ttlChecks(AgentSpacesProperties properties) {
        AgentSpacesProperties defaults = new AgentSpacesProperties();
        List<TtlCheck> checks = new ArrayList<>();
        checks.add(new TtlCheck("agentspaces.content.holding-lease", properties.getContent().getHoldingLease(),
                defaults.getContent().getHoldingLease()));
        checks.add(new TtlCheck("agentspaces.relay.path-ttl", properties.getRelay().getPathTtl(),
                defaults.getRelay().getPathTtl()));
        checks.add(new TtlCheck("agentspaces.store.lease-default", properties.getStore().getLeaseDefault(),
                defaults.getStore().getLeaseDefault()));
        checks.add(new TtlCheck("agentspaces.store.lease-max", properties.getStore().getLeaseMax(),
                defaults.getStore().getLeaseMax()));
        checks.add(new TtlCheck("agentspaces.identity.agent-certificate-ttl",
                properties.getIdentity().getAgentCertificateTtl(), defaults.getIdentity().getAgentCertificateTtl()));
        String actionLease = properties.getEmbabel().getActionLease();
        java.time.Duration parsed = null;
        if (actionLease != null && !actionLease.isBlank()) {
            try {
                parsed = ai.badmonkey.agentspaces.common.time.Durations.parse(actionLease, false);
            } catch (IllegalArgumentException e) {
                parsed = null; // the Embabel wiring refuses it, naming the key
            }
        }
        checks.add(new TtlCheck("agentspaces.embabel.action-lease", parsed,
                ai.badmonkey.agentspaces.common.time.Durations.parse(defaults.getEmbabel().getActionLease(), false)));
        checks.add(new TtlCheck("agentspaces.a2a.task-lease-millis",
                java.time.Duration.ofMillis(properties.getA2a().getTaskLeaseMillis()),
                java.time.Duration.ofMillis(defaults.getA2a().getTaskLeaseMillis())));
        checks.add(new TtlCheck("agentspaces.a2a.result-lease-millis",
                java.time.Duration.ofMillis(properties.getA2a().getResultLeaseMillis()),
                java.time.Duration.ofMillis(defaults.getA2a().getResultLeaseMillis())));
        return checks;
    }

    /**
     * Builds the node from the application's beans (SRAD DB-C-04 to DB-C-06):
     * the starter's settings on the builder, then every
     * {@link PeerNodeCustomizer} in order; the default TCP (and TLS) transport
     * unless an application {@link Transport} bean has the same scheme, every
     * other application transport registered for dialing; the bind and
     * advertised addresses; the relay policy (the bean, else
     * {@code agentspaces.relay.budget-bytes-per-day} when set, else allow);
     * then every {@link PeerNodeConfigurer} in order, before any group is
     * joined. A name of its own, so a host without Spring on its classpath
     * can call it (ISSUE-BootstrapCore FR-7).
     *
     * @param properties  the properties
     * @param identity    the peer identity
     * @param transports  application transports, in order
     * @param customizers builder hooks, in order
     * @param configurers node hooks, in order
     * @param relayPolicy the application's relay policy, or null
     * @return the node
     */
    public PeerNode buildNode(AgentSpacesProperties properties, PeerIdentity identity,
                              List<Transport> transports,
                              List<PeerNodeCustomizer> customizers,
                              List<PeerNodeConfigurer> configurers,
                              ai.badmonkey.agentspaces.peering.node.RelayPolicy relayPolicy) {
        return buildNode(properties, identity, transports, customizers, configurers, relayPolicy, null);
    }

    /**
     * As the six-argument form, on the context's clock (srad/agentspaces-event-loop.md EL-C-06): a
     * {@link ai.badmonkey.agentspaces.common.time.TimeSource} is the node's one time source; a plain clock or none
     * leaves the node on the system's.
     *
     * @param properties  the properties
     * @param identity    the peer identity
     * @param transports  application transports, in order
     * @param customizers builder hooks, in order
     * @param configurers node hooks, in order
     * @param relayPolicy the application's relay policy, or null
     * @param clock       the context's clock, or null
     * @return the node
     */
    public PeerNode buildNode(AgentSpacesProperties properties, PeerIdentity identity,
                              List<Transport> transports,
                              List<PeerNodeCustomizer> customizers,
                              List<PeerNodeConfigurer> configurers,
                              ai.badmonkey.agentspaces.peering.node.RelayPolicy relayPolicy,
                              InstantSource clock) {
        // RE-Q-MNT-04: a misspelt gossip pace or space setting stops the start, naming the key, before anything runs.
        properties.refuseUnknownKeys();
        Set<PeerAdvertisement.PeerRole> roles = rolesOf(properties);
        // The security profile decides the posture (remediation plan §4);
        // explicit transport properties are deliberate deviations from it.
        ai.badmonkey.agentspaces.api.security.SecurityProfile profile =
                ai.badmonkey.agentspaces.api.security.SecurityProfile.fromName(
                        properties.getSecurity().getProfile());
        String channelAuthOverride = properties.getTransport().getChannelAuth();
        PeerNode.ChannelAuth channelAuth = channelAuthOverride != null
                ? PeerNode.ChannelAuth.valueOf(channelAuthOverride.trim().toUpperCase())
                : profile.sessionAuthentication() ? PeerNode.ChannelAuth.SESSION
                : (profile.envelopeSignatureEveryHop()
                        ? PeerNode.ChannelAuth.SIGNED : PeerNode.ChannelAuth.ATTESTED);
        boolean tlsEnabled = tlsEnabled(properties);
        // gate2-review G2-1: the CA channel mode is a configured posture, not
        // only a programmatic one. It needs a transport that can attest, so a
        // fleet that asks for it without TLS is misconfigured and says so at
        // startup rather than serving every frame unattested.
        boolean requireAttestation = properties.getTransport().getTls().isRequireAttestation();
        TransportBlocks.validate(properties, requireAttestation);
        // SRAD dtls-support DT-H-04: any attesting binding satisfies the rule, a
        // DTLS or QUIC listener as well as TLS.
        boolean attestingBlock = TransportBlocks.anyAttesting(properties);
        if (requireAttestation && !tlsEnabled && !attestingBlock) {
            throw new IllegalStateException(
                    "agentspaces.transport.tls.require-attestation needs an attesting "
                            + "transport: enable agentspaces.transport.tls.enabled, "
                            + "agentspaces.transport.dtls.enabled, or agentspaces.transport.quic.enabled, "
                            + "or select a security profile whose transport is TLS");
        }
        if (requireAttestation && !tlsEnabled && !TransportBlocks.blank(properties.getBind())) {
            throw new IllegalStateException("agentspaces.bind is a plain tcp listener, which cannot attest under"
                    + " agentspaces.transport.tls.require-attestation: enable agentspaces.transport.tls.enabled,"
                    + " or listen on agentspaces.transport.dtls.bind instead");
        }
        PeerNode.Builder builder = PeerNode.builder(identity)
                .time(nodeTime(clock))
                .roles(roles)
                .peerAdInterval(java.time.Duration.ofMillis(properties.getPeerAdIntervalMillis()))
                .lazyPush(properties.isLazyPush())
                .coalesce(properties.getCoalesceMillis() > 0
                        ? java.time.Duration.ofMillis(properties.getCoalesceMillis()) : null)
                .channelAuth(channelAuth)
                .requireAttestation(requireAttestation)
                .probeHashStreams(properties.probeHashStreams()) // RE-T-07
                .audit(properties.audit()) // RE-T-02, annex I.6
                .auditSessions(properties.auditSessions())
                .auditBudget(properties.auditBudget())
                .renewShorteningLog(properties.renewShorteningLog()) // RE-H-01
                .horizon(properties.horizonPerEntry()) // RE-H-04, wire.horizon=1
                .caughtUp(properties.caughtUp()) // SPEC §7.3, srad/replica-caught-up.md §3.3
                .caughtUpStanding(properties.caughtUpStanding()) // §3.5: space.standing and space.catching
                // reviews/LOST-MEMBER-RETIREMENT-2026-11-18.md: retirement on, post-retirement opt-in
                .retirement(properties.getRetirement().isEnabled())
                .postRetirement(properties.getPostRetirement().isEnabled());
        try {
            builder.watchdogEscalation(PeerNode.Escalation.parse(properties.getWatchdog().getEscalation()));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(e.getMessage(), e);
        }
        checkTtls(properties); // EL-E-03: a TTL under 60 s warns, or refuses to start under agentspaces.ttl.strict
        applyProcessBounds(properties, nodeTime(clock)); // EL-O-10: agentspaces.watchdog.*-millis and agentspaces.loop.*
        noteTickMillis(properties); // EL-Q-MNT-02
        if (properties.getRetirement().getAfter() != null) {
            try {
                builder.retireAfter(properties.getRetirement().getAfter());
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("agentspaces.retirement.after: " + e.getMessage(), e);
            }
        }
        // ISSUE-PeerRobustness-2: the keystore directory is the node's state directory, so a
        // member admitted under an invite delegation is still admitted after a restart (R2-1.5),
        // and the application's RelayPolicy bean, when it declares one, judges each relayed frame.
        String stateDirectory = properties.getKeystore();
        if (stateDirectory != null && !stateDirectory.isBlank()) {
            builder.stateDirectory(Path.of(stateDirectory.trim()));
        }
        if (relayPolicy == null && properties.getRelay().getBudgetBytesPerDay() != null
                && properties.getRelay().getBudgetBytesPerDay() > 0) {
            relayPolicy = ai.badmonkey.agentspaces.peering.node.RelayPolicy.dailyBudget(
                    properties.getRelay().getBudgetBytesPerDay());
        }
        if (relayPolicy != null) {
            builder.relayPolicy(relayPolicy);
        }
        // JS-W-11: the relay offload's threshold and retry, settings on the node whatever bindings
        // it registers; a bad value names its key.
        AgentSpacesProperties.Transport.Webrtc.Offload offload = properties.getTransport().getWebrtc().getOffload();
        try {
            builder.relayOffload(new PeerNode.RelayOffload(offload.getFramesPerMinute(), offload.getRetryAfter()));
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new IllegalStateException("agentspaces.transport.webrtc.offload: " + e.getMessage(), e);
        }
        // srad/large-networks-bulk-data.md group R: relay paths are node settings.
        try {
            builder.maxPathHops(properties.getRelay().getMaxPathHops())
                    .pathTtl(properties.getRelay().getPathTtl())
                    .unreachableSignal(properties.getRelay().isUnreachableSignal());
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new IllegalStateException("agentspaces.relay: " + e.getMessage(), e);
        }
        // SPEC §5.6 v0.1.13 (item 9): the CA trust is built before the node, so
        // the node judges presented chains by the same refreshable trust the
        // transport attests with, and may accept CA-rooted revocations.
        AgentSpacesProperties.Transport.Tls tls = properties.getTransport().getTls();
        java.util.function.Supplier<ai.badmonkey.agentspaces.identity.ChannelTrust> caTrust =
                tlsEnabled || attestingBlock ? caTrust(tls, nodeTime(clock)) : null;
        String validator = tls.getRevocationValidator() == null ? "founder"
                : tls.getRevocationValidator().trim().toLowerCase();
        if (!validator.equals("founder") && !validator.equals("founder-or-ca")) {
            throw new IllegalStateException("agentspaces.transport.tls.revocation-validator must be"
                    + " 'founder' or 'founder-or-ca', not '" + tls.getRevocationValidator() + "'");
        }
        if (caTrust != null) {
            builder.channelTrust(caTrust);
        }
        if (validator.equals("founder-or-ca")) {
            if (caTrust == null) {
                throw new IllegalStateException("agentspaces.transport.tls.revocation-validator:"
                        + " founder-or-ca needs the enterprise-CA mode: enable TLS and set"
                        + " agentspaces.transport.tls.trust-store");
            }
            builder.revocationValidator(
                    ai.badmonkey.agentspaces.peering.membership.RevocationRegistry.RevocationValidator.anyOf(
                            ai.badmonkey.agentspaces.peering.membership.RevocationRegistry.RevocationValidator
                                    .founderRooted(),
                            ai.badmonkey.agentspaces.peering.membership.RevocationRegistry.RevocationValidator
                                    .caRooted(caTrust)));
        }
        AgentSpacesProperties.Multicast multicast = properties.getMulticast();
        if (multicast.isEnabled()) {
            builder.multicast(multicastGroup(multicast.getGroup()),
                    Duration.ofMillis(multicast.getIntervalMillis()));
        }
        for (PeerNodeCustomizer customizer : customizers) {
            customizer.customize(builder);
        }
        PeerNode node = builder.build();
        java.util.Map<String, Transport> provided = new java.util.LinkedHashMap<>();
        for (Transport transport : transports) {
            provided.put(transport.scheme(), transport);
        }
        Transport transport;
        if (tlsEnabled) {
            if (provided.containsKey("tls")) {
                transport = provided.remove("tls");
            } else {
                try {
                    transport = tlsTransport(identity, tls, caTrust);
                } catch (java.security.GeneralSecurityException e) {
                    throw new IllegalStateException(
                            "cannot create the TLS channel credential", e);
                }
            }
            // Plain TCP stays registered for dialing peers that advertise it,
            // except in the attested mode: a plaintext channel attests nobody,
            // so dialing one would evict the honest peer at the far end
            // (gate2-review G2-1).
            if (!requireAttestation && !provided.containsKey("tcp")) {
                node.transport(new TcpTransport());
            }
        } else {
            transport = provided.containsKey("tcp") ? provided.remove("tcp") : new TcpTransport();
        }
        // The listener blocks take their scheme's bean, if any, before the rest register.
        java.util.List<TransportBlocks.Block> blocks;
        try {
            blocks = TransportBlocks.build(properties, identity,
                    caTrust == null ? null : servingCredential(tls), caTrust, provided);
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("cannot load agentspaces.transport.tls.key-store", e);
        }
        // Every other application transport dials only; a configurer may listen on it.
        provided.values().forEach(node::transport);
        String bind = properties.getBind();
        String advertise = properties.getAdvertise() == null ? "" : properties.getAdvertise().trim();
        if (!advertise.isEmpty()) {
            int separator = advertise.indexOf("://");
            if (separator > 0) {
                String scheme = advertise.substring(0, separator);
                if (!scheme.equals(transport.scheme())) {
                    throw new IllegalStateException("agentspaces.advertise names the scheme '" + scheme
                            + "' but this peer listens on '" + transport.scheme() + "'");
                }
                advertise = advertise.substring(separator + 3);
            }
            if (bind == null || bind.isBlank()) {
                throw new IllegalStateException("agentspaces.advertise needs agentspaces.bind:"
                        + " a dial-only peer advertises no address");
            }
        }
        if (requireAttestation && !tlsEnabled) {
            // A plain tcp binding attests nobody; the attesting blocks carry this node.
        } else if (bind == null || bind.isBlank()) {
            node.transport(transport);
        } else {
            try {
                if (advertise.isEmpty()) {
                    node.listen(transport, bind.trim());
                } else {
                    node.listen(transport, bind.trim(), advertise);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("cannot bind AgentSpaces node to '"
                        + bind + "'", e);
            }
        }
        TransportBlocks.register(node, blocks);
        for (PeerNodeConfigurer configurer : configurers) {
            configurer.configure(node);
        }
        return node;
    }

    /**
     * The enterprise-CA trust when a trust store is configured (remediation
     * plan §3), its CRL files re-read every {@code crl-refresh} (SPEC §5.6,
     * v0.1.13); null in the self-signed identity-endorsed mode.
     */
    static java.util.function.Supplier<ai.badmonkey.agentspaces.identity.ChannelTrust> caTrust(
            AgentSpacesProperties.Transport.Tls tls, ai.badmonkey.agentspaces.common.time.TimeSource time) {
        if (tls.getTrustStore() == null || tls.getTrustStore().isBlank()) {
            return null;
        }
        try {
            java.util.List<java.security.cert.X509Certificate> authorities =
                    certificatesIn(java.nio.file.Path.of(tls.getTrustStore().trim()),
                            tls.getTrustStorePassword());
            java.util.List<java.nio.file.Path> crlFiles = new java.util.ArrayList<>();
            for (String path : tls.getCrls()) {
                crlFiles.add(java.nio.file.Path.of(path.trim()));
            }
            return new ai.badmonkey.agentspaces.identity.ReloadingChannelTrust(authorities, crlFiles,
                    tls.getCrlRefresh() == null ? Duration.ofMinutes(5) : tls.getCrlRefresh(),
                    tls.isRevocationStrict(), time); // the node's one time source (EL-C-06, §10.35)
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("cannot load the TLS trust store or CRLs", e);
        }
    }

    /**
     * Builds the TLS transport: the enterprise-CA mode over the refreshable
     * trust when one is configured, the self-signed identity-endorsed mode
     * otherwise.
     */
    private static Transport tlsTransport(PeerIdentity identity,
                                          AgentSpacesProperties.Transport.Tls tls,
                                          java.util.function.Supplier<ai.badmonkey.agentspaces.identity.ChannelTrust> trust)
            throws java.security.GeneralSecurityException {
        if (trust == null) {
            return new TlsTcpTransport(identity);
        }
        return TlsTcpTransport.withRefreshableTrust(identity, servingCredential(tls), trust);
    }

    /**
     * The CA-issued credential from {@code agentspaces.transport.tls.key-store},
     * presented by every attesting binding; null keeps the identity-endorsed
     * certificate.
     */
    private static ai.badmonkey.agentspaces.identity.ServingCredential servingCredential(
            AgentSpacesProperties.Transport.Tls tls) throws java.security.GeneralSecurityException {
        if (tls.getKeyStore() == null || tls.getKeyStore().isBlank()) {
            return null;
        }
        return ai.badmonkey.agentspaces.identity.ServingCredential.fromKeyStore(
                java.nio.file.Path.of(tls.getKeyStore().trim()),
                tls.getKeyStorePassword() == null ? new char[0] : tls.getKeyStorePassword().toCharArray());
    }

    private static java.util.List<java.security.cert.X509Certificate> certificatesIn(
            java.nio.file.Path path, String password)
            throws java.security.GeneralSecurityException {
        try (java.io.InputStream in = java.nio.file.Files.newInputStream(path)) {
            java.security.KeyStore store = java.security.KeyStore.getInstance(
                    path.getFileName().toString().endsWith(".jks") ? "JKS" : "PKCS12");
            store.load(in, password == null ? null : password.toCharArray());
            java.util.List<java.security.cert.X509Certificate> certificates =
                    new java.util.ArrayList<>();
            java.util.Enumeration<String> aliases = store.aliases();
            while (aliases.hasMoreElements()) {
                java.security.cert.Certificate certificate =
                        store.getCertificate(aliases.nextElement());
                if (certificate instanceof java.security.cert.X509Certificate x509) {
                    certificates.add(x509);
                }
            }
            if (certificates.isEmpty()) {
                throw new java.security.GeneralSecurityException(
                        "no certificates in trust store " + path);
            }
            return certificates;
        } catch (java.io.IOException e) {
            throw new java.security.GeneralSecurityException(
                    "cannot read trust store " + path, e);
        }
    }

    /** The effective TLS decision: the profile's posture unless overridden. */
    private static boolean tlsEnabled(AgentSpacesProperties properties) {
        Boolean override = properties.getTransport().getTls().getEnabled();
        return override != null ? override
                : ai.badmonkey.agentspaces.api.security.SecurityProfile
                        .fromName(properties.getSecurity().getProfile()).tlsTransport();
    }

    /**
     * The fluent facade over every configured group and space (spec §10.2).
     * Per group: join (by founding string or by verified GroupId URI, §10.1),
     * discovery sized for the node's roles, one {@link BlockExchange} so bulk
     * payloads travel content-addressed (§6.1a), every configured space built
     * over it, advertised, admission-controlled, and registered with its
     * writer id (§7.5), then the enabled capability providers on the group's
     * {@link CapabilityRuntime} (§10.5).
     *
     * @param properties the starter configuration
     * @param node       the peer node
     * @param identity   the peer identity
     * @return the facade, groups joined and spaces attached
     * @see #agentSpaces(AgentSpacesProperties, PeerNode, PeerIdentity, Authorizers)
     */
    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity) {
        return agentSpaces(properties, node, identity,
                agentSpacesAuthorizers(properties, identity));
    }

    /**
     * The fluent facade, with the profile's {@link Authorizers} threaded in
     * (TODO-EFG §4): each joined group's authorizer is rooted in its
     * membership (or the shared OIDC authorizer), the key-wrap provider serves
     * the content key under {@code KEY_HOLDER}, spaces configured with
     * {@code admission: authorizer} ask {@code SPACE_WRITE}/{@code SPACE_TAKE},
     * and under the OIDC profiles the node's credential-hint listener feeds
     * members' tokens to the authorizer and this node's own token is presented.
     * The three-argument overload builds a fresh holder and is the
     * programmatic convenience; under Spring this is the bean.
     *
     * @param properties  the starter configuration
     * @param node        the peer node
     * @param identity    the peer identity
     * @param authorizers the profile's authorizer selection
     * @return the facade, groups joined and spaces attached
     */
    /**
     * The agent identity factory {@code agentspaces.identity.agent-keys} selects
     * (QA4 A4-7 phase 3): {@code peer} binds agents under the peer key,
     * {@code subordinate} gives each a peer-certified key of its own.
     */
    static java.util.function.Function<String, ai.badmonkey.agentspaces.api.spi.AgentIdentity> agentIdentities(
            AgentSpacesProperties properties, PeerIdentity identity) {
        return agentIdentities(properties, identity, ai.badmonkey.agentspaces.common.time.TimeSource.system());
    }

    /**
     * As {@link #agentIdentities(AgentSpacesProperties, PeerIdentity)}, on the
     * fabric's clock: {@code subordinate} agents get renewing certificates
     * (SPEC §4.2, v0.1.13) of {@code agentspaces.identity.agent-certificate-ttl}
     * (default 24h), re-issued at half-life, so they run indefinitely.
     */
    static java.util.function.Function<String, ai.badmonkey.agentspaces.api.spi.AgentIdentity> agentIdentities(
            AgentSpacesProperties properties, PeerIdentity identity, InstantSource clock) {
        String mode = properties.getIdentity().getAgentKeys();
        if (mode == null || mode.isBlank() || "peer".equalsIgnoreCase(mode.trim())) {
            String keystore = properties.getIdentity().getAgentKeystore();
            if (keystore != null && !keystore.isBlank()) {
                throw new IllegalStateException("agentspaces.identity.agent-keystore is set but"
                        + " agentspaces.identity.agent-keys is 'peer': peer-signed agents have no"
                        + " keys to persist; set agent-keys: subordinate or remove agent-keystore");
            }
            return identity::agentIdentity;
        }
        String keystore = properties.getIdentity().getAgentKeystore();
        boolean persisted = keystore != null && !keystore.isBlank();
        if ("subordinate".equalsIgnoreCase(mode.trim())) {
            java.time.Duration ttl = properties.getIdentity().getAgentCertificateTtl();
            if (persisted) {
                // SPEC §4.2 v0.1.13 (B5): each agent's key persists in the keystore,
                // so the agent keeps its attested identity across restarts.
                ai.badmonkey.agentspaces.identity.AgentKeystore agents =
                        ai.badmonkey.agentspaces.identity.AgentKeystore.at(
                                java.nio.file.Path.of(keystore.trim()));
                // The X25519 pair persists too, and is certified alongside, so key-wrap
                // holders can seal content keys to the agent itself (SPEC §11a.2, D5).
                return name -> identity.renewingSubordinate(name,
                        agents.signingKeys(identity.peerId(), name),
                        agents.encryptionKeys(identity.peerId(), name), ttl, clock);
            }
            return name -> identity.renewingSubordinate(name,
                    ai.badmonkey.agentspaces.common.crypto.Ed25519.generate(),
                    ai.badmonkey.agentspaces.common.crypto.X25519.generate(), ttl, clock);
        }
        throw new IllegalStateException("agentspaces.identity.agent-keys must be 'peer' or"
                + " 'subordinate', not '" + mode + "'");
    }

    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers) {
        return agentSpaces(properties, node, identity, authorizers, new HashingEmbedder());
    }

    /**
     * The embedder semantic discovery ranks with. The default is the model-free
     * {@link HashingEmbedder}; declare an {@link Embedder} bean (agentspaces-springai
     * provides one over a Spring AI {@code EmbeddingModel}) to rank with a model.
     * Every peer in a group should use the same one (SPEC §8).
     *
     * @return the embedder
     */
    @Bean
    @ConditionalOnMissingBean
    public Embedder agentSpacesEmbedder() {
        return new HashingEmbedder();
    }

    /**
     * The fluent facade as the bean: the four-argument form, with the
     * application's {@link Embedder} behind semantic discovery.
     *
     * @param properties  the starter configuration
     * @param node        the peer node
     * @param identity    the peer identity
     * @param authorizers the profile's authorizer selection
     * @param embedder    the embedder semantic discovery ranks with
     * @return the facade, groups joined and spaces attached
     */
    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder) {
        return agentSpaces(properties, node, identity, authorizers, embedder, ai.badmonkey.agentspaces.common.time.TimeSource.system());
    }

    /**
     * The fluent facade as the bean: the five-argument form on the context's clock.
     *
     * @param properties  the starter configuration
     * @param node        the peer node
     * @param identity    the peer identity
     * @param authorizers the profile's authorizer selection
     * @param embedder    the embedder semantic discovery ranks with
     * @param clock       the fabric's clock
     * @return the facade, groups joined and spaces attached
     */
    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock) {
        return agentSpaces(properties, node, identity, authorizers, embedder, clock,
                agentSpacesAgentIdentities(properties, identity, clock));
    }

    /**
     * The agent identity factory {@code agentspaces.identity.*} selects (SPEC
     * §4.2, v0.1.13): peer-signed agents, renewing subordinate keys, or
     * renewing keys persisted in {@code agent-keystore}. Declare an
     * {@link ai.badmonkey.agentspaces.agent.AgentIdentityFactory} bean to supply
     * identities another way (an HSM, a secrets manager).
     *
     * @param properties the starter configuration
     * @param identity   the peer identity
     * @param clock      the fabric's clock
     * @return the factory
     */
    @Bean
    @ConditionalOnMissingBean
    public ai.badmonkey.agentspaces.agent.AgentIdentityFactory agentSpacesAgentIdentities(
            AgentSpacesProperties properties, PeerIdentity identity, InstantSource clock) {
        java.util.function.Function<String, ai.badmonkey.agentspaces.api.spi.AgentIdentity> chosen =
                agentIdentities(properties, identity, clock);
        return chosen::apply;
    }

    /**
     * The fluent facade with the agent identity factory and no application
     * schema registry: cards and spaces use the default
     * {@code <fqcn>#v1} names.
     *
     * @param properties  the starter configuration
     * @param node        the peer node
     * @param identity    the peer identity
     * @param authorizers the profile's authorizer selection
     * @param embedder    the embedder semantic discovery ranks with
     * @param clock       the fabric's clock
     * @param agents      the agent identity factory
     * @return the facade, groups joined and spaces attached
     */
    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock,
                                   ai.badmonkey.agentspaces.agent.AgentIdentityFactory agents) {
        return agentSpacesWithRegistry(properties, node, identity, authorizers, embedder, clock,
                agents, null);
    }

    /**
     * The fluent facade as the bean: when the application declares a
     * {@link SchemaRegistry} bean (ISSUE-WorkflowShape §9.1), every space the
     * starter builds and every group's binder share it, so cards name exactly
     * what the spaces write; absent, the default names.
     *
     * @param properties     the starter configuration
     * @param node           the peer node
     * @param identity       the peer identity
     * @param authorizers    the profile's authorizer selection
     * @param embedder       the embedder semantic discovery ranks with
     * @param clock          the fabric's clock
     * @param agents         the agent identity factory
     * @param schemaRegistry the application's schema registry bean, if any
     * @param locators       the application's bootstrap locators
     * @param chains         the application's chain factory, if any
     * @param pieceStores    the application's content-store backends
     * @param pdts           the holder the persistent-tree facades register with (PD-C-02)
     * @param grantSources   the application's role grant sources for warranted groups (srad/authorization.md AZ-J-02)
     * @return the facade, groups joined and spaces attached
     */
    @Bean
    @ConditionalOnMissingBean
    public AgentSpaces agentSpaces(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock,
                                   ai.badmonkey.agentspaces.agent.AgentIdentityFactory agents,
                                   ObjectProvider<SchemaRegistry> schemaRegistry,
                                   ObjectProvider<BeaconLocator> locators,
                                   ObjectProvider<BootstrapChainFactory> chains,
                                   ObjectProvider<ai.badmonkey.agentspaces.content.PieceStore> pieceStores,
                                   Pdts pdts,
                                   ObjectProvider<ai.badmonkey.agentspaces.peering.warrants.GrantSource> grantSources,
                                   ObjectProvider<WarrantsSeed> warrantsSeeds) {
        grantSources(grantSources.orderedStream().toList()); // AZ-J-02: collected like the locators
        warrantsSeeds(warrantsSeeds.orderedStream().toList()); // MF-5: a founder's book roles before its spaces
        List<ai.badmonkey.agentspaces.content.PieceStore> hosted = pieceStores.orderedStream().toList();
        if (!hosted.isEmpty()) {
            // LB-T-07: PieceStore beans join every group's swarm by kind.
            pieceStores(group -> hosted);
        }
        return agentSpacesWithRegistry(properties, node, identity, authorizers, embedder, clock,
                agents, schemaRegistry.getIfAvailable(), locators.orderedStream().toList(),
                chains.getIfAvailable(BootstrapChainFactory::defaults), pdts);
    }

    /**
     * The fluent facade over an explicit schema registry, for programmatic use.
     *
     * @param properties     the starter configuration
     * @param node           the peer node
     * @param identity       the peer identity
     * @param authorizers    the profile's authorizer selection
     * @param embedder       the embedder semantic discovery ranks with
     * @param clock          the fabric's clock
     * @param agents         the agent identity factory
     * @param schemaRegistry the registry spaces and binders share, or null for
     *                       the default names
     * @return the facade, groups joined and spaces attached
     */
    public AgentSpaces agentSpacesWithRegistry(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock,
                                   ai.badmonkey.agentspaces.agent.AgentIdentityFactory agents,
                                   SchemaRegistry schemaRegistry) {
        return agentSpacesWithRegistry(properties, node, identity, authorizers, embedder, clock,
                agents, schemaRegistry, List.of(), BootstrapChainFactory.defaults());
    }

    /**
     * The facade with the application's bootstrap beans (SRAD DB-C-01,
     * DB-C-02): each group joins through the locator its
     * {@link BootstrapChainFactory} composes from the configured seeds and the
     * {@link BeaconLocator} beans that apply to it.
     *
     * @param properties     the properties
     * @param node           the node
     * @param identity       the peer identity
     * @param authorizers    the authorizers
     * @param embedder       the embedder
     * @param clock          the clock
     * @param agents         the agent identity factory
     * @param schemaRegistry the schema registry, or null
     * @param locators       application locators, in order
     * @param chains         the chain factory
     * @return the facade
     */
    public AgentSpaces agentSpacesWithRegistry(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock,
                                   ai.badmonkey.agentspaces.agent.AgentIdentityFactory agents,
                                   SchemaRegistry schemaRegistry,
                                   List<BeaconLocator> locators,
                                   BootstrapChainFactory chains) {
        return agentSpacesWithRegistry(properties, node, identity, authorizers, embedder, clock,
                agents, schemaRegistry, locators, chains, new Pdts());
    }

    /**
     * The facade with the persistent-tree holder (srad/agentspaces-pdt.md
     * PD-C-02): when {@code agentspaces.pdt.enabled} is true, each group's
     * {@code Pdt} is built before its content swarm (the swarm takes the
     * facade's tree store), attached after, and registered with {@code pdts}
     * under the group's name; its tick and close join the group's.
     *
     * @param properties     the properties
     * @param node           the node
     * @param identity       the peer identity
     * @param authorizers    the authorizers
     * @param embedder       the embedder
     * @param clock          the clock
     * @param agents         the agent identity factory
     * @param schemaRegistry the schema registry, or null
     * @param locators       application locators, in order
     * @param chains         the chain factory
     * @param pdts           the holder the facades register with
     * @return the facade
     */
    public AgentSpaces agentSpacesWithRegistry(AgentSpacesProperties properties, PeerNode node,
                                   PeerIdentity identity, Authorizers authorizers, Embedder embedder,
                                   InstantSource clock,
                                   ai.badmonkey.agentspaces.agent.AgentIdentityFactory agents,
                                   SchemaRegistry schemaRegistry,
                                   List<BeaconLocator> locators,
                                   BootstrapChainFactory chains,
                                   Pdts pdts) {
        Objects.requireNonNull(pdts, "pdts");
        AgentSpaces spaces = new AgentSpaces(identity, clock, agents);
        if (schemaRegistry != null) {
            // Before any group registers, so every group's binder gets it.
            spaces.schemaRegistry(schemaRegistry);
        }
        CborCodec codec = CborCodec.defaultCodec();
        Set<PeerAdvertisement.PeerRole> roles = rolesOf(properties);
        AgentId writer = identity.agent("app");
        // The token channel first, so members admitted during the joins below
        // have their hints ingested (TODO-EFG §4).
        authorizers.attach(node);
        for (AgentSpacesProperties.Group groupConfig : properties.getGroups()) {
            List<BeaconLocator> forGroup = new ArrayList<>();
            forGroup.add(SeedsLocator.of(groupConfig.getSeeds()));
            for (BeaconLocator locator : locators) {
                if (locator.appliesTo(groupConfig.getName())) {
                    forGroup.add(locator); // the node asks by the configured name too (join below)
                }
            }
            if (properties.getMulticast().isEnabled()) {
                forGroup.add(new ai.badmonkey.agentspaces.peering.bootstrap.MulticastLocator(node));
            }
            // ISSUE-BootstrapRobustness FR-1: the composed chain is what the node
            // asks, so the pre-join check reads it, not the list it was built from.
            BeaconLocator composed = chains.chainFor(groupConfig, forGroup);
            // srad/authorization.md §3.7: a warranted group advertises wire.authz=1, requires it of every candidate
            // and carries this peer's grants before it joins, so its first write is judged correctly (AZ-J-01, J-08)
            boolean warranted = groupConfig.getAuthz() != null && groupConfig.getAuthz().warranted();
            List<ai.badmonkey.agentspaces.api.warrants.RoleGrant> sourced = List.of();
            if (warranted) {
                sourced = ai.badmonkey.agentspaces.space.warrants.GroupWarrants.prepare(node,
                        warrantedGroupId(groupConfig), grantSourcesFor(groupConfig));
            }
            GroupRuntime runtime = join(node, groupConfig, composed, canLocate(composed), identity);
            authorizers.register(groupConfig.getName(), runtime);
            ai.badmonkey.agentspaces.space.warrants.GroupWarrants warrants = null;
            if (warranted) {
                if (runtime.founding().isEmpty()) {
                    throw new IllegalStateException("group '" + groupConfig.getName() + "' sets authz.mode: warrants"
                            + " but was joined without a signed founding; only a signed founding roots the warrants");
                }
                warrants = ai.badmonkey.agentspaces.space.warrants.GroupWarrants.create(node, runtime, identity, clock,
                        sourced, groupConfig.getAuthz().getCredentialHints());
                warrants.index().maxProvedPeers(groupConfig.getAuthz().getMaxProvedPeers()); // D64
                warrants.ownCredential(groupConfig.getJoinCredential());
                ai.badmonkey.agentspaces.space.warrants.GroupWarrants bound = warrants;
                authorizers.warrant(groupConfig.getName(), bound::authorizer);
            }
            Authorizer authorizer = authorizers.forGroup(groupConfig.getName());
            DiscoveryService discovery = discoveryFor(properties.getDiscovery(), runtime, codec,
                    identity.peerId(), clock, roles);
            AgentSpaces.GroupContext context = spaces.register(
                    groupConfig.getName(), runtime.id(), runtime, discovery);
            context.binder().ttlFloor(ttlFloor(properties)); // EL-E-03 for the verb annotations' leases
            context.binder().holdLimit(properties.getWatchdog().getHoldLimit()); // §10.16; unset: no limit
            BlockExchange blocks = buildBlocks(properties.getBlocks(), runtime, codec, clock, groupConfig.getName());
            GroupKey contentKey = contentKeyOf(groupConfig);
            if (properties.getMulticast().isSeal() && contentKey != null) {
                // SPEC §10.1 v0.1.19: this group's beacon datagrams travel sealed under its content key.
                node.beaconKey(runtime.id(), contentKey.rawBytes());
            }
            // SPEC §11a.3 v0.1.13: one ring per group, shared by its spaces, so a
            // rotation reaches every space at once; persisted with the keystore.
            /**
             * The group's content-key ring (SPEC §11a.3, v0.1.13), epoch 0 being the
             * configured key: restored from and saved to
             * {@code <keystore>/content-keys/<group>.ring} when a keystore is set, so
             * rotated epochs survive restarts. Null when the group is unencrypted.
             */
            GroupKeyRing ring = contentKeyRing(properties, groupConfig, runtime, contentKey, codec);
            if (warrants != null) {
                // AZ-J-03: the warrants space is attached before every other space of the group
                AgentSpacesProperties.SpaceDef warrantsDef = new AgentSpacesProperties.SpaceDef();
                warrantsDef.setName(ai.badmonkey.agentspaces.api.warrants.WarrantRules.SPACE);
                // D49: the space decodes books and grants from its first frame, before attach reads them
                ReplicatedSpace warrantsSpace = buildSpace(runtime, identity, warrantsDef, blocks, discovery, ring,
                        authorizer, clock, ai.badmonkey.agentspaces.space.warrants.GroupWarrants.schemaRegistry(),
                        null, 0, 0);
                warrants.attach(warrantsSpace);
                context.space(ai.badmonkey.agentspaces.api.warrants.WarrantRules.SPACE, warrantsSpace, writer);
                context.warrants(warrants);
                // MF-5 (task c2c9df40): the seed's roles and grants are in force before any application space exists
                foundBook(warrants, groupConfig, runtime, identity, warrantsSeeds);
            }
            // srad/large-networks-bulk-data.md §7.2: the content swarm before the application
            // spaces, so each of them can escalate a large payload to it (LB-E-02).
            ai.badmonkey.agentspaces.content.Content content = null;
            ai.badmonkey.agentspaces.api.spi.BulkPayloads bulk = null;
            long escalateAbove = 0;
            // srad/agentspaces-pdt.md §7.2, PD-C-02: the trees ride the swarm, so the facade
            // and its node store exist before the swarm is built and attach to it after.
            ai.badmonkey.agentspaces.pdt.Pdt pdt = null;
            if (properties.getPdt().isEnabled()) {
                if (!properties.getContent().isEnabled()) {
                    throw new IllegalStateException("agentspaces.pdt.enabled=true needs"
                            + " agentspaces.content.enabled=true: the trees ride the content swarm");
                }
                AgentSpacesProperties.SpaceDef refDef = new AgentSpacesProperties.SpaceDef();
                refDef.setName(properties.getPdt().getSpace());
                ReplicatedSpace refSpace = buildSpace(runtime, identity, refDef, blocks, discovery,
                        ring, authorizer, clock, schemaRegistry, null, 0, 0);
                pdt = pdts.build(properties.getPdt(), groupConfig.getName(), refSpace, clock, ring, discovery,
                        properties.getStore().getChallengeDeadline(), identity);
            }
            // srad/agentspaces-pdt2.md §7.2, P2-S-10: a store needs the swarm, which then reads the level-2 forms,
            // and the facade; a host that builds the facades itself (Micronaut) builds its stores too
            if (properties.getStore().isEnabled() && !properties.getContent().isEnabled()) {
                throw new IllegalStateException("agentspaces.store.enabled=true needs agentspaces.content.enabled=true"
                        + " and agentspaces.pdt.enabled=true: a store holds trees and artifacts on the content swarm");
            }
            if (properties.getStore().isEnabled() && pdt == null && !pdts.resolvesStores()) {
                throw new IllegalStateException("agentspaces.store.enabled=true needs agentspaces.pdt.enabled=true:"
                        + " a store pins and holds trees through the group's Pdt facade");
            }
            if (properties.getContent().isEnabled()) {
                if (!properties.getCapabilities().isEnabled()) {
                    throw new IllegalStateException("agentspaces.content.enabled=true needs"
                            + " agentspaces.capabilities.enabled=true: the swarm is a capability");
                }
                AgentSpacesProperties.SpaceDef contentDef = new AgentSpacesProperties.SpaceDef();
                contentDef.setName(properties.getContent().getSpace());
                ReplicatedSpace contentSpace = buildSpace(runtime, identity, contentDef, blocks, discovery,
                        ring, authorizer, clock, schemaRegistry, null, 0, 0);
                content = buildContent(properties.getContent(), groupConfig.getName(), context.pipes(), runtime,
                        contentSpace, identity, codec, clock, blocks, ring, authorizer,
                        hostPieceStores.apply(groupConfig.getName()), discovery,
                        // a host that builds its own facade (Micronaut, PD-C-03) hands the holder its tree store,
                        // over the group's node store, sealed for sealed-nodes (PDT 2 phase 7, P2-X-04)
                        pdt == null ? pdts.treeStoreFor(groupConfig.getName(), ring).orElse(null) : pdt.treeStore(),
                        properties.getStore().isEnabled() ? ai.badmonkey.agentspaces.content.Content.PDT_LEVEL : 1);
                // SPEC §6.1a.5 (v0.1.32): the swarm takes the parts documents of this group's large cards
                discovery.spillStore(new ai.badmonkey.agentspaces.content.ContentSpillStore(content));
                bulk = new ai.badmonkey.agentspaces.content.SpacePayloads(content);
                escalateAbove = properties.getContent().getEscalateAbove();
                if (pdt != null) {
                    pdts.register(groupConfig.getName(), pdt, content, runtime, node);
                    if (properties.getStore().isEnabled()) {
                        pdts.stores().register(properties.getStore(), groupConfig.getName(), pdt, discovery, identity, clock,
                                authorizer, runtime, node);
                    }
                }
            }
            // PDT 2 phase 7, P2-X-04: a host that builds its facade after this wiring (Micronaut) has trees too,
            // which its spaces and binder reach through the holder's deferred seams once it adopts the facade
            boolean trees = pdt != null || (pdts.resolvesStores() && content != null);
            if (trees) {
                // PDT 2 phase 7, P2-X-03: @PdtRef sites resolve through the group's facade when a bean binds
                context.binder().refs(pdts.refsFor(groupConfig.getName()));
            }
            Map<String, AgentSpacesProperties.PersistentTrees.SpaceEscalation> escalations =
                    pdts.escalations(properties.getPdt());
            final ai.badmonkey.agentspaces.pdt.Pdt groupPdt = pdt;
            final ai.badmonkey.agentspaces.api.spi.BulkPayloads groupBulk = bulk;
            final long groupAbove = escalateAbove;
            final boolean groupTrees = trees;
            java.util.function.Function<AgentSpacesProperties.SpaceDef, ReplicatedSpace> spaceOf = spaceDef -> {
                // srad/agentspaces-pdt.md §3.7, PD-E-01, PD-E-06: a space named under
                // agentspaces.pdt.spaces escalates through the persistent trees, unsealed, with
                // the flat swarm as its fallback unless it requires the trees.
                AgentSpacesProperties.PersistentTrees.SpaceEscalation escalation = escalations.get(spaceDef.getName());
                if (escalation != null && escalation.getEscalateAbove() > 0 && !groupTrees) {
                    throw new IllegalStateException("agentspaces.pdt.spaces." + spaceDef.getName()
                            + ".escalate-above needs agentspaces.pdt.enabled=true");
                }
                ai.badmonkey.agentspaces.api.spi.BulkPayloads spaceBulk = groupBulk;
                long spaceAbove = groupAbove;
                ai.badmonkey.agentspaces.api.spi.BulkPayloads fallback = null;
                boolean treesRequired = false;
                boolean sealBefore = true;
                if (escalation != null && escalation.getEscalateAbove() > 0) {
                    spaceBulk = groupPdt != null ? groupPdt.payloads() : pdts.payloadsFor(groupConfig.getName());
                    spaceAbove = escalation.getEscalateAbove();
                    fallback = escalation.isRequire() ? null : groupBulk;
                    treesRequired = escalation.isRequire();
                    sealBefore = false;
                }
                return buildSpace(runtime, identity, spaceDef, blocks, discovery, ring,
                        authorizer, clock, schemaRegistry, spaceBulk, spaceAbove,
                        properties.getBlocks().getMaxPayload(), sealBefore, fallback, treesRequired);
            };
            for (AgentSpacesProperties.SpaceDef spaceDef : groupConfig.getSpaces()) {
                context.space(spaceDef.getName(), spaceOf.apply(spaceDef), writer);
            }
            // A space opened while the peer runs (GroupContext.open) is built as a configured one with the
            // default settings, so a peer joins a space another member created without restarting.
            context.opener(name -> {
                AgentSpacesProperties.SpaceDef def = new AgentSpacesProperties.SpaceDef();
                def.setName(name);
                return spaceOf.apply(def);
            }, writer);
            if (properties.getCapabilities().isEnabled()) {
                registerCapabilities(properties.getCapabilities(), context, runtime,
                        discovery, identity, codec, clock, blocks, ring, groupConfig,
                        authorizer, embedder, peerEncryptionKeys(properties), schemaRegistry, content);
            }
            if (properties.getTransport().getWebrtc().isEnabled()
                    && TransportBlocks.present(TransportBlocks.WEBRTC_CLASS)) {
                // JS-N-02: the webrtc binding's signalling pipe on this group's capability pipes.
                WebRtcBlocks.attach(node, runtime, context);
            }
        }
        return spaces;
    }

    /**
     * The selected {@link Authorizer} as a bean (TODO-EFG §4): the
     * {@code OidcAuthorizer} under the OIDC profiles; under the membership
     * profiles the sole group's {@code MembershipAuthorizer}, or a union over
     * the groups when several are configured ({@link Authorizers#primary()};
     * use {@link Authorizers#forGroup(String)} for one group's). Pass it to
     * {@code RaftLog}, {@code DataQueryClient}, and {@code ConnectorRuntime},
     * which the starter does not wire itself.
     *
     * @param authorizers the holder
     * @param spaces      the facade (ordering: the groups must have joined)
     * @return the authorizer
     */
    @Bean
    @ConditionalOnMissingBean
    public Authorizer agentSpacesAuthorizer(Authorizers authorizers, AgentSpaces spaces) {
        return authorizers.primary();
    }

    /**
     * The holder of the persistent-tree facades (srad/agentspaces-pdt.md
     * PD-C-02), one {@code Pdt} per group once {@code agentspaces.pdt.enabled}
     * is true and the groups have joined; empty otherwise. It carries the
     * application's {@link ai.badmonkey.agentspaces.pdt.NodeStore} bean, which
     * replaces the store {@code agentspaces.pdt.store.kind} names, and its
     * {@link PdtMergeFunction} beans, registered on every facade (PD-R-05).
     *
     * @param stores        the application's node store bean, if any
     * @param merges        the application's merge functions
     * @param storePolicies the application's {@code StorePolicy} bean, if any (PDT 2 phase 3)
     * @return the holder
     */
    @Bean
    @ConditionalOnMissingBean
    public Pdts agentSpacesPdts(ObjectProvider<ai.badmonkey.agentspaces.pdt.NodeStore> stores,
                                ObjectProvider<PdtMergeFunction> merges,
                                ObjectProvider<ai.badmonkey.agentspaces.store.StorePolicy> storePolicies) {
        Pdts pdts = new Pdts(stores.getIfAvailable(), merges.orderedStream().toList());
        // PDT 2 phase 3, P2-Q-MNT-01: a StorePolicy bean replaces the policy agentspaces.store.* builds
        pdts.stores().userPolicy(storePolicies.getIfAvailable());
        return pdts;
    }

    /**
     * The sole group's persistent-tree facade as a bean (PD-C-02), the way the
     * primary {@link Authorizer} is: present when {@code agentspaces.pdt.enabled}
     * is true; with several groups use {@link Pdts#forGroup(String)}.
     *
     * @param pdts   the holder
     * @param spaces the facade (ordering: the groups must have joined)
     * @return the facade
     */
    @Bean
    @ConditionalOnMissingBean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "agentspaces.pdt", name = "enabled",
            havingValue = "true")
    public ai.badmonkey.agentspaces.pdt.Pdt agentSpacesPdt(Pdts pdts, AgentSpaces spaces) {
        return pdts.primary();
    }

    /**
     * The {@link ai.badmonkey.agentspaces.console.DirectiveGate} factory: workers attach gates
     * that obey whichever peers the group's authorizer permits
     * {@code DIRECTIVE_ISSUER}, without naming the console's PeerID.
     *
     * @param authorizers the holder
     * @param spaces      the facade
     * @return the factory
     */
    @Bean
    @ConditionalOnMissingBean
    public DirectiveGates agentSpacesDirectiveGates(Authorizers authorizers, AgentSpaces spaces) {
        return new DirectiveGates(authorizers, spaces);
    }

    /**
     * The constraint gate per group (ISSUE-Constraints FR-10): created only when {@code agentspaces.rules.gate}
     * is true; installs the gate in each group's binder, watches the group's spaces, and sets the
     * {@code rules.gate=true} hint.
     */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "agentspaces.rules", name = "gate",
            havingValue = "true")
    public ConstraintGates agentSpacesConstraintGates(AgentSpaces spaces, AgentSpacesProperties properties,
                                                      Authorizers authorizers, PeerNode node, PeerIdentity identity,
                                                      InstantSource clock) {
        return new ConstraintGates(spaces, properties, authorizers, node, identity, clock);
    }

    /**
     * Says so when rule books are required but no gate runs to require them (srad/springai-callback-updates.md SCU-R-01,
     * review finding 12): {@code agentspaces.rules.require.*} needs {@code agentspaces.rules.gate=true}, and without it
     * the types the operator meant to fail closed are not judged at all.
     */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "agentspaces.rules", name = "gate",
            havingValue = "false", matchIfMissing = true)
    public RequiredBooksWithoutGate agentSpacesRequiredBooksWithoutGate(AgentSpacesProperties properties) {
        return new RequiredBooksWithoutGate(properties.getRules().getRequire().keySet());
    }

    /** Logs, once at startup, that required rule books have no gate to require them (review finding 12). */
    public static final class RequiredBooksWithoutGate {
        RequiredBooksWithoutGate(java.util.Set<String> books) {
            if (!books.isEmpty()) {
                System.getLogger(AgentSpacesAutoConfiguration.class.getName()).log(System.Logger.Level.WARNING,
                        "agentspaces.rules.require names " + books + " but agentspaces.rules.gate is not true: no gate"
                                + " runs, so nothing is required; set agentspaces.rules.gate=true");
            }
        }
    }

    /** The flow reconciler per group (ISSUE-FlowManifest FR-2): created only when {@code agentspaces.flows.reconcile} is true. */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "agentspaces.flows", name = "reconcile",
            havingValue = "true")
    public FlowReconcilers agentSpacesFlowReconcilers(AgentSpaces spaces, AgentSpacesProperties properties,
                                                      Authorizers authorizers, PeerNode node, PeerIdentity identity,
                                                      InstantSource clock) {
        return new FlowReconcilers(spaces, properties, authorizers, node, identity, clock);
    }

    /**
     * Readiness follows the node's membership (reviews/LOST-MEMBER-RETIREMENT-2026-11-18.md): REFUSING_TRAFFIC while
     * the node is isolated in a group, ACCEPTING_TRAFFIC once none is; liveness untouched. On by default, off with
     * {@code agentspaces.health.refuse-traffic-when-isolated=false}.
     */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "agentspaces.health",
            name = "refuse-traffic-when-isolated", havingValue = "true", matchIfMissing = true)
    public MembershipReadiness agentSpacesMembershipReadiness(PeerNode node,
                                                              org.springframework.context.ApplicationEventPublisher events) {
        return new MembershipReadiness(node, events);
    }

    /**
     * Liveness follows the node loop (srad/agentspaces-event-loop.md decision 4 (i), EL-H-08): BROKEN when the
     * watchdog escalates this node's own loop, so the supervisor restarts the process. Membership and isolation never
     * touch liveness ({@link MembershipReadiness}).
     */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
    public LoopLiveness agentSpacesLoopLiveness(PeerNode node,
                                                org.springframework.context.ApplicationEventPublisher events) {
        return new LoopLiveness(node, events);
    }

    /**
     * Wires the shipped capability providers into one group (spec §10.5):
     * an explicit {@link CapabilityRuntime} registered through
     * {@link AgentSpaces#register(String, CapabilityRuntime)}, then each
     * enabled provider through the context so typed clients resolve locally.
     */
    private static void registerCapabilities(AgentSpacesProperties.Capabilities config,
                                             AgentSpaces.GroupContext context,
                                             GroupRuntime runtime, DiscoveryService discovery,
                                             PeerIdentity identity, CborCodec codec,
                                             InstantSource clock, BlockExchange blocks,
                                             GroupKeyRing contentKey,
                                             AgentSpacesProperties.Group groupConfig,
                                             Authorizer authorizer,
                                             Embedder embedder,
                                             java.security.KeyPair encryptionKeys,
                                             SchemaRegistry schemas,
                                             ai.badmonkey.agentspaces.content.Content content) {
        if (config.isOrderedLog()) {
            throw new IllegalStateException("agentspaces.capabilities.ordered-log=true: the"
                    + " ordered log runs over a fixed member set the starter cannot infer;"
                    + " register a @ProvidesCapability bean wrapping RaftLog with the"
                    + " members instead");
        }
        AgentSpaces.GroupContext group = context.capabilities(
                new CapabilityRuntime(runtime, discovery, identity));
        CapabilityPipes pipes = group.pipes();
        if (content != null) {
            group.provide(content); // aspace:cap/content-swarm (srad/large-networks-bulk-data.md)
        }
        if (config.isAggregate()) {
            group.provide(new PushSumAggregate(pipes, runtime.sampler(), identity.peerId(),
                    codec, clock));
        }
        if (config.isVote()) {
            String votesName = config.getVotesSpace() == null
                    || config.getVotesSpace().isBlank() ? "votes" : config.getVotesSpace().trim();
            ai.badmonkey.agentspaces.api.space.Space votes;
            if (group.spaceNames().contains(votesName)) {
                votes = group.space(votesName);
            } else {
                // A private space: not registered with the group, so it neither
                // shows in spaceNames() nor disturbs sole-space inference.
                AgentSpacesProperties.SpaceDef def = new AgentSpacesProperties.SpaceDef();
                def.setName(votesName);
                votes = buildSpace(runtime, identity, def, blocks, discovery, contentKey,
                        authorizer, clock, schemas, null, 0, 0);
            }
            // gate2-review G2-3: the profile's authorizer narrows the electorate,
            // so an identity provider names QUORUM voters as it names Raft voters.
            group.provide(new VoteCapability(votes, identity.agent("app"), identity.peerId(),
                    clock, VoteCapability.ANY_AUTHENTICATED_ISSUER, authorizer));
        }
        if (config.isGossipLearn()) {
            group.provide(new GossipLearning(pipes, runtime.sampler(), identity.peerId(),
                    codec, clock));
        }
        if (config.isSemanticDiscovery()) {
            group.provide(new SemanticDiscovery(pipes, runtime, discovery, identity.peerId(),
                    codec, clock, embedder));
        }
        if (config.isKeyWrap()) {
            // The keystore's X25519 pair when one is configured, so keys sealed
            // to this peer stay openable across restarts.
            GroupKeyDistributor keys = encryptionKeys == null
                    ? new GroupKeyDistributor(pipes, identity.peerId(), codec, clock)
                    : new GroupKeyDistributor(pipes, identity.peerId(), codec, clock, encryptionKeys);
            if (contentKey != null) {
                // TODO-EFG §4: the profile's authorizer decides KEY_HOLDER (and
                // KEY_ROTATE) in the scope of the group id (membership plus
                // grants, or the identity provider's scopes).
                keys.serve(contentKey, authorizer, runtime.id());
                keys.follow(contentKey, discovery);
                AgentSpacesProperties.ContentKeyRotation rotation = groupConfig.getContentKeyRotation();
                if (rotation != null && rotation.getRotateEvery() != null) {
                    if (!keys.rotator(identity.peerId())) {
                        throw new IllegalStateException("group '" + groupConfig.getName()
                                + "' sets content-key-rotation.rotate-every but this peer may not"
                                + " rotate: it is not the founder and holds no key-rotator grant");
                    }
                    Duration cutoverDelay = rotation.getCutoverDelay() != null ? rotation.getCutoverDelay()
                            : runtime.advertisement().gossip().period().multipliedBy(2).plusSeconds(30);
                    keys.autoRotate(identity, rotation.getRotateEvery(), cutoverDelay);
                }
            }
            group.provide(keys);
        } else if (contentKey != null && groupConfig.getContentKeyRotation() != null
                && groupConfig.getContentKeyRotation().getRotateEvery() != null) {
            throw new IllegalStateException("group '" + groupConfig.getName() + "' sets"
                    + " content-key-rotation.rotate-every but the key-wrap capability is off;"
                    + " members could never fetch the epochs it mints");
        }
    }

    /** The grant sources of a warranted group: the configured grant, then the application's sources that apply. */
    private List<ai.badmonkey.agentspaces.peering.warrants.GrantSource> grantSourcesFor(AgentSpacesProperties.Group config) {
        List<ai.badmonkey.agentspaces.peering.warrants.GrantSource> sources = new ArrayList<>();
        sources.add(ai.badmonkey.agentspaces.peering.warrants.GrantSource.configured(config.getAuthz().getGrant()));
        for (ai.badmonkey.agentspaces.peering.warrants.GrantSource source : grantSources) {
            if (source.appliesTo(config.getName())) {
                sources.add(source);
            }
        }
        return sources;
    }

    /** The application's grant sources (AZ-J-02), collected like the locators. */
    private List<ai.badmonkey.agentspaces.peering.warrants.GrantSource> grantSources = List.of();

    /**
     * Sets the application's grant sources before the groups join (srad/authorization.md AZ-J-02).
     *
     * @param sources the sources, in order
     */
    public void grantSources(List<ai.badmonkey.agentspaces.peering.warrants.GrantSource> sources) {
        this.grantSources = List.copyOf(sources);
    }

    /** The application's warrants seeds (MF-5, task c2c9df40), collected like the grant sources. */
    private List<WarrantsSeed> warrantsSeeds = List.of();

    /**
     * Sets the application's warrants seeds before the groups join (srad/authorization.md §10.33 MF-5, option (b)):
     * a founder asks them for its founding book's roles and grants before it builds the application spaces.
     *
     * @param seeds the seeds, in order; the first that applies to a group and answers is used
     */
    public void warrantsSeeds(List<WarrantsSeed> seeds) {
        this.warrantsSeeds = List.copyOf(seeds);
    }

    /**
     * The id of a group that may be warranted (AZ-M-13): one with a signed founding, held as {@code founding-document}
     * or fetched by id ({@code join}). A group founded from a text has no founder key a replica can check.
     */
    static GroupId warrantedGroupId(AgentSpacesProperties.Group config) {
        boolean hasDocument = config.getFoundingDocument() != null && !config.getFoundingDocument().isBlank();
        boolean hasJoin = config.getJoin() != null && !config.getJoin().isBlank();
        if (hasDocument) {
            try {
                return CborCodec.defaultCodec().fromWire(Base64.getDecoder().decode(config.getFoundingDocument().trim()),
                        ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement.class).advertisement().group();
            } catch (RuntimeException e) {
                throw new IllegalStateException("group '" + config.getName() + "': founding-document is not the"
                        + " base64 CBOR of a signed founding advertisement", e);
            }
        }
        if (hasJoin) {
            return groupIdOf(config.getJoin());
        }
        throw new IllegalStateException("group '" + config.getName() + "' sets authz.mode: warrants but is founded"
                + " from a text ('founding' or its name), which has no signed founding: the founder's key roots every"
                + " right of a warranted group (srad/authorization.md AZ-M-13). Found it with a signed founding"
                + " document (founding-document) or join it by id (join)");
    }

    /**
     * The founder's first book (srad/authorization.md D5, D20): when this peer founded the group and finds no book,
     * it writes version 1 with the configured default posture and each configured space's own posture.
     */
    private static void foundBook(ai.badmonkey.agentspaces.space.warrants.GroupWarrants warrants,
                                  AgentSpacesProperties.Group config, GroupRuntime runtime, PeerIdentity identity,
                                  List<WarrantsSeed> seeds) {
        if (!runtime.advertisement().issuer().equals(identity.peerId()) || warrants.book().isPresent()) {
            return;
        }
        WarrantsSeed.Founding seeded = null;
        for (WarrantsSeed seed : seeds) {
            if (seed.appliesTo(config.getName())) {
                seeded = seed.founding(config.getName(), runtime.id()).orElse(null);
                if (seeded != null) {
                    break;
                }
            }
        }
        Map<String, ai.badmonkey.agentspaces.api.warrants.RoleBook.SpaceRule> spaces = new java.util.TreeMap<>();
        for (AgentSpacesProperties.SpaceDef def : config.getSpaces()) {
            if (def.getPosture() != null && !def.getPosture().isBlank()) {
                spaces.put(def.getName(), new ai.badmonkey.agentspaces.api.warrants.RoleBook.SpaceRule(
                        def.getPosture().trim(), null));
            }
        }
        String posture = config.getAuthz().getDefaultPosture() == null ? "guarded"
                : config.getAuthz().getDefaultPosture().trim();
        List<String> keys = new ArrayList<>(config.getAuthz().getDelegationKeys());
        Map<String, ai.badmonkey.agentspaces.api.warrants.RoleBook.CustomRole> roles = Map.of();
        if (seeded != null) {
            spaces.putAll(seeded.spaces());
            posture = seeded.defaultPosture() == null ? posture : seeded.defaultPosture().trim();
            keys.addAll(seeded.delegationKeys());
            roles = seeded.roles();
        }
        keys = keys.stream().map(String::trim).filter(k -> !k.isEmpty())
                .map(k -> k.toLowerCase(java.util.Locale.ROOT)).distinct().toList();
        warrants.writeBook(posture, List.of(), roles, spaces, keys);
        if (seeded != null) {
            for (WarrantsSeed.Grant g : seeded.grants()) {
                warrants.grant(g.subject(), g.roles(), g.lifetime());
            }
        }
    }

    /**
     * Joins one configured group: by verified founding advertisement fetched
     * from the seeds when {@code join} names the group (spec §10.1, §4.4), by
     * a locally derived founding string otherwise. The two are mutually
     * exclusive because they identify the group differently.
     */
    private static GroupRuntime join(PeerNode node, AgentSpacesProperties.Group config,
                                     BeaconLocator locator, boolean hasLocators,
                                     PeerIdentity identity) {
        boolean hasJoin = config.getJoin() != null && !config.getJoin().isBlank();
        boolean hasFounding = config.getFounding() != null && !config.getFounding().isBlank();
        boolean hasDocument = config.getFoundingDocument() != null && !config.getFoundingDocument().isBlank();
        if ((hasJoin && hasFounding) || (hasDocument && (hasJoin || hasFounding))) {
            throw new IllegalStateException("group '" + config.getName() + "' sets more than one of"
                    + " 'join', 'founding', and 'founding-document'; a group is joined by its GroupId URI,"
                    + " founded locally from a string, or joined with a signed founding document it holds");
        }
        Map<String, String> hints = membershipHints(config);
        if (hasDocument) {
            ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement founding;
            try {
                founding = CborCodec.defaultCodec().fromWire(
                        Base64.getDecoder().decode(config.getFoundingDocument().trim()),
                        ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement.class);
            } catch (RuntimeException e) {
                throw new IllegalStateException("group '" + config.getName() + "': founding-document is not the"
                        + " base64 CBOR of a signed founding advertisement", e);
            }
            return node.joinGroup(founding, GroupMembership.Config.defaults(), locator, hints, null,
                    config.getName());
        }
        if (!hasJoin) {
            return node.joinGroup(advertisementFor(config, identity), GroupMembership.Config.defaults(),
                    locator, hints, null, config.getName());
        }
        if (!hasLocators) {
            throw new IllegalStateException("group '" + config.getName() + "' joins by GroupId URI but its"
                    + " bootstrap chain has nothing to ask: " + describe(locator) + ". Set"
                    + " agentspaces.groups[].seeds, add a locator to agentspaces.bootstrap.order and configure"
                    + " it (dns-srv, dns-sd, url, k8s), or define a BeaconLocator bean");
        }
        GroupId groupId = groupIdOf(config.getJoin());
        try {
            return node.joinGroup(groupId, GroupMembership.Config.defaults(), locator,
                    Duration.ofMillis(config.getJoinTimeoutMillis()), hints, null, config.getName());
        } catch (TimeoutException e) {
            String advice = e instanceof ai.badmonkey.agentspaces.peering.node.FoundingTimeoutException report
                    && report.connected() > 0
                    ? ". A group started from a 'founding:' text has no signed founding and cannot be joined"
                            + " by id; the seed must hold the group's founding-document or have joined by id itself"
                    : "";
            throw new IllegalStateException("group '" + config.getName() + "': " + e.getMessage() + advice, e);
        }
    }

    /**
     * Whether a locator can ever name an endpoint (ISSUE-BootstrapRobustness
     * FR-1): the locator's own answer, which a chain takes from its members
     * and a seeds locator from its list.
     */
    static boolean canLocate(BeaconLocator locator) {
        return locator.canLocate();
    }

    /** The locators of a chain with the state of each, for the refusal of FR-2. */
    static String describe(BeaconLocator locator) {
        return BootstrapChain.describe(locator);
    }

    /** The {@code aspace:join} hint from {@code join-credential}, or none. */
    static Map<String, String> membershipHints(AgentSpacesProperties.Group config) {
        String credential = config.getJoinCredential();
        return credential == null || credential.isBlank() ? Map.of()
                : Map.of(JoinCredentials.HINT_KEY, credential.trim());
    }

    /** Parses {@code aspace://<groupId>} or a bare GroupId (spec §10.1). */
    static GroupId groupIdOf(String join) {
        try {
            return GroupId.ofUri(join);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("join URI carries no GroupId: '" + join + "'", e);
        }
    }

    /** Parses the multicast beacon group ({@code host:port}). */
    static InetSocketAddress multicastGroup(String group) {
        if (group == null || group.isBlank()) {
            throw new IllegalArgumentException("agentspaces.multicast.group is blank");
        }
        String value = group.trim();
        int colon = value.lastIndexOf(':');
        if (colon <= 0 || colon == value.length() - 1) {
            throw new IllegalArgumentException("agentspaces.multicast.group must be"
                    + " host:port, got '" + group + "'");
        }
        try {
            return new InetSocketAddress(value.substring(0, colon),
                    Integer.parseInt(value.substring(colon + 1)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("agentspaces.multicast.group port is not a"
                    + " number: '" + group + "'", e);
        }
    }

    private static Set<PeerAdvertisement.PeerRole> rolesOf(AgentSpacesProperties properties) {
        Set<PeerAdvertisement.PeerRole> roles = EnumSet.noneOf(PeerAdvertisement.PeerRole.class);
        for (String role : properties.getRoles()) {
            roles.add(PeerAdvertisement.PeerRole.valueOf(role.trim().toUpperCase()));
        }
        return roles;
    }

    /**
     * Builds a group's block exchange over the configured store (LB-B-05): memory as in
     * 0.4.0, or a file store under {@code agentspaces.blocks.path/<group>} that a restart
     * reads back.
     */
    static BlockExchange buildBlocks(AgentSpacesProperties.Blocks config, GroupRuntime runtime,
                                     CborCodec codec, InstantSource clock, String groupName) {
        ai.badmonkey.agentspaces.peering.blocks.BlockStore store;
        switch (config.getStore()) {
            case "memory" -> store = new ai.badmonkey.agentspaces.peering.blocks.MemoryBlockStore();
            case "file" -> {
                java.nio.file.Path path = java.nio.file.Path.of(config.getPath())
                        .resolve(groupName.replaceAll("[^A-Za-z0-9._-]", "_"));
                try {
                    store = new ai.badmonkey.agentspaces.peering.blocks.FileBlockStore(path);
                } catch (java.io.IOException e) {
                    throw new IllegalStateException("agentspaces.blocks.path: cannot use " + path + ": " + e.getMessage(), e);
                }
            }
            default -> throw new IllegalStateException("agentspaces.blocks.store: unknown kind '" + config.getStore()
                    + "' (memory or file)");
        }
        return new BlockExchange(runtime, codec, clock, config.getQuota(), BlockExchange.DEFAULT_MAX_BLOCK_BYTES, store);
    }

    /**
     * A group's discovery under {@code agentspaces.discovery.*} (SPEC §6.3 and §6.1a.5, v0.1.32; AppCard origin and
     * formats, 2026-11-09): an unset cache bound takes the role's default, a set one applies as given, and the spill
     * fetch bound applies as set.
     */
    static DiscoveryService discoveryFor(AgentSpacesProperties.Discovery config, GroupRuntime runtime,
                                         ai.badmonkey.agentspaces.common.codec.CborCodec codec,
                                         ai.badmonkey.agentspaces.common.id.PeerId self, java.time.InstantSource clock,
                                         java.util.Set<ai.badmonkey.agentspaces.api.ad.PeerAdvertisement.PeerRole> roles) {
        Integer entries = config.getCache().getMaxEntries();
        Long bytes = config.getCache().getMaxBytes();
        ai.badmonkey.agentspaces.discovery.AdCache cache = new ai.badmonkey.agentspaces.discovery.AdCache(codec, clock,
                entries != null ? entries : DiscoveryService.cacheBoundFor(roles),
                bytes != null ? bytes : DiscoveryService.cacheBytesFor(roles));
        return new DiscoveryService(runtime, cache, codec, self).maxSpillFetchBytes(config.getSpill().getMaxFetchBytes());
    }

    /**
     * Builds the content swarm of a group from {@code agentspaces.content.*}
     * (srad/large-networks-bulk-data.md §7.2): the store composed from the listed
     * backends (a per-group directory for {@code file}), the policy from the
     * property values, the group's key ring and authorizer, the group's
     * discovery for the tree-exchange advertisements of members
     * (srad/agentspaces-pdt.md PD-X-01), and, when the persistent trees are
     * on, the facade's tree store so the swarm serves and fetches trees
     * (PD-C-02).
     */
    private static ai.badmonkey.agentspaces.content.Content buildContent(
            AgentSpacesProperties.ContentSwarm config, String groupName, CapabilityPipes pipes,
            GroupRuntime runtime, ReplicatedSpace contentSpace, PeerIdentity identity, CborCodec codec,
            InstantSource clock, BlockExchange blocks, GroupKeyRing ring, Authorizer authorizer,
            List<ai.badmonkey.agentspaces.content.PieceStore> hosted, DiscoveryService discovery,
            ai.badmonkey.agentspaces.content.tree.TreeStore treeStore, int pdtLevel) {
        java.util.List<ai.badmonkey.agentspaces.content.PieceStore> backends = new java.util.ArrayList<>();
        java.util.List<ai.badmonkey.agentspaces.content.PieceStore> unplaced = new java.util.ArrayList<>(
                hosted == null ? List.of() : hosted);
        for (String kind : config.getStore().getBackends()) {
            String wanted = kind.trim().toLowerCase(java.util.Locale.ROOT);
            java.util.Optional<ai.badmonkey.agentspaces.content.PieceStore> host = unplaced.stream()
                    .filter(b -> b.kind().toLowerCase(java.util.Locale.ROOT).equals(wanted)).findFirst();
            if (host.isPresent()) {
                backends.add(host.get());
                unplaced.remove(host.get());
                continue;
            }
            switch (wanted) {
                case "file" -> {
                    java.nio.file.Path path = java.nio.file.Path.of(config.getStore().getPath())
                            .resolve(groupName.replaceAll("[^A-Za-z0-9._-]", "_"));
                    try {
                        ai.badmonkey.agentspaces.content.PieceStore file = new ai.badmonkey.agentspaces.content.FilePieceStore(
                                path, codec, clock, config.getStore().getQuota());
                        // LB-T-11: pieces on disk under a local key kept in the store directory
                        backends.add(config.getStore().isEncryptAtRest()
                                ? new ai.badmonkey.agentspaces.content.EncryptedPieceStore(file,
                                        ai.badmonkey.agentspaces.content.EncryptedPieceStore.keyIn(path))
                                : file);
                    } catch (java.io.IOException e) {
                        throw new IllegalStateException("agentspaces.content.store.path: cannot use " + path
                                + ": " + e.getMessage(), e);
                    }
                }
                case "hash" -> {
                    // PDT 2 phase 2, P2-H-04: every piece once under its hash, in a directory beside the file store's
                    if (config.getStore().isEncryptAtRest()) {
                        throw new IllegalStateException("agentspaces.content.store.encrypt-at-rest: the hash backend names"
                                + " its pieces by their plaintext hashes and cannot encrypt them; use the file backend");
                    }
                    java.nio.file.Path path = java.nio.file.Path.of(config.getStore().getPath())
                            .resolve(groupName.replaceAll("[^A-Za-z0-9._-]", "_") + ".hash");
                    try {
                        backends.add(new ai.badmonkey.agentspaces.content.HashPieceStore(path, codec, clock,
                                config.getStore().getQuota()));
                    } catch (java.io.IOException e) {
                        throw new IllegalStateException("agentspaces.content.store.path: cannot use " + path
                                + ": " + e.getMessage(), e);
                    }
                }
                case "memory" -> backends.add(new ai.badmonkey.agentspaces.content.MemoryPieceStore(
                        clock, config.getStore().getQuota()));
                case "in-place" -> backends.add(new ai.badmonkey.agentspaces.content.InPlaceStore());
                default -> throw new IllegalStateException("agentspaces.content.store.backends: unknown kind '"
                        + kind + "' (file, hash, memory, in-place" + (hosted == null || hosted.isEmpty() ? ""
                        : ", or a host backend: " + hosted.stream().map(ai.badmonkey.agentspaces.content.PieceStore::kind)
                        .collect(java.util.stream.Collectors.joining(", "))) + ")");
            }
        }
        backends.addAll(unplaced);
        if (backends.isEmpty()) {
            throw new IllegalStateException("agentspaces.content.store.backends lists no backend");
        }
        ai.badmonkey.agentspaces.content.PieceStore store = backends.size() == 1 ? backends.get(0)
                : new ai.badmonkey.agentspaces.content.CompositeStore(backends, config.getStore().isCacheExternal());
        ai.badmonkey.agentspaces.content.ContentPolicy.SeedMode seedMode;
        try {
            seedMode = ai.badmonkey.agentspaces.content.ContentPolicy.SeedMode.valueOf(
                    config.getSeedMode().trim().toUpperCase(java.util.Locale.ROOT).replace('-', '_'));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("agentspaces.content.seed-mode: '" + config.getSeedMode()
                    + "' is not auto, complete-only, or never");
        }
        ai.badmonkey.agentspaces.content.ContentPolicy policy = new ai.badmonkey.agentspaces.content.ContentPolicy() {
            @Override
            public ai.badmonkey.agentspaces.content.ContentPolicy.SeedMode seedMode() {
                return seedMode;
            }

            @Override
            public long uploadBytesPerDay() {
                return config.getUploadBytesPerDay();
            }

            @Override
            public long downloadBytesPerDay() {
                return config.getDownloadBytesPerDay();
            }

            @Override
            public int maxSessions() {
                return config.getMaxSessions();
            }

            @Override
            public int maxWindow() {
                return config.getMaxWindow();
            }

            @Override
            public int maxFetches() {
                return config.getMaxFetches();
            }
        };
        ai.badmonkey.agentspaces.content.Content.Builder builder = ai.badmonkey.agentspaces.content.Content
                .builder(pipes, runtime, contentSpace, identity.peerId())
                .codec(codec).clock(clock).store(store).blocks(blocks).keyRing(ring).authorizer(authorizer)
                .policy(policy).pieceSize(config.getPieceSize())
                .holdingLease(ai.badmonkey.agentspaces.api.space.Lease.of(config.getHoldingLease()))
                .discovery(discovery).pdtLevel(pdtLevel);
        if (treeStore != null) {
            builder.treeStore(treeStore);
        }
        return builder.build();
    }

    private static GroupKeyRing contentKeyRing(AgentSpacesProperties properties,
                                               AgentSpacesProperties.Group config,
                                               GroupRuntime runtime, GroupKey contentKey,
                                               CborCodec codec) {
        AgentSpacesProperties.ContentKeyRotation rotation = config.getContentKeyRotation();
        if (contentKey == null) {
            if (rotation != null && rotation.getRotateEvery() != null) {
                throw new IllegalStateException("group '" + config.getName() + "' sets"
                        + " content-key-rotation.rotate-every but no content-key to rotate");
            }
            return null;
        }
        GroupKeyRing ring = GroupKeyRing.of(contentKey);
        if (rotation != null && rotation.getWriterGrace() != null) {
            ring.writerGrace(rotation.getWriterGrace());
        }
        java.security.KeyPair encryption = peerEncryptionKeys(properties);
        if (encryption != null) {
            new ai.badmonkey.agentspaces.capabilities.keywrap.RingStore(
                    Path.of(properties.getKeystore().trim()), runtime.id(), encryption, codec)
                    .attach(ring);
        } else if (rotation != null && rotation.getRotateEvery() != null) {
            LOG.log(System.Logger.Level.WARNING, "group ''{0}'' rotates its content key but"
                    + " agentspaces.keystore is unset: epochs this peer mints are lost on restart"
                    + " unless another member holds them", config.getName());
        }
        return ring;
    }

    /** The peer keystore's X25519 pair, or null without a keystore. */
    private static java.security.KeyPair peerEncryptionKeys(AgentSpacesProperties properties) {
        String keystore = properties.getKeystore();
        return keystore == null || keystore.isBlank() ? null
                : FileKeystore.encryptionKeys(Path.of(keystore.trim()));
    }

    private static GroupKey contentKeyOf(AgentSpacesProperties.Group config) {
        String encoded = config.getContentKey();
        if (encoded == null || encoded.isBlank()) {
            return null;
        }
        try {
            return GroupKey.fromBytes(Base64.getDecoder().decode(encoded.trim()));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("group '" + config.getName()
                    + "' content-key is not Base64 of " + GroupKey.KEY_LENGTH + " bytes", e);
        }
    }

    /**
     * The lifecycle driving protocol ticks and leased card refresh.
     *
     * @param properties the starter configuration
     * @param node       the peer node
     * @param spaces     the facade
     * @return the lifecycle
     */
    public AgentSpacesLifecycle agentSpacesLifecycle(AgentSpacesProperties properties,
                                                     PeerNode node, AgentSpaces spaces) {
        return new AgentSpacesLifecycle(node, spaces,
                Duration.ofMillis(properties.getTickMillis()),
                Duration.ofMillis(properties.getCardRefreshMillis()));
    }

    /**
     * The lifecycle, re-presenting this node's OIDC token from
     * {@code agentspaces.security.oidc.token-file} on every card-refresh tick
     * (TODO-EFG §4), so a sidecar can rotate the file. The three-argument
     * overload is the programmatic convenience without the hook.
     *
     * @param properties  the starter configuration
     * @param node        the peer node
     * @param spaces      the facade
     * @param authorizers the profile's authorizer selection
     * @return the lifecycle
     */
    @Bean
    @ConditionalOnMissingBean
    public AgentSpacesLifecycle agentSpacesLifecycle(AgentSpacesProperties properties,
                                                     PeerNode node, AgentSpaces spaces,
                                                     Authorizers authorizers) {
        return new AgentSpacesLifecycle(node, spaces,
                Duration.ofMillis(properties.getTickMillis()),
                Duration.ofMillis(properties.getCardRefreshMillis()),
                authorizers::refreshToken);
    }

    /**
     * The post-processor binding {@code @AgentSpec}/{@code @SpaceTake} beans.
     *
     * @param properties the starter configuration
     * @param spaces     the facade
     * @return the post-processor
     */
    @Bean
    @ConditionalOnMissingBean
    public static AgentSpacesBeanPostProcessor agentSpacesBeanPostProcessor(
            ObjectProvider<AgentSpacesProperties> properties, ObjectProvider<AgentSpaces> spaces) {
        return new AgentSpacesBeanPostProcessor(spaces::getObject,
                () -> groupOrder(properties.getObject()));
    }

    /**
     * The post-processor over an already built facade, for programmatic use.
     *
     * @param properties the starter configuration
     * @param spaces     the facade
     * @return the post-processor
     */
    public static AgentSpacesBeanPostProcessor agentSpacesBeanPostProcessor(
            AgentSpacesProperties properties, AgentSpaces spaces) {
        return new AgentSpacesBeanPostProcessor(spaces, groupOrder(properties));
    }

    private static List<String> groupOrder(AgentSpacesProperties properties) {
        List<String> order = new ArrayList<>();
        properties.getGroups().forEach(group -> order.add(group.getName()));
        return order;
    }

    // ---------------------------------------------------------------- internals

    /**
     * The literal-id advertisement of a group founded from a string. Under
     * {@code membership: open} the issuer is a throwaway, as before: nobody is
     * the founder of an open group. Under {@code membership: invite} the
     * issuer is the founder whose credentials admit (SRAD DB-C-15): the peer
     * named by {@code founder}, or this peer when unset.
     */
    static GroupAdvertisement advertisementFor(AgentSpacesProperties.Group config, PeerIdentity identity) {
        String founding = config.getFounding() == null || config.getFounding().isBlank()
                ? config.getName()
                : config.getFounding();
        GroupId groupId = GroupId.fromFounding(founding.getBytes(StandardCharsets.UTF_8));
        String membership = config.getMembership() == null ? "open" : config.getMembership().trim().toLowerCase();
        GroupAdvertisement.MembershipPolicy policy = switch (membership) {
            case "open" -> GroupAdvertisement.MembershipPolicy.OPEN;
            case "invite" -> GroupAdvertisement.MembershipPolicy.INVITE;
            default -> throw new IllegalStateException("group '" + config.getName()
                    + "': membership must be 'open' or 'invite', not '" + config.getMembership() + "'");
        };
        PeerId issuer;
        if (policy == GroupAdvertisement.MembershipPolicy.INVITE) {
            boolean hasFounder = config.getFounder() != null && !config.getFounder().isBlank();
            boolean hasCredential = config.getJoinCredential() != null && !config.getJoinCredential().isBlank();
            if (!hasFounder && hasCredential) {
                throw new IllegalStateException("group '" + config.getName() + "' presents a join"
                        + " credential but names no founder: set agentspaces.groups[].founder to the"
                        + " PeerId that issued it, or every member admits against a different founder");
            }
            issuer = hasFounder ? PeerId.of(config.getFounder().trim()) : identity.peerId();
        } else {
            issuer = PeerIdentity.generate().peerId();
        }
        return new GroupAdvertisement("aspace://" + groupId.value(),
                issuer, groupId, Instant.EPOCH,
                Duration.ofDays(365), config.getName(),
                policy, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
    }

    /**
     * Builds one replicated space over the group's block exchange (spec
     * §6.1a), advertising itself through discovery and enforcing the
     * configured admission rule (§7.5), encrypted with the group's content
     * key when one is configured (§11a), naming entries through the
     * application's schema registry when one is declared (ISSUE-WorkflowShape
     * §9.1).
     */
    private static ReplicatedSpace buildSpace(GroupRuntime runtime, PeerIdentity identity,
                                              AgentSpacesProperties.SpaceDef spaceDef,
                                              BlockExchange blocks, DiscoveryService discovery,
                                              GroupKeyRing contentKey, Authorizer authorizer,
                                              InstantSource clock, SchemaRegistry schemas,
                                              ai.badmonkey.agentspaces.api.spi.BulkPayloads bulk,
                                              long escalateAbove, long maxPayload) {
        return buildSpace(runtime, identity, spaceDef, blocks, discovery, contentKey, authorizer, clock, schemas,
                bulk, escalateAbove, maxPayload, true, null, false);
    }

    /**
     * As {@link #buildSpace(GroupRuntime, PeerIdentity, AgentSpacesProperties.SpaceDef, BlockExchange,
     * DiscoveryService, GroupKeyRing, Authorizer, InstantSource, SchemaRegistry,
     * ai.badmonkey.agentspaces.api.spi.BulkPayloads, long, long)} with the escalation shape of a
     * space over the persistent trees (srad/agentspaces-pdt.md PD-E-04, PD-E-06): whether the
     * payload is sealed before it goes to the seam, the seam a write falls back to when a member
     * lacks the tree exchange, and whether such a write is refused instead.
     */
    private static ReplicatedSpace buildSpace(GroupRuntime runtime, PeerIdentity identity,
                                              AgentSpacesProperties.SpaceDef spaceDef,
                                              BlockExchange blocks, DiscoveryService discovery,
                                              GroupKeyRing contentKey, Authorizer authorizer,
                                              InstantSource clock, SchemaRegistry schemas,
                                              ai.badmonkey.agentspaces.api.spi.BulkPayloads bulk,
                                              long escalateAbove, long maxPayload, boolean sealBeforeEscalate,
                                              ai.badmonkey.agentspaces.api.spi.BulkPayloads fallback,
                                              boolean bulkRequired) {
        ConflictStrategyType strategy =
                ConflictStrategyType.valueOf(spaceDef.getStrategy().trim().toUpperCase());
        ReplicatedSpace.Builder builder =
                ReplicatedSpace.builder(runtime, spaceDef.getName(), identity, "app")
                        .strategy(strategy)
                        .settleWindow(Duration.ofMillis(spaceDef.getSettleWindowMillis()))
                        .clock(clock) // the fabric's clock (review M-8)
                        .blocks(blocks)
                        .advertise(discovery::publish);
        if (bulk != null && escalateAbove > 0) {
            builder.bulk(bulk, escalateAbove) // LB-E-02
                    .sealBeforeEscalate(sealBeforeEscalate) // PD-E-04
                    .bulkRequired(bulkRequired); // PD-E-06
            if (fallback != null) {
                builder.bulkFallback(fallback);
            }
        } else if (maxPayload > 0) {
            builder.maxPayload(maxPayload); // LB-E-06: refuse what no swarm carries, naming the property
        }
        if (schemas != null) {
            builder.schemaRegistry(schemas);
        }
        SpaceAdvertisement.Admission admission = SpaceAdvertisement.Admission.valueOf(
                spaceDef.getAdmission().trim().toUpperCase());
        if (admission == SpaceAdvertisement.Admission.ALLOWLIST) {
            Set<AgentId> allowed = new LinkedHashSet<>();
            for (String agent : spaceDef.getAllowedAgents()) {
                allowed.add(AgentId.parse(agent.trim()));
            }
            if (allowed.isEmpty()) {
                throw new IllegalStateException("space '" + spaceDef.getName()
                        + "' uses allowlist admission but lists no allowed-agents");
            }
            builder.admission(admission, allowed);
        } else if (admission == SpaceAdvertisement.Admission.CREDENTIAL) {
            // SPEC §7.5 CREDENTIAL (TODO-EFG §3): this node issues unless the
            // configuration names the issuing peer.
            String issuer = spaceDef.getCredentialIssuer();
            if (issuer == null || issuer.isBlank()) {
                builder.admission(admission, Set.of());
            } else {
                builder.admission(SpaceAdmission.credentials(PeerId.of(issuer.trim()),
                        new CredentialIndex()));
            }
        } else if (admission == SpaceAdvertisement.Admission.AUTHORIZER) {
            // SPEC §7.5 AUTHORIZER (TODO-EFG §4): the profile's authorizer
            // decides SPACE_WRITE/SPACE_TAKE in the scope of the space name.
            builder.admission(SpaceAdmission.authorizer(authorizer, spaceDef.getName()));
        }
        if (authorizer instanceof ai.badmonkey.agentspaces.space.warrants.WarrantsAuthorizer warranted) {
            // srad/authorization.md D3: every space of a warranted group advertises AUTHORIZER and judges each entry
            if (admission == SpaceAdvertisement.Admission.ALLOWLIST
                    || admission == SpaceAdvertisement.Admission.CREDENTIAL) {
                throw new IllegalStateException("space '" + spaceDef.getName() + "' sets admission: "
                        + spaceDef.getAdmission() + " in a warranted group; its spaces follow the warrants, so name"
                        + " the agents in a role of the group's role book instead");
            }
            builder.admission(new ai.badmonkey.agentspaces.space.warrants.WarrantsAdmission(warranted.index(),
                    spaceDef.getName()));
        }
        if (contentKey != null) {
            builder.keyRing(contentKey);
        }
        return builder.build();
    }
}

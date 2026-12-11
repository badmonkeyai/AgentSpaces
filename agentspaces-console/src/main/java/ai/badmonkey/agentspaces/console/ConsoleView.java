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
package ai.badmonkey.agentspaces.console;

import ai.badmonkey.agentspaces.api.ad.Advertisement;
import ai.badmonkey.agentspaces.api.ad.AgentCard;
import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.CapabilityAdvertisement;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.ad.SpaceAdvertisement;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;

import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The console's queryable model, folded from the three sources the fabric
 * already maintains: watched spaces (what is the fleet working on),
 * membership (who is alive), and discovery (who can do what). The view is a
 * passive observer: it subscribes to space notifications, counts what it
 * sees, and reads the rest on demand, so attaching a console changes nothing
 * about how a fleet coordinates.
 *
 * <p>Per watched space the view tracks entries written, entries completed
 * (both from notifications, so they include remote activity the replica
 * merges), and entries readable right now; work in progress is the
 * difference, {@code written - completed - queued}, which is exactly the set
 * of entries some agent's take lease holds. Worker attribution comes from
 * {@link Builder#results(String, Class, Function) result watching}: result
 * entries name their worker, and the view counts completions per worker from
 * them, the same trick example 09 introduced.
 *
 * <p>Every observation also lands in a bounded event ring for the SSE
 * stream. The ring keeps the last {@code eventCapacity} events with monotone
 * sequence numbers, which bounds console memory no matter how long the fleet
 * runs.
 */
public final class ConsoleView implements AutoCloseable {

    /** One watched space's live statistics. */
    public record SpaceStats(String name, int written, int completed, int queued,
                             int inProgress, Map<String, Integer> perWorker) {
    }

    /**
     * One group member as the console shows it. {@code channel} is the frame
     * authentication mode toward that peer (spec §5.6): {@code "attested"}
     * when frames ride an authenticated channel unsigned, {@code "signed"}
     * otherwise.
     */
    public record MemberRow(String peer, List<String> roles, boolean suspect,
                            List<String> endpoints, String channel, String scheme, String residency) {

        /** The pre-0.4.0 shape: no connection scheme and no residency hint. */
        public MemberRow(String peer, List<String> roles, boolean suspect, List<String> endpoints, String channel) {
            this(peer, roles, suspect, endpoints, channel, "", "");
        }
    }

    /** One advertisement as the console shows it. */
    public record AdRow(String kind, String title, String issuer, String detail) {
    }

    private static final int READ_LIMIT = 10_000;

    private final Map<String, Watched> watched;
    private final Supplier<List<GroupMembership.Member>> members;
    private final Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>>
            channelModes;
    private final Supplier<List<? extends Advertisement>> ads;
    /** Peer to the scheme of its connection ({@code PeerNode.connectionSchemes}); empty for a peer not connected here. */
    private final Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>> connectionSchemes;
    private final InstantSource clock;
    /** The console node's standing in its group, or empty when not wired (reviews/LOST-MEMBER-RETIREMENT-2026-11-18.md). */
    private final Supplier<java.util.Optional<ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipStatus>> membership;
    private final int eventCapacity;
    private final Deque<ConsoleEvent> events = new ArrayDeque<>();
    private final AtomicLong sequence = new AtomicLong();
    private final List<Subscription> subscriptions = new ArrayList<>();

    private ConsoleView(Builder builder) {
        this.watched = builder.watched;
        this.members = builder.members;
        this.channelModes = builder.channelModes;
        this.connectionSchemes = builder.connectionSchemes;
        this.ads = builder.ads;
        this.clock = builder.clock;
        this.membership = builder.membership;
        this.eventCapacity = builder.eventCapacity;
        if (builder.membershipEvents != null) {
            builder.membershipEvents.accept(this::onMembershipStatus);
        }
        Lease lease = Lease.of(Duration.ofDays(365));
        watched.forEach((name, w) -> {
            for (Class<?> type : w.taskTypes) {
                subscriptions.add(w.space.notify(Template.of(type), event ->
                        onTaskEvent(name, w, event), lease));
            }
            w.results.forEach((type, workerOf) ->
                    subscriptions.add(w.space.notify(Template.of(type), event ->
                            onResultEvent(name, w, workerOf, event), lease)));
        });
    }

    private void onTaskEvent(String name, Watched w, SpaceEvent<?> event) {
        switch (event.kind()) {
            case WRITTEN -> {
                w.written.incrementAndGet();
                w.opened(event.entryId());
            }
            case COMPLETED -> {
                w.completed.incrementAndGet();
                if (!w.closed(event.entryId())) {
                    // RBE regression probe P14, 2026-11-14: an entry completed before this replica learned of it
                    // arrives completed and fires COMPLETED with no WRITTEN (a late console's first batch). It was
                    // written all the same; without it, written - completed - queued came out short and the work
                    // in progress read zero.
                    w.written.incrementAndGet();
                }
            }
            case EXPIRED -> w.closed(event.entryId());
            default -> {
            }
        }
        record(name, event.kind().name().toLowerCase(java.util.Locale.ROOT),
                event.entry().getClass().getSimpleName(), "");
    }

    /** Longest worker name credited as-is; longer names truncate (ASF-031). */
    private static final int MAX_WORKER_NAME = 64;
    /** Most distinct workers tracked; overflow buckets to one label (ASF-031). */
    private static final int MAX_WORKERS = 1_024;
    private static final String OVERFLOW_WORKER = "(other)";

    private void onResultEvent(String name, Watched w,
                               Function<Object, String> workerOf, SpaceEvent<?> event) {
        if (event.kind() != SpaceEvent.Kind.WRITTEN) {
            return;
        }
        String worker = Objects.requireNonNullElse(workerOf.apply(event.entry()), "");
        if (!worker.isEmpty()) {
            // ASF-031: worker names come out of entry payloads any admitted
            // peer can write, so both the name length and the map cardinality
            // are bounded — a name-spray cannot grow the console without end.
            if (worker.length() > MAX_WORKER_NAME) {
                worker = worker.substring(0, MAX_WORKER_NAME);
            }
            if (!w.perWorker.containsKey(worker) && w.perWorker.size() >= MAX_WORKERS) {
                worker = OVERFLOW_WORKER;
            }
            w.perWorker.computeIfAbsent(worker, key -> new AtomicInteger()).incrementAndGet();
        }
        record(name, "completed", event.entry().getClass().getSimpleName(), worker);
    }

    /**
     * A change of the console node's membership state, in the activity stream: kind {@code GROUP_ISOLATED} when it
     * becomes isolated, {@code GROUP_REJOINED} when members are back after it was isolated, reconnecting or on its last
     * resort, {@code GROUP_STATUS} for any other change. The space column carries the group, the entry type the new
     * state and the worker column the previous one.
     */
    private volatile ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipState lastMembershipState;

    private void onMembershipStatus(ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipStatus status) {
        var previous = lastMembershipState;
        var state = status.state();
        lastMembershipState = state;
        if (state == previous) {
            return;
        }
        boolean back = (state == ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipState.CONNECTED
                || state == ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipState.DEGRADED)
                && previous != null && switch (previous) {
                    case ISOLATED, LAST_RESORT, RECONNECTING -> true;
                    default -> false;
                };
        String kind = state == ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipState.ISOLATED
                ? "GROUP_ISOLATED" : back ? "GROUP_REJOINED" : "GROUP_STATUS";
        record(status.group().value(), kind, state.name(), previous == null ? "" : previous.name());
    }

    /**
     * The console node's standing in its group now: its state and since when, the members in view, the lost members
     * being retried and the retired ones.
     *
     * @return the status, or empty when the view was built without one
     */
    public java.util.Optional<ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipStatus> membership() {
        return membership.get();
    }

    private void record(String space, String kind, String entryType, String worker) {
        synchronized (events) {
            events.addLast(new ConsoleEvent(sequence.incrementAndGet(), clock.instant(),
                    space, kind, entryType, worker));
            while (events.size() > eventCapacity) {
                events.removeFirst();
            }
        }
    }

    /**
     * Records an operator command in the activity stream (kind {@code command}),
     * so C2 actions appear in the same feed as fleet activity. Called by
     * {@link FleetCommander} as commands execute.
     *
     * @param space    the control or target space the command acted on
     * @param action   the command action (a directive verb or command id)
     * @param operator the operator the command is attributed to
     */
    public void recordCommand(String space, String action, String operator) {
        record(space, "command", action, operator);
    }

    /** Live statistics for every watched space, in registration order. */
    public List<SpaceStats> spaces() {
        List<SpaceStats> stats = new ArrayList<>();
        watched.forEach((name, w) -> {
            int queued = 0;
            for (Class<?> type : w.taskTypes) {
                queued += w.space.readAll(Template.of(type), READ_LIMIT).size();
            }
            int written = w.written.get();
            int completed = w.completed.get();
            Map<String, Integer> perWorker = new TreeMap<>();
            w.perWorker.forEach((worker, count) -> perWorker.put(worker, count.get()));
            stats.add(new SpaceStats(name, written, completed, queued,
                    Math.max(0, written - completed - queued), perWorker));
        });
        return stats;
    }

    /** Completions per worker, folded across every watched space. */
    public Map<String, Integer> perWorker() {
        Map<String, Integer> folded = new TreeMap<>();
        watched.values().forEach(w -> w.perWorker.forEach((worker, count) ->
                folded.merge(worker, count.get(), Integer::sum)));
        return folded;
    }

    /** The group's live members, one row each. */
    public List<MemberRow> members() {
        var modes = channelModes.get();
        var schemes = connectionSchemes.get();
        // The residency hint a JavaScript host advertises (srad/agentspaces-js.md JS-R-07): shown,
        // never trusted for anything; a JVM peer advertises none.
        Map<String, String> residencies = new java.util.HashMap<>();
        for (Advertisement ad : ads.get()) {
            if (ad instanceof PeerAdvertisement peer && peer.resourceHints() != null) {
                String hint = peer.resourceHints().get("js.residency");
                if (hint != null) {
                    residencies.put(peer.issuer().value(), hint);
                }
            }
        }
        return members.get().stream().map(member -> new MemberRow(
                member.id().value(),
                member.roles().stream().map(Enum::name).sorted().toList(),
                member.suspect(),
                member.endpoints().stream()
                        .map(e -> e.transport() + "://" + e.address()).toList(),
                modes.getOrDefault(member.id(), "signed"),
                schemes.getOrDefault(member.id(), ""),
                residencies.getOrDefault(member.id().value(), "")))
                .toList();
    }

    /** The group's current advertisements, one row each. */
    public List<AdRow> ads() {
        return ads.get().stream().map(ConsoleView::toRow).toList();
    }

    /** The operations an AssetCard's open {@code access} map lists (SPEC §6.1a, v0.1.21), for the row. */
    private static String operationsOf(AssetCard card) {
        if (card.access() == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        String read = card.access().get("read-ops");
        String invoke = card.access().get("invoke-ops");
        if (read != null && !read.isBlank()) {
            sb.append("read: ").append(read.trim());
        }
        if (invoke != null && !invoke.isBlank()) {
            sb.append(sb.isEmpty() ? "" : "; ").append("invoke: ").append(invoke.trim());
        }
        return sb.isEmpty() ? "" : " [" + sb + "]";
    }

    private static AdRow toRow(Advertisement ad) {
        return switch (ad) {
            // srad/springai-callback-updates.md SCU-C-01: a withdrawn card (a newer version that offers nothing) says so
            case AgentCard card when card.actions() != null && card.actions().isEmpty() && card.consumes().isEmpty()
                    && card.produces().isEmpty() -> new AdRow("agent", card.agent().localName(), card.issuer().display(),
                    "withdrawn");
            case ai.badmonkey.agentspaces.api.ad.ModelCard model
                    when ai.badmonkey.agentspaces.discovery.ModelCardPublisher.isWithdrawn(model) -> new AdRow("model",
                    model.name() + "@" + model.version(), model.issuer().display(), "withdrawn");
            case AgentCard card -> new AdRow("agent", card.agent().localName(),
                    card.issuer().display(), (card.actions() == null ? card.description()
                            : card.description() + " (actions: " + String.join(", ",
                                    card.actions().stream().map(
                                            ai.badmonkey.agentspaces.api.ad.CardAction::name).toList())
                            + ")")
                            // v0.1.26: what the agent can show (ISSUE-UiComponents FR-8)
                            + (card.declaresUi() ? " ui " + card.ui().components().size() + " component(s)" : ""));
            case AssetCard card -> new AdRow("asset", card.asset(),
                    card.issuer().display(), card.description() + " (" + card.uri() + ")" + operationsOf(card));
            case ai.badmonkey.agentspaces.api.ad.ModelCard model -> new AdRow("model", model.name() + "@" + model.version(),
                    model.issuer().display(), String.join(",", model.tasks()) + " on " + model.engine()
                            + (model.residency().containsKey("sites") ? ", at " + model.residency().get("sites") : "")
                            + ", " + model.servers().size() + " server(s)");
            case ai.badmonkey.agentspaces.api.ad.AppCard app -> new AdRow("app", app.name() + "@" + app.version(),
                    app.issuer().display(), app.kind() + "/" + app.shape() + (app.url().isBlank() ? "" : " at " + app.url())
                            + (app.ui() == null ? "" : ", " + app.ui().surfaces().size() + " surface(s) by " + app.ui().agent()));
            case CapabilityAdvertisement cap -> new AdRow("capability",
                    cap.capabilityType(), cap.issuer().display(),
                    "v" + cap.version() + " via " + cap.binding()
                            + (cap.parameters().containsKey("embedder")
                                    ? ", embedder " + cap.parameters().get("embedder")
                                            + (cap.parameters().containsKey("dimensions")
                                                    ? " (" + cap.parameters().get("dimensions") + " dimensions)" : "")
                                    : ""));
            case PeerAdvertisement peer -> new AdRow("peer",
                    peer.issuer().display(), peer.issuer().display(),
                    peer.roles().stream().map(Enum::name).sorted()
                            .reduce((a, b) -> a + " " + b).orElse(""));
            case SpaceAdvertisement space -> new AdRow("space", space.spaceName(),
                    space.issuer().display(), space.strategy().name());
            case GroupAdvertisement group -> new AdRow("group", group.name(),
                    group.issuer().display(), group.membershipPolicy().name());
            case ai.badmonkey.agentspaces.api.ad.RevocationAdvertisement revocation ->
                    new AdRow("revocation", revocation.revoked().display(),
                            revocation.issuer().display(), revocation.reason()
                                    + (revocation.successor() == null ? ""
                                            : " -> " + revocation.successor().display()));
            case ai.badmonkey.agentspaces.api.ad.CredentialRevocation revocation ->
                    new AdRow("revocation", revocation.target().kind().toLowerCase() + " "
                            + revocation.target().canonical(),
                            revocation.issuer().display(), revocation.reason());
        };
    }

    /**
     * Events after the given sequence number, oldest first.
     *
     * @param afterSeq replay starts after this sequence; 0 replays the ring
     * @return the matching events
     */
    public List<ConsoleEvent> eventsAfter(long afterSeq) {
        synchronized (events) {
            return events.stream().filter(event -> event.seq() > afterSeq).toList();
        }
    }

    /** The most recent event's sequence number, 0 before any activity. */
    public long lastSeq() {
        return sequence.get();
    }

    /** Cancels the view's space subscriptions. */
    @Override
    public void close() {
        subscriptions.forEach(subscription -> {
            try {
                subscription.close();
            } catch (Exception e) {
                // Closing an already-lapsed subscription is fine.
            }
        });
    }

    /** Starts a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** Assembles a {@link ConsoleView}. */
    public static final class Builder {

        private final Map<String, Watched> watched = new LinkedHashMap<>();
        private Supplier<List<GroupMembership.Member>> members = List::of;
        private Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>>
                channelModes = java.util.Map::of;
        private Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>>
                connectionSchemes = java.util.Map::of;
        private Supplier<List<? extends Advertisement>> ads = List::of;
        private InstantSource clock = InstantSource.system();
        private int eventCapacity = 512;
        private Supplier<java.util.Optional<ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipStatus>> membership =
                java.util.Optional::empty;
        private java.util.function.Consumer<java.util.function.Consumer<
                ai.badmonkey.agentspaces.peering.node.PeerNode.MembershipStatus>> membershipEvents;

        private Builder() {
        }

        /**
         * Watches a space: entries of the given types are counted as fleet
         * work (written, completed, queued, in progress).
         *
         * @param name      the console-local space name
         * @param space     the space, typically the console peer's replica
         * @param taskTypes the entry types that constitute work
         * @return this builder
         */
        public Builder space(String name, Space space, Class<?>... taskTypes) {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(space, "space");
            Watched w = watched.computeIfAbsent(name, key -> new Watched(space));
            if (w.space != space) {
                throw new IllegalArgumentException("space '" + name + "' already watched");
            }
            for (Class<?> type : taskTypes) {
                w.taskTypes.add(Objects.requireNonNull(type, "taskType"));
            }
            return this;
        }

        /**
         * Attributes completions to workers: result entries of the given type
         * written into the named space name their worker through the
         * extractor, and the view counts them per worker.
         *
         * @param spaceName  a space registered with {@link #space}
         * @param resultType the result entry type
         * @param workerOf   extracts the worker name from a result entry
         * @return this builder
         */
        public Builder results(String spaceName, Class<?> resultType,
                               Function<Object, String> workerOf) {
            Watched w = watched.get(spaceName);
            if (w == null) {
                throw new IllegalArgumentException("unknown space '" + spaceName
                        + "'; register it with space() first");
            }
            w.results.put(Objects.requireNonNull(resultType, "resultType"),
                    Objects.requireNonNull(workerOf, "workerOf"));
            return this;
        }

        /**
         * Supplies the membership roster, typically
         * {@code runtime.membership()::allMembers}.
         *
         * @param members the live member source, called per request
         * @return this builder
         */
        /**
         * Supplies the per-peer channel-authentication modes (spec §5.6),
         * typically {@code node::channelModes}; peers absent from the map show
         * as {@code "signed"}.
         *
         * @param channelModes the mode supplier
         * @return this builder
         */
        public Builder channelModes(
                Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>>
                        channelModes) {
            this.channelModes = java.util.Objects.requireNonNull(channelModes, "channelModes");
            return this;
        }

        /**
         * Supplies each connected peer's connection scheme, typically {@code node::connectionSchemes}
         * (srad/agentspaces-js.md JS-N-07); peers absent from the map show no scheme.
         *
         * @param connectionSchemes the scheme supplier
         * @return this builder
         */
        public Builder connectionSchemes(
                Supplier<java.util.Map<ai.badmonkey.agentspaces.common.id.PeerId, String>> connectionSchemes) {
            this.connectionSchemes = java.util.Objects.requireNonNull(connectionSchemes, "connectionSchemes");
            return this;
        }

        public Builder members(Supplier<List<GroupMembership.Member>> members) {
            this.members = Objects.requireNonNull(members, "members");
            return this;
        }

        /**
         * Supplies the advertisement roster from a discovery service.
         *
         * @param discovery the console peer's discovery service
         * @return this builder
         */
        public Builder discovery(DiscoveryService discovery) {
            Objects.requireNonNull(discovery, "discovery");
            this.ads = () -> discovery.find(Advertisement.class, ad -> true);
            return this;
        }

        /**
         * Supplies the advertisement roster directly.
         *
         * @param ads the live advertisement source, called per request
         * @return this builder
         */
        public Builder ads(Supplier<List<? extends Advertisement>> ads) {
            this.ads = Objects.requireNonNull(ads, "ads");
            return this;
        }

        /**
         * Shows a node's standing in a group (state, lost and retired members) and streams its changes: reads the
         * status from the node on demand and subscribes to its transitions.
         *
         * @param node  the console's node
         * @param group the group to show
         * @return this builder
         */
        public Builder membership(ai.badmonkey.agentspaces.peering.node.PeerNode node,
                                  ai.badmonkey.agentspaces.common.id.GroupId group) {
            Objects.requireNonNull(node, "node");
            Objects.requireNonNull(group, "group");
            this.membership = () -> node.membershipStatus(group);
            this.membershipEvents = listener -> node.onMembershipStatus(status -> {
                if (status.group().equals(group)) {
                    listener.accept(status);
                }
            });
            return this;
        }

        /**
         * Overrides the clock, for tests.
         *
         * @param clock the instant source stamped onto events
         * @return this builder
         */
        public Builder clock(InstantSource clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /**
         * Sizes the event ring (default 512).
         *
         * @param eventCapacity the most events kept for SSE replay
         * @return this builder
         */
        public Builder eventCapacity(int eventCapacity) {
            if (eventCapacity < 1) {
                throw new IllegalArgumentException("eventCapacity must be positive");
            }
            this.eventCapacity = eventCapacity;
            return this;
        }

        /** Builds the view and subscribes it to its spaces. */
        public ConsoleView build() {
            return new ConsoleView(this);
        }
    }

    private static final class Watched {
        private final Space space;
        private final List<Class<?>> taskTypes = new ArrayList<>();
        private final Map<Class<?>, Function<Object, String>> results = new LinkedHashMap<>();
        private final AtomicInteger written = new AtomicInteger();
        private final AtomicInteger completed = new AtomicInteger();
        private final Map<String, AtomicInteger> perWorker = new ConcurrentHashMap<>();
        /**
         * The entries counted written and not yet completed or withdrawn, so a completion can tell whether its entry
         * was counted; bounded like the worker map (ASF-031): past the bound the oldest is forgotten, and should that
         * entry complete later it counts as written once more.
         */
        private final java.util.Set<ai.badmonkey.agentspaces.api.entry.EntryId> open =
                java.util.Collections.newSetFromMap(new LinkedHashMap<>(64, 0.75f, false) {
                    @Override
                    protected boolean removeEldestEntry(
                            Map.Entry<ai.badmonkey.agentspaces.api.entry.EntryId, Boolean> eldest) {
                        return size() > MAX_OPEN;
                    }
                });

        private Watched(Space space) {
            this.space = space;
        }

        private void opened(ai.badmonkey.agentspaces.api.entry.EntryId id) {
            synchronized (open) {
                open.add(id);
            }
        }

        /** Forgets an entry; whether it was counted written. */
        private boolean closed(ai.badmonkey.agentspaces.api.entry.EntryId id) {
            synchronized (open) {
                return open.remove(id);
            }
        }
    }

    /** Most open entries remembered per watched space. */
    private static final int MAX_OPEN = 65_536;
}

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

package ai.badmonkey.agentspaces.discovery;

import ai.badmonkey.agentspaces.api.ad.ModelCard;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.AdvertisementSigner;
import ai.badmonkey.agentspaces.identity.PeerIdentity;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A model server's {@link ModelCard}s, for any framework (SPEC §6.1a.1; srad/springai-callback-updates.md SCU-C-01 to
 * C-03): publishes one signed card per served model and refreshes it while the server takes part, and withdraws them
 * when it leaves. Withdrawing issues a newer version of each card that serves no task and names no server (decision D2):
 * the ad cache keeps only the newest version of an id, so every reader drops the server within a gossip round instead of
 * waiting out the old card's TTL, and a lookup by task ({@code serves(task)} with a server) never finds it. Publishing
 * again issues a newer version still, so a rejoin supersedes the withdrawal. Issue times are whole milliseconds and
 * strictly increase per card, so two versions never tie on the wire.
 */
public final class ModelCardPublisher implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ModelCardPublisher.class.getName());

    /** Default card lease; refreshed at a third of it. */
    public static final Duration DEFAULT_TTL = Duration.ofMinutes(15);

    /**
     * What a card says about its model, beyond its name and server.
     *
     * @param tasks      the task kinds served, e.g. {@code chat}
     * @param version    the model's version; empty when unknown
     * @param modality   the modality; empty when unknown
     * @param licence    the licence identifier; empty when unknown
     * @param engine     what serves it ({@code provider}, {@code ollama}, ...); empty when unknown
     * @param provenance provenance metadata
     */
    public record Details(List<String> tasks, String version, String modality, String licence, String engine,
                          Map<String, String> provenance) {
        public Details {
            tasks = List.copyOf(Objects.requireNonNull(tasks, "tasks"));
            version = version == null ? "" : version;
            modality = modality == null ? "" : modality;
            licence = licence == null ? "" : licence;
            engine = engine == null ? "" : engine;
            provenance = provenance == null ? Map.of() : Map.copyOf(provenance);
        }

        /** A card that says only which tasks the model serves. */
        public static Details of(String... tasks) {
            return new Details(List.of(tasks), "", "", "", "", Map.of());
        }
    }

    private final PeerIdentity identity;
    private final GroupId group;
    private final DiscoveryService discovery;
    private final List<String> models;
    private final Details details;
    private final Duration ttl;
    private final InstantSource clock;
    private final AdvertisementSigner signer = new AdvertisementSigner();
    private final Map<String, Instant> lastIssued = new ConcurrentHashMap<>();
    private volatile List<ModelCard> cards = List.of();
    private volatile boolean active;
    private volatile ai.badmonkey.agentspaces.common.time.Periodic refresher;
    private volatile boolean closed;

    /**
     * @param identity  the serving peer, which signs the cards
     * @param group     the group
     * @param discovery the group's discovery
     * @param models    the served model names
     * @param details   what each card says
     * @param ttl       the card lease; null for {@link #DEFAULT_TTL}
     * @param clock     the clock; null for the system clock
     */
    public ModelCardPublisher(PeerIdentity identity, GroupId group, DiscoveryService discovery, List<String> models, Details details,
                              Duration ttl, InstantSource clock) {
        this.identity = Objects.requireNonNull(identity, "identity");
        this.group = Objects.requireNonNull(group, "group");
        this.discovery = Objects.requireNonNull(discovery, "discovery");
        this.models = List.copyOf(Objects.requireNonNull(models, "models"));
        this.details = Objects.requireNonNull(details, "details");
        this.ttl = ttl == null ? DEFAULT_TTL : ttl;
        this.clock = clock == null ? InstantSource.system() : clock;
    }

    /** The id of a model's card on a peer: {@code aspace://<group>/model/<model>[@version]/<peer>}. */
    public static String cardId(GroupId group, String model, String version, PeerId peer) {
        return "aspace://" + group.value() + "/model/" + model + (version == null || version.isEmpty() ? "" : "@" + version)
                + "/" + peer.value();
    }

    /** The card naming {@code peer} a server of {@code model}. */
    public static ModelCard card(GroupId group, PeerId peer, String model, Details details, Instant issued, Duration ttl) {
        return new ModelCard(cardId(group, model, details.version(), peer), peer, group, issued, ttl, model, details.version(),
                details.tasks(), details.modality(), Map.of(), details.licence(), details.provenance(), Map.of(), Map.of(), Map.of(),
                details.engine(), List.of(peer));
    }

    /** The withdrawn version of a card: the same id and model, issued later, serving no task and naming no server. */
    public static ModelCard withdrawn(ModelCard card, Instant issued) {
        return new ModelCard(card.id(), card.issuer(), card.group(), issued, card.ttl(), card.name(), card.version(), List.of(),
                card.modality(), Map.of(), card.licence(), card.provenance(), Map.of(), Map.of(), Map.of(), card.engine(), List.of());
    }

    /** Whether a card is a withdrawal: it serves no task and names no server. A console lists it as withdrawn, or not at all. */
    public static boolean isWithdrawn(ModelCard card) {
        return card.tasks().isEmpty() && card.servers().isEmpty();
    }

    /**
     * An issue time later than the last one this publisher gave the card: whole milliseconds, at least one past the
     * last, so a withdrawal and a rejoin in the same millisecond still order.
     */
    public static Instant after(Instant last, Instant now) {
        Instant t = now.truncatedTo(ChronoUnit.MILLIS);
        return last != null && !t.isAfter(last) ? last.plusMillis(1) : t;
    }

    /** Publishes (or refreshes) every card and marks the server as taking part. */
    public synchronized List<ModelCard> publish() {
        active = true;
        List<ModelCard> out = new ArrayList<>(models.size());
        for (String model : models) {
            String id = cardId(group, model, details.version(), identity.peerId());
            try {
                ModelCard card = card(group, identity.peerId(), model, details, next(id), ttl);
                discovery.publish(signer.sign(card, identity));
                out.add(card);
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "model-card publish failed for '" + model + "'; the next refresh tries again", e);
            }
        }
        cards = List.copyOf(out);
        return cards;
    }

    /**
     * Publishes the cards again only while the server takes part, under the same lock as {@link #withdraw}, so a refresh
     * already under way when the cards are withdrawn cannot publish them again (review finding 5).
     */
    synchronized void refresh() {
        if (active && !closed) {
            publish();
        }
    }

    /** Withdraws every card now and stops refreshing them; {@link #publish} rejoins. */
    public synchronized List<ModelCard> withdraw() {
        active = false;
        List<ModelCard> out = new ArrayList<>();
        for (ModelCard card : cards) {
            try {
                ModelCard gone = withdrawn(card, next(card.id()));
                discovery.publish(signer.sign(gone, identity));
                out.add(gone);
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "model-card withdrawal failed for '" + card.name() + "'; it lapses at its TTL", e);
            }
        }
        cards = List.of();
        return out;
    }

    /** Whether the server takes part: published and not withdrawn. */
    public boolean active() {
        return active;
    }

    /** The cards published last; empty after a withdrawal. */
    public List<ModelCard> cards() {
        return cards;
    }

    /**
     * Refreshes the cards at a third of their TTL while the server takes part, on the clock's time source (the core's
     * thread policy, srad/agentspaces-event-loop.md EL-X-06 to X-08), until closed.
     */
    public synchronized void start() {
        if (refresher != null || closed) {
            return;
        }
        Duration every = Duration.ofMillis(Math.max(1000, ttl.toMillis() / 3));
        refresher = ai.badmonkey.agentspaces.common.time.Periodic.every(ai.badmonkey.agentspaces.common.time.Waits.base(clock),
                every, "model-cards-" + group.value(), () -> {
                    if (closed) {
                        return false;
                    }
                    refresh();
                    return true;
                });
    }

    /** Stops refreshing; the cards stay until withdrawn or lapsed. */
    @Override
    public synchronized void close() {
        closed = true;
        ai.badmonkey.agentspaces.common.time.Periodic p = refresher;
        refresher = null;
        if (p != null) {
            p.close();
        }
    }

    private Instant next(String id) {
        Instant issued = after(lastIssued.get(id), clock.instant());
        lastIssued.put(id, issued);
        return issued;
    }
}

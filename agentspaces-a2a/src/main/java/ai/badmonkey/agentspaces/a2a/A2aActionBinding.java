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
package ai.badmonkey.agentspaces.a2a;

import ai.badmonkey.agentspaces.a2a.A2aMessages.Artifact;
import ai.badmonkey.agentspaces.a2a.A2aMessages.Incoming;
import ai.badmonkey.agentspaces.a2a.A2aMessages.Message;
import ai.badmonkey.agentspaces.a2a.A2aMessages.Part;
import ai.badmonkey.agentspaces.a2a.A2aMessages.States;
import ai.badmonkey.agentspaces.a2a.A2aMessages.Status;
import ai.badmonkey.agentspaces.a2a.A2aMessages.Task;
import ai.badmonkey.agentspaces.api.ad.AgentCard;
import ai.badmonkey.agentspaces.api.ad.CardAction;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Typed A2A tasks for card actions (srad/agentspaces-springai-agent.md §3.10, SAA-A-01 to A-09): every invocable
 * action ({@code take} or {@code embabel-action}, with a space) whose consumed and produced records this peer holds is
 * an A2A skill a partner can call with the action's own record.
 *
 * <ul>
 *   <li>A data part decodes to the consumed record, strictly (every component, nothing it does not name); a lone text
 *       part fills a record with one {@code String} component; anything else is refused naming the record.</li>
 *   <li>The entry is written into the action's space, addressed as its kind requires ({@code aspace.action} for an
 *       {@code embabel-action}), with {@code a2a.task}, {@code aspace.session} (the caller's {@code contextId}
 *       under the caller's name, which continues one conversation across tasks) and {@code a2a.caller}.</li>
 *   <li>State reads out of the space: the entry readable is {@code submitted}, claimed is {@code working}, a result of
 *       the produced type tagged with the task is {@code completed} with one artifact of one part (a text part for a
 *       record of one {@code String}, else a data part, as Spring AI Agent's own A2A server answers), and an entry
 *       gone with its write lease is {@code failed}. A runtime's {@link A2aRunProtocol} adds
 *       {@code failed} with a reason, {@code canceled}, {@code input-required} and a waiting {@code working}.</li>
 *   <li>A follow-up message on an {@code input-required} task is the answer; cancel takes back an unclaimed entry,
 *       or asks the runtime to cancel its run.</li>
 *   <li>Only the task's caller sees, answers or cancels it; for anyone else it does not exist.</li>
 * </ul>
 */
public final class A2aActionBinding implements A2aTasks {

    /** The tag naming a task's entries and results. */
    public static final String TASK_TAG = "a2a.task";
    /** The tag naming the authenticated caller. */
    public static final String CALLER_TAG = "a2a.caller";
    /** The tag naming the peer that wrote a task's entry, the only peer besides the runtime that may cancel it. */
    public static final String CALLER_PEER_TAG = "aspace.caller-peer";

    /** The tag naming the conversation: the caller's {@code contextId}, scoped to the caller. */
    public static final String SESSION_TAG = "aspace.session";

    /**
     * The session a task's entries carry: an authenticated caller's {@code contextId} under the caller's name, so one
     * partner naming another's {@code contextId} never joins that conversation; the bare {@code contextId} otherwise.
     *
     * @param caller    the authenticated subject, or null or blank
     * @param contextId the caller's {@code contextId}
     * @return the session id
     */
    public static String sessionOf(String caller, String contextId) {
        return caller == null || caller.isBlank() ? contextId : caller + "/" + contextId;
    }
    /** The tag addressing an {@code embabel-action}'s input (SPEC §10.6). */
    public static final String ACTION_TAG = "aspace.action";

    private static final int MAX_TRACKED_TASKS = 4_096;

    private record Action(AgentCard card, CardAction action, Class<?> in, Class<?> out) {
    }

    private record Tracked(String contextId, String agent, String caller, Action action, EntryHandle handle,
                           List<Message> history, Instant deadline, boolean canceled) {

        Tracked with(List<Message> more, boolean cancel) {
            List<Message> all = new ArrayList<>(history);
            all.addAll(more);
            return new Tracked(contextId, agent, caller, action, handle, List.copyOf(all), deadline,
                    canceled || cancel);
        }
    }

    private final Supplier<List<AgentCard>> cards;
    private final Function<String, Space> spaces;
    private final Lease taskLease;
    private final ClassLoader loader;
    private final InstantSource clock;
    private final ObjectMapper json = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
    private final Map<String, Tracked> tasks = java.util.Collections.synchronizedMap(
            new LinkedHashMap<>(64, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Tracked> eldest) {
                    return size() > MAX_TRACKED_TASKS;
                }
            });
    private volatile A2aRunProtocol protocol;

    /**
     * Creates the binding.
     *
     * @param cards     the group's live cards
     * @param spaces    the group's spaces by name
     * @param taskLease the write lease of a task's entry
     * @param loader    where the actions' record classes are loaded from
     * @param clock     the space's clock
     */
    private volatile String callerPeer = "";

    public A2aActionBinding(Supplier<List<AgentCard>> cards, Function<String, Space> spaces, Lease taskLease,
                            ClassLoader loader, InstantSource clock) {
        this.cards = Objects.requireNonNull(cards, "cards");
        this.spaces = Objects.requireNonNull(spaces, "spaces");
        this.taskLease = Objects.requireNonNull(taskLease, "taskLease");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Names this gateway's peer on every entry it writes ({@link #CALLER_PEER_TAG}), so a runtime that honours the tag
     * takes cancels and answers for those runs only from this peer, which also writes them.
     *
     * @param peerId this peer's id
     * @return this binding
     */
    public A2aActionBinding callerPeer(String peerId) {
        this.callerPeer = peerId == null ? "" : peerId;
        return this;
    }

    /**
     * Adds a runtime's run protocol: failures with a reason, cancels, and runs that wait for an answer.
     *
     * @param protocol the protocol
     * @return this binding
     */
    public A2aActionBinding runProtocol(A2aRunProtocol protocol) {
        this.protocol = Objects.requireNonNull(protocol, "protocol");
        return this;
    }

    // ---------------------------------------------------------------- A2aTasks

    @Override
    public boolean serves(String agentName) {
        return !actions(agentName).isEmpty();
    }

    @Override
    public Task send(String agentName, Incoming message, String caller) {
        if (message.taskId() != null) {
            return followUp(message, caller);
        }
        List<Action> actions = actions(agentName);
        if (actions.isEmpty()) {
            throw A2aRequestException.invalidParams("no typed action of agent '" + agentName + "'");
        }
        Object entry = null;
        Action chosen = null;
        List<String> refusals = new ArrayList<>();
        for (Action action : actions) {
            try {
                entry = decode(message, action.in());
                chosen = action;
                break;
            } catch (IllegalArgumentException e) {
                refusals.add(e.getMessage());
            }
        }
        if (chosen == null) {
            throw A2aRequestException.invalidParams(String.join("; ", refusals));
        }
        String taskId = UUID.randomUUID().toString();
        String contextId = message.contextId() == null ? UUID.randomUUID().toString() : message.contextId();
        Map<String, String> tags = new LinkedHashMap<>();
        if (CardAction.EMBABEL_ACTION.equals(chosen.action().kind())) {
            tags.put(ACTION_TAG, chosen.card().agent().localName() + "." + chosen.action().name());
        }
        tags.put(TASK_TAG, taskId);
        tags.put(SESSION_TAG, sessionOf(caller, contextId));
        if (!callerPeer.isEmpty()) {
            tags.put(CALLER_PEER_TAG, callerPeer);
        }
        if (caller != null && !caller.isBlank()) {
            tags.put(CALLER_TAG, caller);
        }
        Space space = spaces.apply(chosen.action().space());
        EntryHandle handle = space.write(entry, taskLease, tags);
        Message request = new Message("user", message.parts(), UUID.randomUUID().toString(), taskId, "message");
        tasks.put(taskId, new Tracked(contextId, agentName, caller == null ? "" : caller, chosen, handle,
                List.of(request), clock.instant().plus(taskLease.duration()), false));
        return get(taskId, caller).orElseThrow();
    }

    @Override
    public Optional<Task> get(String taskId, String caller) {
        Tracked tracked = mine(taskId, caller);
        if (tracked == null) {
            return Optional.empty();
        }
        Space space = spaces.apply(tracked.action().action().space());
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put("agentspaces.agent", tracked.agent());
        metadata.put("agentspaces.action", tracked.action().action().name());
        List<Message> history = new ArrayList<>(tracked.history());

        Optional<Space.Entry<?>> result = result(space, tracked, taskId);
        if (result.isPresent()) {
            Object value = result.get().value();
            String text = textOf(value);
            // One part, as Spring AI Agent's own A2A server answers: a record of one String is its text, any other
            // record its data, so a client's default conversion of a single part applies.
            Part part = singleString(value) ? Part.text(text) : Part.ofData(json.valueToTree(value));
            Artifact artifact = new Artifact(stableId("artifact:" + taskId), "result", List.of(part));
            history.add(new Message("agent", List.of(Part.text(text)), stableId("reply:" + taskId), taskId,
                    "message"));
            // the result's provenance: the space-authenticated writer (ASF-032)
            metadata.put("agentspaces.result.issuer", result.get().issuer().encoded());
            return Optional.of(task(taskId, tracked, new Status(States.COMPLETED), List.of(artifact), history,
                    metadata));
        }
        A2aRunProtocol run = protocol;
        if (run != null) {
            Optional<A2aRunProtocol.Outcome> outcome = run.outcome(space, taskId);
            if (outcome.isPresent()) {
                A2aRunProtocol.Outcome o = outcome.get();
                Message statusMessage = o.message() == null || o.message().isEmpty() ? null
                        : new Message("agent", List.of(new Part("text", o.message(), null,
                        o.metadata().isEmpty() ? null : Map.copyOf(o.metadata()))),
                        stableId("status:" + taskId + ":" + o.state() + ":" + o.message()), taskId, "message");
                return Optional.of(task(taskId, tracked, new Status(o.state(), statusMessage), List.of(), history,
                        metadata));
            }
        }
        if (tracked.canceled()) {
            return Optional.of(task(taskId, tracked, new Status(States.CANCELED), List.of(), history, metadata));
        }
        if (!space.readAllEntries(Template.of(tracked.action().in()).whereTag(TASK_TAG, Matchers.eq(taskId)), 1)
                .isEmpty()) {
            return Optional.of(task(taskId, tracked, new Status(States.SUBMITTED), List.of(), history, metadata));
        }
        if (clock.instant().isBefore(tracked.deadline())) {
            return Optional.of(task(taskId, tracked, new Status(States.WORKING), List.of(), history, metadata));
        }
        Message failed = new Message("agent", List.of(Part.text("no worker took the task before its lease expired")),
                stableId("status:" + taskId), taskId, "message");
        // the moment it failed is when the write lease lapsed (A2A 1.0 TaskStatus.timestamp)
        return Optional.of(task(taskId, tracked, new Status(States.FAILED, failed).at(tracked.deadline()), List.of(), history, metadata));
    }

    @Override
    public Optional<Task> cancel(String taskId, String caller) {
        Tracked tracked = mine(taskId, caller);
        if (tracked == null) {
            return Optional.empty();
        }
        Optional<Task> current = get(taskId, caller);
        if (current.isPresent() && terminal(current.get().status().state())) {
            return current;
        }
        Space space = spaces.apply(tracked.action().action().space());
        // Withdraw an unclaimed entry by taking it, which no worker can race; a claimed one is the runtime's to stop
        // (withdrawing it from under its worker would lose the worker's result).
        boolean withdrawn;
        try {
            Optional<? extends ai.badmonkey.agentspaces.api.space.TakenEntry<?>> unclaimed = space.take(
                    Template.of(tracked.action().in()).whereTag(TASK_TAG, Matchers.eq(taskId)),
                    Lease.of(java.time.Duration.ofSeconds(30)), java.time.Duration.ZERO);
            unclaimed.ifPresent(space::complete);
            withdrawn = unclaimed.isPresent();
        } catch (RuntimeException e) {
            withdrawn = false;
        }
        if (withdrawn) {
            tasks.put(taskId, tracked.with(List.of(), true));
        } else if (protocol != null) {
            protocol.cancel(space, taskId, caller);
        } else {
            tasks.put(taskId, tracked.with(List.of(), true));
        }
        return get(taskId, caller);
    }

    // ---------------------------------------------------------------- answers

    /** A follow-up message: the caller's answer to a run that waits for it (SAA-A-05). */
    private Task followUp(Incoming message, String caller) {
        Tracked tracked = mine(message.taskId(), caller);
        if (tracked == null) {
            throw new A2aRequestException(-32001, "TASK_NOT_FOUND", "task not found");
        }
        Task current = get(message.taskId(), caller).orElseThrow();
        if (!States.INPUT_REQUIRED.equals(current.status().state()) || protocol == null) {
            throw new A2aRequestException(-32602, "INVALID_PARAMS", "task " + message.taskId() + " is "
                    + current.status().state() + ", not waiting for the caller's input");
        }
        String valueJson;
        try {
            Optional<Object> data = message.firstData();
            valueJson = data.isPresent() ? json.writeValueAsString(data.get())
                    : json.writeValueAsString(message.firstText().orElse(""));
        } catch (JsonProcessingException e) {
            throw A2aRequestException.invalidParams("the answer is not JSON: " + e.getOriginalMessage());
        }
        Map<String, String> tags = new LinkedHashMap<>();
        tags.put(TASK_TAG, message.taskId());
        tags.put(SESSION_TAG, sessionOf(tracked.caller(), tracked.contextId()));
        if (!tracked.caller().isEmpty()) {
            tags.put(CALLER_TAG, tracked.caller());
        }
        protocol.answer(spaces.apply(tracked.action().action().space()), message.taskId(), valueJson, tags);
        tasks.put(message.taskId(), tracked.with(List.of(new Message("user", message.parts(),
                UUID.randomUUID().toString(), message.taskId(), "message")), false));
        return get(message.taskId(), caller).orElseThrow();
    }

    // ---------------------------------------------------------------- internals

    /** The invocable actions of an agent whose records this peer holds. */
    private List<Action> actions(String agentName) {
        List<Action> out = new ArrayList<>();
        for (AgentCard card : cards.get()) {
            if (!card.agent().localName().equals(agentName) || card.actions() == null) {
                continue;
            }
            for (CardAction action : card.actions()) {
                if (!action.invocable() || action.space() == null || action.space().isBlank()
                        || action.consumes().size() != 1 || action.produces().size() != 1) {
                    continue;
                }
                Optional<Class<?>> in = load(action.consumes().get(0));
                Optional<Class<?>> outType = load(action.produces().get(0));
                if (in.isPresent() && outType.isPresent()) {
                    out.add(new Action(card, action, in.get(), outType.get()));
                }
            }
        }
        return out;
    }

    /** A schema name's record class: the name before its version ({@code com.acme.Order#v1}). */
    private Optional<Class<?>> load(String schema) {
        int version = schema.indexOf('#');
        try {
            Class<?> type = Class.forName(version < 0 ? schema : schema.substring(0, version), false, loader);
            return type.isRecord() ? Optional.of(type) : Optional.empty();
        } catch (ClassNotFoundException | LinkageError e) {
            return Optional.empty();
        }
    }

    /** A message's part as the action's record (SAA-A-02). */
    private Object decode(Incoming message, Class<?> type) {
        Optional<Object> data = message.firstData();
        if (data.isPresent()) {
            try {
                JsonNode tree = data.get() instanceof JsonNode node ? node : json.valueToTree(data.get());
                return json.treeToValue(tree, type);
            } catch (JsonProcessingException | IllegalArgumentException e) {
                throw new IllegalArgumentException("the data part is not a " + type.getName() + ": "
                        + (e instanceof JsonProcessingException j ? j.getOriginalMessage() : e.getMessage()));
            }
        }
        Optional<String> text = message.firstText();
        java.lang.reflect.RecordComponent[] components = type.getRecordComponents();
        if (text.isPresent() && components.length == 1 && components[0].getType() == String.class) {
            try {
                return type.getDeclaredConstructor(String.class).newInstance(text.get());
            } catch (ReflectiveOperationException e) {
                throw new IllegalArgumentException("cannot make a " + type.getName() + " from text: " + e);
            }
        }
        throw new IllegalArgumentException("a " + type.getName() + " is sent as a data part"
                + (components.length == 1 && components[0].getType() == String.class ? " or a text part" : ""));
    }

    private Optional<Space.Entry<?>> result(Space space, Tracked tracked, String taskId) {
        List<? extends Space.Entry<?>> found = space.readAllEntries(
                Template.of(tracked.action().out()).whereTag(TASK_TAG, Matchers.eq(taskId)), 1);
        return found.isEmpty() ? Optional.empty() : Optional.of(found.get(0));
    }

    private static boolean singleString(Object value) {
        java.lang.reflect.RecordComponent[] components = value.getClass().getRecordComponents();
        return components != null && components.length == 1 && components[0].getType() == String.class;
    }

    /** A result's text: its {@code text} or {@code summary} component, else its JSON (§3.10). */
    private String textOf(Object value) {
        if (value instanceof Record record) {
            for (String name : List.of("text", "summary")) {
                for (java.lang.reflect.RecordComponent c : record.getClass().getRecordComponents()) {
                    if (c.getName().equals(name) && c.getType() == String.class) {
                        try {
                            Object text = c.getAccessor().invoke(record);
                            if (text != null) {
                                return (String) text;
                            }
                        } catch (ReflectiveOperationException e) {
                            // fall through to JSON
                        }
                    }
                }
            }
        }
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            return String.valueOf(value);
        }
    }

    private Tracked mine(String taskId, String caller) {
        Tracked tracked = taskId == null ? null : tasks.get(taskId);
        if (tracked == null) {
            return null;
        }
        String who = caller == null ? "" : caller;
        return tracked.caller().equals(who) ? tracked : null; // another caller's task does not exist (SAA-A-09)
    }

    private static Task task(String taskId, Tracked tracked, Status status, List<Artifact> artifacts,
                             List<Message> history, Map<String, String> metadata) {
        return new Task(taskId, tracked.contextId(), status, artifacts, List.copyOf(history), "task",
                Map.copyOf(metadata));
    }

    private static boolean terminal(String state) {
        return States.terminal(state);
    }

    private static String stableId(String seed) {
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
    }
}

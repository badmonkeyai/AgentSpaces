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
package ai.badmonkey.agentspaces.agent.spi;

import ai.badmonkey.agentspaces.agent.TakeContext;
import ai.badmonkey.agentspaces.api.ad.CardAction;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * A take bound from data instead of an annotated method (srad/agentspaces-springai-agent.md §3.7, decision 2): the
 * entry and result types, the space and lease, the card action it advertises, and a handler. A host whose work is not
 * a typed method (a Spring AI Agent built by a builder, a closure in Groovy, Clojure or Ruby) binds it through
 * {@code GroupContext.bindTakes}; the binder runs it through the same take loop, crash semantics and result writing as
 * a {@code @SpaceTake} method.
 *
 * <p>An unscoped take ({@code kind} {@code take}) claims every entry of its type in its space, as a {@code @SpaceTake}
 * does: a <em>stage</em>. A {@linkplain #asFunction() scoped} take claims only entries tagged
 * {@code aspace.action=<agent>.<name>}, as an {@link ImpliedBinding} does, and advertises the kind
 * {@code embabel-action} (SPEC §10.4, §10.6: an addressed take, whatever framework serves it): a <em>function</em>.
 *
 * @param name        the card action's name; no {@code .}, {@code (}, {@code /} or whitespace, since it becomes a tag value
 * @param entryType   the entry type the take matches
 * @param resultType  the result type it writes
 * @param space       the space to take from, or empty for the group's sole space
 * @param lease       the take lease, a duration string ({@code 10m}, {@code PT1M})
 * @param pollTimeout the take poll, a duration string
 * @param concurrency concurrent takes on this peer, at least 1
 * @param description the action's description for the card
 * @param kind        the card kind: {@code take} or {@code embabel-action}
 * @param scoped      whether the take claims only entries addressed to it
 * @param pre         the action's precondition terms
 * @param post        the action's postcondition terms
 * @param cost        the action's cost hint, or empty
 * @param handler     the work
 */
public record TypedTake(String name, Class<?> entryType, Class<?> resultType, String space, String lease,
                        String pollTimeout, int concurrency, String description, String kind, boolean scoped,
                        List<String> pre, List<String> post, String cost, TakeHandler handler) {

    /** A typed handler; {@link #of} casts the entry so callers never see {@code Object}. */
    @FunctionalInterface
    public interface Handler<I, O> {
        O handle(I entry, TakeContext context) throws Exception;
    }

    public TypedTake {
        Objects.requireNonNull(name, "name");
        if (name.isBlank() || name.chars().anyMatch(c -> c == '.' || c == '(' || c == '/' || Character.isWhitespace(c))) {
            throw new IllegalArgumentException("a typed take's name is a card action name and a tag value: no '.', '(',"
                    + " '/' or whitespace: '" + name + "'");
        }
        Objects.requireNonNull(entryType, "entryType");
        Objects.requireNonNull(resultType, "resultType");
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(lease, "lease");
        Objects.requireNonNull(pollTimeout, "pollTimeout");
        space = space == null ? "" : space;
        description = description == null ? "" : description;
        cost = cost == null ? "" : cost;
        pre = pre == null ? List.of() : List.copyOf(pre);
        post = post == null ? List.of() : List.copyOf(post);
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be at least 1: " + name);
        }
        if (!CardAction.INVOCABLE.contains(kind)) {
            throw new IllegalArgumentException("a typed take advertises an invocable kind, not '" + kind + "': " + name);
        }
        if (scoped != CardAction.EMBABEL_ACTION.equals(kind)) {
            throw new IllegalArgumentException("a scoped take advertises 'embabel-action' and an unscoped one 'take': "
                    + name);
        }
        // lease and pollTimeout are parsed at bind time, with @SpaceTake's parser and refusal messages
    }

    /**
     * A take with {@code @SpaceTake}'s defaults: the group's sole space, a {@code 10m} lease, a {@code 1s} poll, one
     * at a time, unscoped (kind {@code take}).
     *
     * @param name    the card action's name
     * @param in      the entry type
     * @param out     the result type
     * @param handler the work
     * @param <I>     the entry type
     * @param <O>     the result type
     * @return the take
     */
    public static <I, O> TypedTake of(String name, Class<I> in, Class<O> out, Handler<? super I, ? extends O> handler) {
        Objects.requireNonNull(in, "in");
        Objects.requireNonNull(handler, "handler");
        return new TypedTake(name, in, out, "", "10m", "1s", 1, "", CardAction.TAKE, false,
                List.of(), List.of(), "", (entry, context) -> handler.handle(in.cast(entry), context));
    }

    public TypedTake withSpace(String space) {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description, kind,
                scoped, pre, post, cost, handler);
    }

    public TypedTake withLease(Duration lease) {
        return new TypedTake(name, entryType, resultType, space, lease.toString(), pollTimeout, concurrency, description,
                kind, scoped, pre, post, cost, handler);
    }

    public TypedTake withPollTimeout(Duration poll) {
        return new TypedTake(name, entryType, resultType, space, lease, poll.toString(), concurrency, description, kind,
                scoped, pre, post, cost, handler);
    }

    public TypedTake withConcurrency(int concurrency) {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description, kind,
                scoped, pre, post, cost, handler);
    }

    public TypedTake withDescription(String description) {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description, kind,
                scoped, pre, post, cost, handler);
    }

    public TypedTake withContract(List<String> pre, List<String> post, String cost) {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description, kind,
                scoped, pre, post, cost, handler);
    }

    /** A function: claims only entries tagged {@code aspace.action=<agent>.<name>}; advertised as an {@code embabel-action}. */
    public TypedTake asFunction() {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description,
                CardAction.EMBABEL_ACTION, true, pre, post, cost, handler);
    }

    /** A stage: claims every entry of its type in its space; advertised as a {@code take}. */
    public TypedTake asStage() {
        return new TypedTake(name, entryType, resultType, space, lease, pollTimeout, concurrency, description,
                CardAction.TAKE, false, pre, post, cost, handler);
    }
}

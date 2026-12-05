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
package ai.badmonkey.agentspaces.agent;

import ai.badmonkey.agentspaces.agent.spi.TypedTake;
import ai.badmonkey.agentspaces.agent.spi.TypedTakes;
import ai.badmonkey.agentspaces.api.ad.CardAction;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Typed takes (srad/agentspaces-springai-agent.md §3.7, decision 2): an agent bound from data instead of annotated
 * methods runs through the binder's own take loop, crash semantics and result writing, advertises one card with one
 * action per take, and can be placed by a flow as a stage.
 */
class TypedTakeBindingTest {

    public record Hello(String name) {
    }

    public record Greeting(String text) {
    }

    private static final Lease MINUTE = Lease.of(Duration.ofMinutes(1));

    private final PeerIdentity identity = PeerIdentity.generate();
    private final LocalSpace work = LocalSpace.builder("work", identity.agent("host")).build();
    private final LocalSpace lane = LocalSpace.builder("lane", identity.agent("host")).build();
    private final AgentBinder binder = new AgentBinder(identity, GroupId.of("zTyped"), null, InstantSource.system())
            .space("work", work).space("lane", lane);

    @AfterEach
    void tearDown() {
        binder.close();
        work.close();
        lane.close();
    }

    private static TypedTake greet() {
        return TypedTake.of("greet", Hello.class, Greeting.class, (hello, context) -> new Greeting("Hi " + hello.name()))
                .withSpace("work").withPollTimeout(Duration.ofMillis(100)).withDescription("Greets a person");
    }

    @Test
    @Timeout(30)
    void anUnscopedTypedTakeIsAStageServedLikeASpaceTake() throws Exception {
        AgentBinder.Bound bound = binder.bindTakes(null, TypedTakes.of("greeter", greet())
                .withDescription("Greets people").withMeta(Map.of("framework", "test")));

        work.write(new Hello("Ada"), MINUTE);
        assertThat(await(() -> work.readAll(Template.of(Greeting.class), 10))).containsExactly(new Greeting("Hi Ada"));
        assertThat(work.readAll(Template.of(Hello.class), 10)).isEmpty(); // taken and completed

        assertThat(bound.agentId().localName()).isEqualTo("greeter");
        assertThat(bound.card().description()).isEqualTo("Greets people");
        assertThat(bound.card().costHints()).containsEntry("framework", "test");
        CardAction action = bound.card().actions().get(0);
        assertThat(action.name()).isEqualTo("greet");
        assertThat(action.kind()).isEqualTo(CardAction.TAKE);
        assertThat(action.space()).isEqualTo("work");
        assertThat(action.description()).isEqualTo("Greets a person");
        assertThat(action.consumes()).singleElement().asString().contains("Hello");
        assertThat(action.produces()).singleElement().asString().contains("Greeting");
        assertThat(bound.card().spaceBindings()).containsValue("work");
    }

    @Test
    @Timeout(30)
    void aFunctionClaimsOnlyEntriesAddressedToItAndAdvertisesAnAddressedTake() throws Exception {
        AgentBinder.Bound bound = binder.bindTakes("desk", List.of(greet().asFunction()));
        assertThat(bound.card().actions().get(0).kind()).isEqualTo(CardAction.EMBABEL_ACTION);

        work.write(new Hello("unaddressed"), MINUTE);
        work.write(new Hello("addressed"), MINUTE, Map.of("aspace.action", "desk.greet"));
        assertThat(await(() -> work.readAll(Template.of(Greeting.class), 10))).containsExactly(new Greeting("Hi addressed"));
        Thread.sleep(300); // give a wrong claim the chance to happen
        assertThat(work.readAll(Template.of(Hello.class), 10)).containsExactly(new Hello("unaddressed"));
    }

    @Test
    @Timeout(30)
    void theHandlerRunsWithItsTakeContextBound() throws Exception {
        AtomicInteger checked = new AtomicInteger();
        binder.bindTakes("ctx", List.of(TypedTake.of("check", Hello.class, Greeting.class, (hello, context) -> {
            assertThat(TakeContext.current()).contains(context);
            assertThat(context.spaceName()).isEqualTo("work");
            context.renew();
            checked.incrementAndGet();
            return new Greeting("checked " + hello.name());
        }).withSpace("work").withPollTimeout(Duration.ofMillis(100))));
        work.write(new Hello("Bo"), MINUTE);
        assertThat(await(() -> work.readAll(Template.of(Greeting.class), 10))).containsExactly(new Greeting("checked Bo"));
        assertThat(checked).hasValue(1);
    }

    @Test
    @Timeout(30)
    void anExceptionLetsTheLeaseLapseSoTheEntryIsTakenAgain() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        binder.bindTakes("flaky", List.of(TypedTake.of("greet", Hello.class, Greeting.class, (hello, context) -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("first attempt crashes");
            }
            return new Greeting("Hi " + hello.name());
        }).withSpace("work").withLease(Duration.ofSeconds(1)).withPollTimeout(Duration.ofMillis(100))));
        work.write(new Hello("Cy"), MINUTE);
        assertThat(await(() -> work.readAll(Template.of(Greeting.class), 10))).containsExactly(new Greeting("Hi Cy"));
        assertThat(attempts).hasValue(2);
    }

    @Test
    @Timeout(30)
    void aNullResultCompletesTheTakeWithNothingWritten() throws Exception {
        AtomicInteger seen = new AtomicInteger();
        binder.bindTakes("sink", List.of(TypedTake.of("drop", Hello.class, Greeting.class, (hello, context) -> {
            seen.incrementAndGet();
            return null;
        }).withSpace("work").withPollTimeout(Duration.ofMillis(100))));
        work.write(new Hello("Di"), MINUTE);
        await(() -> seen.get() == 1 ? List.of(1) : List.of());
        assertThat(await(() -> work.readAll(Template.of(Hello.class), 10).isEmpty() ? List.of(1) : List.of())).isNotEmpty();
        assertThat(work.readAll(Template.of(Greeting.class), 10)).isEmpty();
    }

    @Test
    @Timeout(30)
    void aTaggedResultIsWrittenWithItsTags() throws Exception {
        binder.bindTakes("tagger", List.of(TypedTake.of("greet", Hello.class, Tagged.class, (hello, context) ->
                Tagged.of(new Greeting("Hi " + hello.name()), Map.of("aspace.reply",
                        context.taken().tags().getOrDefault("aspace.reply", "none"))))
                .withSpace("work").withPollTimeout(Duration.ofMillis(100))));
        work.write(new Hello("Ed"), MINUTE, Map.of("aspace.reply", "r-1"));
        List<Space.Entry<Greeting>> results = await(() -> work.readAllEntries(Template.of(Greeting.class), 10));
        assertThat(results).singleElement().satisfies(e -> assertThat(e.tags()).containsEntry("aspace.reply", "r-1"));
    }

    @Test
    @Timeout(30)
    void aFlowPlacesTypedTakesAsStagesInItsLaneWithItsRecordTags() throws Exception {
        // As FlowReconciler does: bind(bindable, name, overrides, tags), the lane arriving as the space override.
        AgentBinder.Bound bound = binder.bind(TypedTakes.of("greeter", greet().asFunction()), "greeter-stage",
                Map.of("space", "lane"), Map.of("flow", "welcome", "flowVersion", "3"));
        CardAction action = bound.card().actions().get(0);
        assertThat(action.kind()).isEqualTo(CardAction.TAKE);
        assertThat(action.space()).isEqualTo("lane");

        lane.write(new Hello("Flo"), MINUTE); // the previous stage's result: untagged
        List<Space.Entry<Greeting>> results = await(() -> lane.readAllEntries(Template.of(Greeting.class), 10));
        assertThat(results).singleElement().satisfies(e -> {
            assertThat(e.value()).isEqualTo(new Greeting("Hi Flo"));
            assertThat(e.tags()).containsEntry("flow", "welcome").containsEntry("flowVersion", "3");
        });
    }

    @Test
    void overridesNameOnlyAttributesATypedTakeHas() {
        assertThatThrownBy(() -> binder.bind(TypedTakes.of("greeter", greet()), "g", Map.of("where", "name=x"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("where");
        assertThatThrownBy(() -> binder.bind(TypedTakes.of("greeter", greet()), "g", Map.of("other.lease", "1m"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("other.lease");
        assertThatThrownBy(() -> binder.bind(TypedTakes.of("greeter", greet()), "g", Map.of("lease", "soon"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("lease");
    }

    @Test
    void badNamesKindsAndDuplicateStagesAreRefused() {
        assertThatThrownBy(() -> TypedTake.of("a.b", Hello.class, Greeting.class, (h, c) -> null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("a.b");
        assertThatThrownBy(() -> new TypedTake("x", Hello.class, Greeting.class, "", "1m", "1s", 1, "", CardAction.LOCAL,
                false, List.of(), List.of(), "", (e, c) -> null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TypedTake("x", Hello.class, Greeting.class, "", "1m", "1s", 1, "", CardAction.TAKE,
                true, List.of(), List.of(), "", (e, c) -> null)).isInstanceOf(IllegalArgumentException.class);
        TypedTake second = TypedTake.of("again", Hello.class, Greeting.class, (h, c) -> null).withSpace("work");
        assertThatThrownBy(() -> binder.bindTakes("dup", List.of(greet(), second)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("two unscoped takes");
        // Scoped, the same two share the type and the space.
        binder.bindTakes("shared", List.of(greet().asFunction(), second.asFunction())).close();
    }

    @Test
    void oneNameIsBoundOncePerPeer() {
        binder.bindTakes("once", List.of(greet()));
        assertThatThrownBy(() -> binder.bindTakes("once", List.of(greet().asFunction())))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("once");
    }

    private static <T> List<T> await(Supplier<List<T>> read) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        List<T> seen = read.get();
        while (seen.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(25);
            seen = read.get();
        }
        return seen;
    }
}

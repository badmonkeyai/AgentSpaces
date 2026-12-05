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

import ai.badmonkey.agentspaces.api.ad.AgentCard;
import ai.badmonkey.agentspaces.api.ad.CardAction;
import ai.badmonkey.agentspaces.api.security.BearerAuthenticator;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Typed A2A tasks for card actions through the gateway (srad/agentspaces-springai-agent.md §3.10, SAA-A-01 to A-09):
 * a data part becomes the action's record in its space, addressed and tagged; a tagged result completes the task with
 * a data and a text part; a run protocol adds input-required, answers, failures and cancels; and a task is its
 * caller's alone.
 */
class A2aActionBindingTest {

    public record Disruption(String trip, String cause) {
    }

    public record Option(String trip, String carrier) {
    }

    public record Question(String text) {
    }

    public record Answer(String text) {
    }

    /** A run protocol scripted by the test. */
    static final class Scripted implements A2aRunProtocol {
        final Map<String, Outcome> outcomes = new ConcurrentHashMap<>();
        final Map<String, String> answers = new ConcurrentHashMap<>();
        final Set<String> cancels = ConcurrentHashMap.newKeySet();

        @Override
        public Optional<Outcome> outcome(Space space, String taskId) {
            return Optional.ofNullable(outcomes.get(taskId));
        }

        @Override
        public void answer(Space space, String taskId, String valueJson, Map<String, String> tags) {
            answers.put(taskId, valueJson);
            outcomes.put(taskId, new Outcome("working", "", Map.of()));
        }

        @Override
        public boolean cancel(Space space, String taskId, String caller) {
            cancels.add(taskId);
            outcomes.put(taskId, new Outcome("canceled", "canceled by " + caller, Map.of()));
            return true;
        }
    }

    private final ObjectMapper json = new ObjectMapper();
    private final HttpClient http = HttpClient.newHttpClient();
    private final Scripted protocol = new Scripted();
    private LocalSpace space;
    private A2aGateway gateway;
    private int port;

    private static AgentCard card(String agent, CardAction action) {
        PeerId peer = PeerId.fromPublicKey(agent.getBytes(StandardCharsets.UTF_8));
        GroupId group = GroupId.fromFounding("fleet".getBytes(StandardCharsets.UTF_8));
        return new AgentCard("aspace://" + group.value() + "/agent/" + agent, peer, group,
                Instant.parse("2026-01-01T00:00:00Z"), Duration.ofMinutes(15), new AgentId(peer, agent),
                "Rebooks disrupted trips", List.of(), List.of(), List.of(), Map.of(), Map.of(), null, List.of(action));
    }

    @BeforeEach
    void setUp() throws Exception {
        PeerId peer = PeerId.fromPublicKey("gateway".getBytes(StandardCharsets.UTF_8));
        space = LocalSpace.builder("desk", new AgentId(peer, "gateway")).build();
        List<AgentCard> cards = List.of(
                card("rebooker", new CardAction("rebook", "Rebooks a trip", List.of(Disruption.class.getName()),
                        List.of(Option.class.getName()), "desk", CardAction.EMBABEL_ACTION)),
                card("helper", new CardAction("ask", "Answers a question", List.of(Question.class.getName()),
                        List.of(Answer.class.getName()), "desk", CardAction.TAKE)));
        gateway = new A2aGateway("fleet", "Acme", () -> cards)
                .actionBinding(new A2aActionBinding(() -> cards, name -> space, Lease.of(Duration.ofMinutes(5)),
                        getClass().getClassLoader(), InstantSource.system()).runProtocol(protocol))
                .bearer(token -> switch (token) {
                    case "ana" -> Optional.of(new BearerAuthenticator.Principal("ana", Set.of()));
                    case "bob" -> Optional.of(new BearerAuthenticator.Principal("bob", Set.of()));
                    default -> Optional.empty();
                });
        port = gateway.start(0);
    }

    @AfterEach
    void tearDown() {
        gateway.close();
        space.close();
    }

    private JsonNode rpc(String agent, String token, String method, String params) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/agents/" + agent))
                .header("A2A-Version", "1.0").header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"jsonrpc":"2.0","id":1,"method":"%s","params":%s}""".formatted(method, params)))
                .build();
        return json.readTree(http.send(request, HttpResponse.BodyHandlers.ofString()).body());
    }

    private static String message(String parts, String extra) {
        return """
                {"message":{"role":"ROLE_USER","messageId":"m-%s","parts":[%s]%s},
                "configuration":{"returnImmediately":true}}"""
                .formatted(java.util.UUID.randomUUID(), parts, extra);
    }

    private TakenEntry<Disruption> takeDisruption(String taskId) {
        return space.take(Template.of(Disruption.class).whereTag(A2aActionBinding.TASK_TAG, Matchers.eq(taskId)),
                Lease.of(Duration.ofMinutes(1)), Duration.ofSeconds(10)).orElseThrow();
    }

    @Test
    @Timeout(30)
    void aDataPartBecomesTheActionsRecordAndATaggedResultCompletesTheTask() throws Exception {
        JsonNode sent = rpc("rebooker", "ana", "SendMessage", message("""
                {"data":{"trip":"T1","cause":"storm"}}""", ",\"contextId\":\"trip-42\""));
        JsonNode task = sent.path("result").path("task");
        String taskId = task.path("id").asText();
        assertThat(task.path("contextId").asText()).isEqualTo("trip-42");
        assertThat(task.path("status").path("state").asText()).isEqualTo("TASK_STATE_SUBMITTED");

        Space.Entry<Disruption> entry = space.readAllEntries(Template.of(Disruption.class), 1).get(0);
        assertThat(entry.value()).isEqualTo(new Disruption("T1", "storm"));
        assertThat(entry.tags()).containsEntry("aspace.action", "rebooker.rebook")
                .containsEntry(A2aActionBinding.TASK_TAG, taskId)
                .containsEntry(A2aActionBinding.SESSION_TAG, "ana/trip-42")
                .containsEntry(A2aActionBinding.CALLER_TAG, "ana");

        TakenEntry<Disruption> taken = takeDisruption(taskId);
        assertThat(rpc("rebooker", "ana", "GetTask", "{\"id\":\"" + taskId + "\"}")
                .path("result").path("status").path("state").asText()).isEqualTo("TASK_STATE_WORKING");
        space.complete(taken, new Option("T1", "partner"), Lease.of(Duration.ofMinutes(5)),
                Map.of(A2aActionBinding.TASK_TAG, taskId));

        JsonNode done = rpc("rebooker", "ana", "GetTask", "{\"id\":\"" + taskId + "\"}").path("result");
        assertThat(done.path("status").path("state").asText()).isEqualTo("TASK_STATE_COMPLETED");
        JsonNode parts = done.path("artifacts").get(0).path("parts");
        assertThat(parts).hasSize(1);
        assertThat(parts.get(0).path("data").path("carrier").asText()).isEqualTo("partner");
        assertThat(parts.get(0).path("mediaType").asText()).isEqualTo("application/json");
    }

    @Test
    @Timeout(30)
    void anA2aZeroPointThreeClientSendsTheRecordAsADataPartAndGetsItsArtifact() throws Exception {
        HttpRequest send = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/agents/rebooker"))
                .header("Authorization", "Bearer ana")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"jsonrpc":"2.0","id":3,"method":"message/send","params":{"message":{"role":"user",
                        "kind":"message","messageId":"m03","parts":[{"kind":"data","data":{"trip":"T9","cause":"ash"}}]}}}"""))
                .build();
        JsonNode task = json.readTree(http.send(send, HttpResponse.BodyHandlers.ofString()).body()).path("result");
        String taskId = task.path("id").asText();
        assertThat(task.path("status").path("state").asText()).isEqualTo("submitted");
        space.complete(takeDisruption(taskId), new Option("T9", "rail"), Lease.of(Duration.ofMinutes(5)),
                Map.of(A2aActionBinding.TASK_TAG, taskId));

        HttpRequest get = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/agents/rebooker"))
                .header("Authorization", "Bearer ana")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"jsonrpc":"2.0","id":4,"method":"tasks/get","params":{"id":"%s"}}""".formatted(taskId)))
                .build();
        JsonNode done = json.readTree(http.send(get, HttpResponse.BodyHandlers.ofString()).body()).path("result");
        assertThat(done.path("status").path("state").asText()).isEqualTo("completed");
        JsonNode part = done.path("artifacts").get(0).path("parts").get(0);
        assertThat(part.path("kind").asText()).isEqualTo("data");
        assertThat(part.path("data").path("carrier").asText()).isEqualTo("rail");
    }

    @Test
    @Timeout(30)
    void aLoneTextPartFillsAOneStringRecordAndAnythingElseIsRefusedNamingTheRecord() throws Exception {
        JsonNode sent = rpc("helper", "ana", "SendMessage", message("{\"text\":\"what is a lease?\"}", ""));
        assertThat(space.readAllEntries(Template.of(Question.class), 1).get(0).value())
                .isEqualTo(new Question("what is a lease?"));
        assertThat(sent.path("result").path("task").path("id").asText()).isNotBlank();

        JsonNode refused = rpc("rebooker", "ana", "SendMessage", message("{\"data\":{\"airline\":42}}", ""));
        assertThat(refused.path("error").path("code").asInt()).isEqualTo(-32602);
        assertThat(refused.path("error").path("message").asText()).contains(Disruption.class.getName());
        JsonNode text = rpc("rebooker", "ana", "SendMessage", message("{\"text\":\"rebook me\"}", ""));
        assertThat(text.path("error").path("message").asText()).contains("data part");
    }

    @Test
    @Timeout(30)
    void aRunThatWaitsForItsCallerIsInputRequiredAndOnlyThatCallerMayAnswerOrSeeIt() throws Exception {
        String taskId = rpc("rebooker", "ana", "SendMessage", message("""
                {"data":{"trip":"T2","cause":"strike"}}""", "")).path("result").path("task").path("id").asText();
        takeDisruption(taskId);
        protocol.outcomes.put(taskId, new A2aRunProtocol.Outcome("input-required", "Which carrier for T2?",
                Map.of("agentspaces.answerType", Option.class.getName())));

        JsonNode waiting = rpc("rebooker", "ana", "GetTask", "{\"id\":\"" + taskId + "\"}").path("result");
        assertThat(waiting.path("status").path("state").asText()).isEqualTo("TASK_STATE_INPUT_REQUIRED");
        JsonNode question = waiting.path("status").path("message").path("parts").get(0);
        assertThat(question.path("text").asText()).isEqualTo("Which carrier for T2?");
        assertThat(question.path("metadata").path("agentspaces.answerType").asText()).isEqualTo(Option.class.getName());

        // Another caller: the task does not exist for them.
        assertThat(rpc("rebooker", "bob", "GetTask", "{\"id\":\"" + taskId + "\"}").path("error").path("code")
                .asInt()).isEqualTo(-32001);
        assertThat(rpc("rebooker", "bob", "SendMessage", message("{\"data\":{\"trip\":\"T2\",\"carrier\":\"x\"}}",
                ",\"taskId\":\"" + taskId + "\"")).path("error").path("code").asInt()).isEqualTo(-32001);
        assertThat(protocol.answers).isEmpty();

        JsonNode answered = rpc("rebooker", "ana", "SendMessage", message("""
                {"data":{"trip":"T2","carrier":"partner"}}""", ",\"taskId\":\"" + taskId + "\""));
        assertThat(answered.path("result").path("task").path("status").path("state").asText())
                .isEqualTo("TASK_STATE_WORKING");
        assertThat(protocol.answers.get(taskId)).isEqualTo("{\"trip\":\"T2\",\"carrier\":\"partner\"}");

        // A follow-up on a task that does not wait is refused.
        assertThat(rpc("rebooker", "ana", "SendMessage", message("{\"text\":\"again\"}",
                ",\"taskId\":\"" + taskId + "\"")).path("error").path("message").asText()).contains("not waiting");
    }

    @Test
    @Timeout(30)
    void cancelTakesBackAnUnclaimedEntryAndAsksTheRuntimeToCancelAClaimedRun() throws Exception {
        String unclaimed = rpc("rebooker", "ana", "SendMessage", message("""
                {"data":{"trip":"T3","cause":"fog"}}""", "")).path("result").path("task").path("id").asText();
        JsonNode canceled = rpc("rebooker", "ana", "CancelTask", "{\"id\":\"" + unclaimed + "\"}").path("result");
        assertThat(canceled.path("status").path("state").asText()).isEqualTo("TASK_STATE_CANCELED");
        assertThat(space.readAllEntries(Template.of(Disruption.class), 10)).isEmpty();
        assertThat(protocol.cancels).isEmpty();

        String claimed = rpc("rebooker", "ana", "SendMessage", message("""
                {"data":{"trip":"T4","cause":"fog"}}""", "")).path("result").path("task").path("id").asText();
        takeDisruption(claimed);
        assertThat(rpc("rebooker", "bob", "CancelTask", "{\"id\":\"" + claimed + "\"}").path("error").path("code")
                .asInt()).isEqualTo(-32001);
        JsonNode runCanceled = rpc("rebooker", "ana", "CancelTask", "{\"id\":\"" + claimed + "\"}").path("result");
        assertThat(protocol.cancels).containsExactly(claimed);
        assertThat(runCanceled.path("status").path("state").asText()).isEqualTo("TASK_STATE_CANCELED");
    }
}

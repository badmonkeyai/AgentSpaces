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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The connector SPI (ENTERPRISE §6): one implementation per source system.
 * A provider does two things, and the SDK does everything else: enumerate the
 * assets this connector holds as {@link AssetCard}s (spec §6.1a), and answer
 * one query against one asset. The {@link ConnectorRuntime} publishes the
 * cards under leases, serves the {@code aspace:cap/data-query} protocol
 * through the space, and keeps the connector honest about freshness, so a
 * provider implementation is typically a thin adapter over a driver the
 * source system already ships.
 *
 * <p>Providers hold the source credentials; agents never see them (the
 * license-consolidation posture from ENTERPRISE §5).
 */
public interface AssetProvider {

    /**
     * Describes the assets this connector currently holds.
     *
     * @param group  the group the cards are scoped to
     * @param issuer the connector's peer id
     * @param now    the issue instant for the cards
     * @return one card per asset
     */
    List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now);

    /**
     * Answers one query.
     *
     * @param asset      the asset name from the card
     * @param parameters the query parameters; shapes are asset-specific and
     *                   declared on the card
     * @return the result, with rows on success or an error message
     */
    QueryResult query(String asset, Map<String, String> parameters);

    /**
     * Answers one query with typed items (SPEC §6.1a), for an asker whose
     * {@code DataQuery} names {@code items} in {@code accepts}. The {@link ConnectorRuntime} calls it
     * only for such an asker, and writes text rows from {@link #query} for every other. A provider
     * that answers typed returns the schema its items follow, the items, and the page; the default
     * returns {@code null}, and the runtime then answers with today's text rows from {@link #query}.
     * A provider that answers typed lists {@code items} in its cards' {@code results} access key
     * ({@link DataQueryEntries#RESULTS}), so askers know to ask for them.
     *
     * @param asset      the asset name from the card
     * @param parameters the query parameters, under the card's declared parameter convention
     * @return the typed answer, or {@code null} to answer with text rows
     */
    default ItemsResult queryItems(String asset, Map<String, String> parameters) {
        return null;
    }

    /**
     * Answers one typed query in the schema the asker named (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L4): {@code accepts}
     * named {@code schema:<iri>@<version>}, one of the schemas the asset's data card lists in {@code conformsTo}. The
     * {@link ConnectorRuntime} calls this form when the asker named a schema, and {@link #queryItems(String, Map)} when it
     * named none, which a provider answers in the first schema of its {@code conformsTo}.
     *
     * <p>A provider that answers in several schemas overrides this. The default suits a provider of one schema: it
     * answers as {@link #queryItems(String, Map)} does when that answer is in the named schema (by IRI and version), and
     * refuses with {@code unknown-schema} otherwise, also when the provider answers no typed items.
     *
     * @param asset      the asset name from the card
     * @param parameters the query parameters
     * @param schema     the schema the asker named, with no digest
     * @return the typed answer, or a refusal with {@link DataQueryEntries#UNKNOWN_SCHEMA}; never {@code null}
     */
    default ItemsResult queryItems(String asset, Map<String, String> parameters, DataQueryEntries.SchemaRef schema) {
        java.util.Objects.requireNonNull(schema, "schema");
        ItemsResult typed = queryItems(asset, parameters);
        if (typed != null && typed.schema().iri().equals(schema.iri()) && typed.schema().version().equals(schema.version())) {
            return typed;
        }
        return ItemsResult.failed(schema, DataQueryEntries.UNKNOWN_SCHEMA, "the asset " + asset + " answers in "
                + (typed == null ? "text rows only" : typed.schema().iri() + "@" + typed.schema().version())
                + ", not in " + schema.iri() + "@" + schema.version());
    }

    /**
     * Runs one operation the asset's card allowlists in {@code invoke-ops}
     * (srad/agentspaces-js.md JS-C-03, appendix F). The {@link ConnectorRuntime}
     * refuses an operation the card does not list before this is called, and
     * passes the invocation's id so the target can deduplicate a retry
     * (JS-C-04). The default refuses every operation: a provider that exposes
     * none needs no override.
     *
     * @param asset        the asset name from the card
     * @param operation    the operation, one of the card's {@code invoke-ops}
     * @param params       the operation's parameters, by declared name
     * @param invocationId the invocation's id, constant across retries
     * @return the result, or an error naming the rule that refused it
     */
    default InvokeResult invoke(String asset, String operation, Map<String, String> params,
                                String invocationId) {
        return InvokeResult.failed("unknown-operation", "provider",
                "the provider of '" + asset + "' exposes no operations");
    }

    /**
     * {@link #invoke(String, String, Map, String)} with the requesting peer, for a provider that
     * must judge the requester itself, such as one that fetches an artifact the requester names
     * and must check the requester may fetch it. The {@link ConnectorRuntime} calls this form; the
     * default ignores the requester.
     *
     * @param asset        the asset name from the card
     * @param operation    the operation, one of the card's {@code invoke-ops}
     * @param params       the operation's parameters, by declared name
     * @param invocationId the invocation's id, constant across retries
     * @param requester    the peer that signed the invocation, or {@code null} when unknown
     * @return the result, or an error naming the rule that refused it
     */
    default InvokeResult invoke(String asset, String operation, Map<String, String> params,
                                String invocationId, ai.badmonkey.agentspaces.common.id.PeerId requester) {
        return invoke(asset, operation, params, invocationId);
    }

    /**
     * {@link #invoke(String, String, Map, String, ai.badmonkey.agentspaces.common.id.PeerId)} with the agent
     * that signed the invocation and the key it signed with, for a provider that judges the requester itself
     * per agent, as the runtime's {@link ai.badmonkey.agentspaces.api.spi.Authorizer#permits(
     * ai.badmonkey.agentspaces.common.id.AgentId, byte[], ai.badmonkey.agentspaces.api.spi.Authorizer.Operation,
     * String)} does: two agents of one peer may hold different privileges. The {@link ConnectorRuntime} calls
     * this form; the default ignores the agent and its key. A provider that wraps another passes them on.
     *
     * @param signer       the agent whose record the space verified, or {@code null} when unknown
     * @param attestingKey the agent's own public key when the record was agent-attested, {@code null}
     *                     when its peer asserted it
     */
    default InvokeResult invoke(String asset, String operation, Map<String, String> params,
                                String invocationId, ai.badmonkey.agentspaces.common.id.PeerId requester,
                                ai.badmonkey.agentspaces.common.id.AgentId signer, byte[] attestingKey) {
        return invoke(asset, operation, params, invocationId, requester);
    }

    /**
     * One operation's answer.
     *
     * @param ok     whether the operation ran and succeeded
     * @param result the operation's result on success; {@code rule} and
     *               {@code detail} on an error
     * @param error  the appendix F error code when {@code ok} is false
     *               ({@code unknown-operation}, {@code bad-params},
     *               {@code refused-scope}, {@code target-error},
     *               {@code timeout}); {@code null} on success
     */
    record InvokeResult(boolean ok, Map<String, String> result, String error,
                        DataQueryEntries.SchemaRef schema, DataQueryEntries.Item item) {

        public InvokeResult {
            result = Map.copyOf(java.util.Objects.requireNonNull(result, "result"));
        }

        /** A result with no written item, the form before typed results. */
        public InvokeResult(boolean ok, Map<String, String> result, String error) {
            this(ok, result, error, null, null);
        }

        /** Returns a successful result. */
        public static InvokeResult of(Map<String, String> result) {
            return new InvokeResult(true, result, null);
        }

        /**
         * Returns a successful result carrying the record as written (SPEC §6.1a),
         * such as a create or an update with its new revision.
         */
        public static InvokeResult written(Map<String, String> result, DataQueryEntries.SchemaRef schema,
                                           DataQueryEntries.Item item) {
            return new InvokeResult(true, result, null, schema, item);
        }

        /** Returns a failed result naming the rule that refused the operation. */
        public static InvokeResult failed(String error, String rule, String detail) {
            return new InvokeResult(false, Map.of("rule", rule, "detail", detail), error);
        }
    }

    /**
     * One typed query's answer (SPEC §6.1a).
     *
     * @param schema    the schema the items follow (a schema card its data card names)
     * @param items     the items
     * @param page      the keyset paging, or {@code null} when the provider pages nothing
     * @param asOf      the source time the answer reflects, or {@code null} when unknown
     * @param error     an error message when the query could not be answered, else {@code null}
     * @param errorCode the error's code ({@code unknown-parameter}, {@code invalid-filter},
     *                  {@code invalid}, {@code too-large}, {@code unknown-schema}, ...), empty when none
     */
    record ItemsResult(DataQueryEntries.SchemaRef schema, List<DataQueryEntries.Item> items,
                       DataQueryEntries.Page page, Instant asOf, String error, String errorCode) {

        public ItemsResult {
            java.util.Objects.requireNonNull(schema, "schema");
            items = items == null ? List.of() : List.copyOf(items);
            errorCode = errorCode == null ? "" : errorCode;
        }

        /** Returns a successful answer. */
        public static ItemsResult of(DataQueryEntries.SchemaRef schema, List<DataQueryEntries.Item> items,
                                     DataQueryEntries.Page page, Instant asOf) {
            return new ItemsResult(schema, items, page, asOf, null, "");
        }

        /** Returns a failed answer with its code. */
        public static ItemsResult failed(DataQueryEntries.SchemaRef schema, String errorCode, String error) {
            return new ItemsResult(schema, List.of(), null, null, error, errorCode);
        }

        /** The items as text rows, for a provider whose {@link AssetProvider#query} answers from the same read. */
        public QueryResult toRows() {
            return error != null ? QueryResult.failed(error)
                    : QueryResult.of(items.stream().filter(item -> !item.deleted()).map(DataQueryEntries.Item::row).toList());
        }
    }

    /**
     * One query's answer.
     *
     * @param rows  the result rows; column name to value
     * @param error an error message, when the query could not be answered
     */
    record QueryResult(List<Map<String, String>> rows, String error) {

        /** Returns a successful result. */
        public static QueryResult of(List<Map<String, String>> rows) {
            return new QueryResult(rows, null);
        }

        /** Returns a failed result. */
        public static QueryResult failed(String error) {
            return new QueryResult(List.of(), error);
        }
    }
}

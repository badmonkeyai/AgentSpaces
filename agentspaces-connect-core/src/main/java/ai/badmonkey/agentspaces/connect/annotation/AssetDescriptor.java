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
package ai.badmonkey.agentspaces.connect.annotation;

import ai.badmonkey.agentspaces.common.id.PeerId;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * An asset known only at run time, returned by an {@link Assets} method (srad/connector-binder.md §3.1): its card's
 * fields, its parameters, and the handlers that answer its query and its operations. An in-process value, never sent.
 * The binder checks a request against it before a handler runs, as it checks a {@link AssetQuery} method's.
 */
public final class AssetDescriptor {

    /** Answers the asset's query with the checked parameters (declared names, {@code limit} removed) and the capped limit. */
    @FunctionalInterface
    public interface QueryHandler {
        /**
         * @return the rows, as an {@link AssetQuery} method returns them
         */
        Object query(Map<String, String> parameters, int limit) throws Exception;
    }

    /** Runs one operation with its checked parameters. */
    @FunctionalInterface
    public interface OperationHandler {
        /**
         * @return the result, as an {@link AssetOperation} method returns it
         */
        Object invoke(Map<String, String> parameters, String invocationId, PeerId requester) throws Exception;
    }

    /** One operation of the asset. */
    public record Operation(String name, String description, List<String> parameters, Set<String> required,
                            String effects, String hitl, OperationHandler handler) {
        public Operation {
            Objects.requireNonNull(name, "name");
            description = description == null ? "" : description;
            parameters = List.copyOf(parameters);
            required = Set.copyOf(required);
            effects = effects == null ? "" : effects;
            hitl = hitl == null ? "" : hitl;
            Objects.requireNonNull(handler, "handler");
        }
    }

    private final String name;
    private final String description;
    private final String uri;
    private final String shape;
    private final Duration freshness;
    private final Duration ttl;
    private final Map<String, String> cost;
    private final List<String> parameters;
    private final Set<String> required;
    private final boolean open;
    private final int maxRows;
    private final QueryHandler query;
    private final List<Operation> operations;
    private final Map<String, String> access;
    private final Set<String> omitted;

    private AssetDescriptor(Builder b) {
        this.name = b.name;
        this.description = b.description;
        this.uri = b.uri;
        this.shape = b.shape;
        this.freshness = b.freshness;
        this.ttl = b.ttl;
        this.cost = Map.copyOf(b.cost);
        this.parameters = List.copyOf(b.parameters);
        this.required = Set.copyOf(b.required);
        this.open = b.open;
        this.maxRows = b.maxRows;
        this.query = b.query;
        this.operations = List.copyOf(b.operations);
        this.access = Map.copyOf(b.access);
        this.omitted = Set.copyOf(b.omitted);
    }

    /** A descriptor of the asset {@code name}. */
    public static Builder named(String name) {
        return new Builder(name);
    }

    public String name() { return name; }
    public String description() { return description; }
    /** The card's URI, or empty for the binder's default. */
    public String uri() { return uri; }
    /** The card's shape, or empty for {@code query:<name>}. */
    public String shape() { return shape; }
    /** The freshness window, or null for the source's. */
    public Duration freshness() { return freshness; }
    /** The card's time to live, or null for the source's. */
    public Duration ttl() { return ttl; }
    /** Cost hints beside the source's name. */
    public Map<String, String> cost() { return cost; }
    public List<String> parameters() { return parameters; }
    public Set<String> required() { return required; }
    /** Whether any parameter is taken (a filter on any column); the card then lists none. */
    public boolean open() { return open; }
    public int maxRows() { return maxRows; }
    /** The query's handler, or null for an asset that only has operations. */
    public QueryHandler query() { return query; }
    public List<Operation> operations() { return operations; }
    /** Access keys set last, over the binder's. */
    public Map<String, String> access() { return access; }
    /** Access keys the binder would set that this card leaves out. */
    public Set<String> omitted() { return omitted; }

    /** Builds a descriptor. */
    public static final class Builder {
        private final String name;
        private String description = "";
        private String uri = "";
        private String shape = "";
        private Duration freshness;
        private Duration ttl;
        private final Map<String, String> cost = new LinkedHashMap<>();
        private final List<String> parameters = new ArrayList<>();
        private final Set<String> required = new LinkedHashSet<>();
        private boolean open;
        private int maxRows = 1000;
        private QueryHandler query;
        private final List<Operation> operations = new ArrayList<>();
        private final Map<String, String> access = new LinkedHashMap<>();
        private final Set<String> omitted = new LinkedHashSet<>();

        private Builder(String name) {
            this.name = Objects.requireNonNull(name, "name");
        }

        public Builder description(String description) { this.description = Objects.requireNonNull(description); return this; }
        public Builder uri(String uri) { this.uri = Objects.requireNonNull(uri); return this; }
        public Builder shape(String shape) { this.shape = Objects.requireNonNull(shape); return this; }
        public Builder freshness(Duration freshness) { this.freshness = freshness; return this; }
        public Builder ttl(Duration ttl) { this.ttl = ttl; return this; }
        public Builder cost(String key, String value) { this.cost.put(key, value); return this; }
        public Builder cost(Map<String, String> cost) { this.cost.putAll(cost); return this; }

        /** A parameter the request must carry. */
        public Builder parameter(String name) { parameters.add(name); required.add(name); return this; }

        /** A parameter the request may carry. */
        public Builder optionalParameter(String name) { parameters.add(name); return this; }

        /** Any parameter is taken; the handler judges it (a table's card: equality on any column). */
        public Builder anyParameter() { this.open = true; return this; }

        public Builder maxRows(int maxRows) { this.maxRows = maxRows; return this; }
        public Builder query(QueryHandler query) { this.query = query; return this; }
        public Builder operation(Operation operation) { this.operations.add(operation); return this; }
        public Builder access(String key, String value) { this.access.put(key, value); return this; }

        /** Leaves an access key the binder would set off the card (a card that has always been published without it). */
        public Builder omitAccess(String key) { this.omitted.add(key); return this; }

        public AssetDescriptor build() {
            if (maxRows < 1) {
                throw new IllegalArgumentException("asset " + name + ": maxRows must be at least 1");
            }
            if (query == null && operations.isEmpty()) {
                throw new IllegalArgumentException("asset " + name + " has neither a query nor an operation");
            }
            return new AssetDescriptor(this);
        }
    }
}

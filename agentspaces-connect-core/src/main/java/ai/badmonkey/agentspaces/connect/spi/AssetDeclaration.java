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
package ai.badmonkey.agentspaces.connect.spi;

import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * What a declared connector holds (srad/connector-binder.md §3.3), as an {@link AssetDeclarationReader} found it: the
 * source, its static queries and operations, and its dynamic-assets and change methods. The binder builds the provider
 * from this alone, so a framework that declares assets its own way supplies a reader and reuses the binder.
 *
 * @param source     the source
 * @param queries    one per static asset
 * @param operations the operations, each naming its asset
 * @param assets     the method returning the dynamic assets' descriptors, or null
 * @param changes    the method starting the change feed, or null
 */
public record AssetDeclaration(Source source, List<Query> queries, List<Operation> operations, Method assets, Method changes) {

    public AssetDeclaration {
        Objects.requireNonNull(source, "source");
        queries = List.copyOf(queries);
        operations = List.copyOf(operations);
    }

    /** The source's name, description, default freshness and card time to live. */
    public record Source(String name, String description, Duration freshness, Duration ttl) {
        public Source {
            Objects.requireNonNull(name, "name");
            description = description == null ? "" : description;
            Objects.requireNonNull(freshness, "freshness");
            Objects.requireNonNull(ttl, "ttl");
        }
    }

    /** What a method's argument receives. */
    public enum Kind {
        /** One named parameter, converted to the argument's type. */
        PARAM,
        /** Every parameter but {@code limit}, as a map of text. */
        PARAMS,
        /** The capped limit. */
        LIMIT,
        /** The operation's invocation id. */
        INVOCATION_ID,
        /** The operation's requesting peer. */
        REQUESTER
    }

    /**
     * One argument of a method.
     *
     * @param kind     what it receives
     * @param name     the parameter's name, for {@link Kind#PARAM}; empty otherwise
     * @param required whether the request must carry it, for {@link Kind#PARAM}
     * @param type     the argument's declared type
     */
    public record Parameter(Kind kind, String name, boolean required, Type type) {
        public Parameter {
            Objects.requireNonNull(kind, "kind");
            name = name == null ? "" : name;
            Objects.requireNonNull(type, "type");
        }
    }

    /**
     * A static asset and the method that answers it; empty strings and a null freshness take the binder's defaults.
     *
     * @param typed  whether it answers typed items (SPEC §6.1a); a named schema or a method returning an
     *               {@code ItemsResult} answers typed without it
     * @param schema the items' schema, {@code <iri>} or {@code <iri>@<version>}; empty for the card's URI
     * @param key    the field that keys each item; empty for {@code key}, else {@code id}, else the position
     */
    public record Query(Method method, String name, String description, String shape, String uri, Duration freshness,
                        int maxRows, List<Parameter> parameters, boolean typed, String schema, String key) {
        public Query {
            Objects.requireNonNull(method, "method");
            Objects.requireNonNull(name, "name");
            description = description == null ? "" : description;
            shape = shape == null ? "" : shape;
            uri = uri == null ? "" : uri;
            parameters = List.copyOf(parameters);
            schema = schema == null ? "" : schema.strip();
            key = key == null ? "" : key.strip();
        }

        /** A query that answers text rows only, the form before typed results. */
        public Query(Method method, String name, String description, String shape, String uri, Duration freshness,
                     int maxRows, List<Parameter> parameters) {
            this(method, name, description, shape, uri, freshness, maxRows, parameters, false, "", "");
        }
    }

    /** An operation on a named asset and the method that runs it. */
    public record Operation(Method method, String asset, String name, String description, String effects, String hitl,
                            List<Parameter> parameters) {
        public Operation {
            Objects.requireNonNull(method, "method");
            Objects.requireNonNull(asset, "asset");
            Objects.requireNonNull(name, "name");
            description = description == null ? "" : description;
            effects = effects == null ? "" : effects;
            hitl = hitl == null ? "" : hitl;
            parameters = List.copyOf(parameters);
        }
    }
}

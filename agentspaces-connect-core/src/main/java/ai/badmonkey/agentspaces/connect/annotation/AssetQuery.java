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

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * One asset, answered by this method: one AssetCard named {@link #name()}. The card's {@code parameters} are the
 * method's {@link Param} names and {@code limit}, {@code required} those that are required; a method with
 * {@link Params} takes any parameter, and its card lists none. The method returns the rows: a {@code QueryResult}, or a
 * list, stream, iterable or array of maps, records or beans, each value rendered as text; one map, record or bean is
 * one row. An {@link IllegalArgumentException} it throws refuses the query with its message.
 *
 * <p><b>Typed results</b> (SPEC §6.1a). A query that is {@link #typed()}, names a {@link #schema()}, or returns an
 * {@code AssetProvider.ItemsResult} also answers typed items to an asker that accepts them. Its card then lists
 * {@code results=items}, and {@code schema=<iri>@<version>} when the schema is known before a query runs. Each map,
 * record or bean becomes one item whose values keep their types under the value rules ({@code TypedValues}); an
 * {@code Item} the method returns is kept as is. The schema is derived from the element type the method declares
 * (a record's components, a bean's getters), unless the method returns an {@code ItemsResult}, which names its own.
 * Text askers get the same rows as before.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface AssetQuery {
    /** The asset's name, unique within the source: the card's name. */
    String name();

    /** What the asset holds, for people and models. */
    String description() default "";

    /** The card's shape; {@code query:<method>} when empty. */
    String shape() default "";

    /** The card's source URI; {@code <source>#<name>} when empty. */
    String uri() default "";

    /** The freshness window, an ISO-8601 duration; the source's when empty. */
    String freshness() default "";

    /** The most rows one query returns: a larger {@code limit} is capped to it, as the JDBC connector caps. */
    int maxRows() default 1000;

    /**
     * Whether the asset answers typed items to an asker that accepts them (SPEC §6.1a). A query that names a
     * {@link #schema()} or returns an {@code ItemsResult} answers typed without it.
     */
    boolean typed() default false;

    /**
     * The schema of the items, as {@code <iri>} or {@code <iri>@<version>}; implies {@link #typed()}. The binder derives
     * the schema document from the element type under this IRI; the version is the one named here, or the first 12 hex
     * digits of the document's digest. Empty: the card's URI is the IRI.
     */
    String schema() default "";

    /**
     * The field whose value keys each item, as its identity. Empty: the field {@code key}, else {@code id}, else the
     * item's position in the answer.
     */
    String key() default "";
}

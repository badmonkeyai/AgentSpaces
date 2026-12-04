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
}

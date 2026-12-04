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
 * A connector declared by its methods (srad/connector-binder.md §3.1): the class whose {@link AssetQuery},
 * {@link AssetOperation}, {@link Assets} and {@link Changes} methods {@code ConnectorBinder.bind} turns into an
 * {@code AssetProvider}. Each query is one AssetCard; the cards carry the {@code access} keys a hand-written provider
 * sets, so nothing on the wire changes.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface AssetSource {
    /** The source's name: the connector's name, and every card's cost hint {@code source}. */
    String name();

    /** What the source is, for people and models. */
    String description() default "";

    /** The default freshness window of its assets, an ISO-8601 duration. */
    String freshness() default "PT5M";

    /** How long each card lives before it is published again, an ISO-8601 duration. */
    String ttl() default "PT15M";

    /** The group the starter serves it in when it binds sources ({@code agentspaces.connectors.bind}); the only group when empty. */
    String group() default "";
}

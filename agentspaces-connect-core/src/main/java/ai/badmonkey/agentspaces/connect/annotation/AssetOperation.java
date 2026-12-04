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
 * One operation on an asset: an entry of the asset's {@code invoke-ops}. {@link #effects()} and {@link #hitl()} become
 * the card's {@code effects.<op>} and {@code hitl.<op>}. The method returns an {@code InvokeResult}, or a map, record
 * or bean rendered as the result's text map, or nothing; an {@link IllegalArgumentException} it throws is a
 * {@code bad-params} refusal with its message.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface AssetOperation {
    /** The asset the operation belongs to: a {@link AssetQuery} of this source, or one its {@link Assets} method describes. */
    String asset();

    /** The operation's name, unique within the asset. */
    String name();

    /** What the operation does. */
    String description() default "";

    /** What it changes, the card's {@code effects.<op>} (for example {@code write}); none when empty. */
    String effects() default "";

    /** Who approves it first, the card's {@code hitl.<op>} (for example {@code #treasury}); nobody when empty. */
    String hitl() default "";
}

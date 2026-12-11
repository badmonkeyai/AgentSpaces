/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.badmonkey.agentspaces.api.warrants;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The four built-in roles of a warranted group (SPEC §7.5a). A group cannot redefine them: a role book that defines a
 * custom role under one of these names is invalid. Custom roles only add rights; nothing subtracts one.
 */
public enum Role {

    /** Every right in every space, every attested tag, every operation; signs books and grants of every role. */
    OFFICER("officer"),
    /** {@code member} rights; signs books without a sensitive permission and grants of every role but officer. */
    STEWARD("steward"),
    /** What each space's posture gives a member with no grant; every grantee holds it beside its roles. */
    MEMBER("member"),
    /** Reads {@code open} and {@code guarded} spaces and writes nothing that counts. */
    OBSERVER("observer");

    /** The longest custom role name. */
    public static final int MAX_NAME = 64;

    /** A custom role name: lower case letters, digits, {@code .}, {@code _} and {@code -}, starting with a letter. */
    private static final Pattern CUSTOM = Pattern.compile("[a-z][a-z0-9._-]{0,63}");

    /** The built-in names in declaration order. */
    public static final List<String> BUILT_IN = List.of("officer", "steward", "member", "observer");

    private final String wire;

    Role(String wire) {
        this.wire = wire;
    }

    /** The name a role book, a grant and the specification use. */
    public String wire() {
        return wire;
    }

    /**
     * The built-in role a name denotes.
     *
     * @param name a role name
     * @return the built-in role, or empty for a custom role name
     */
    public static Optional<Role> builtIn(String name) {
        Objects.requireNonNull(name, "name");
        for (Role role : values()) {
            if (role.wire.equals(name)) {
                return Optional.of(role);
            }
        }
        return Optional.empty();
    }

    /** Whether the name is one of the four built-in roles. */
    public static boolean isBuiltIn(String name) {
        return builtIn(name).isPresent();
    }

    /**
     * Whether a name has the form of a role name: a built-in name, or 1 to {@value #MAX_NAME} characters of lower case
     * letters, digits, {@code .}, {@code _} and {@code -} that start with a letter.
     */
    public static boolean validName(String name) {
        return name != null && CUSTOM.matcher(name).matches();
    }
}

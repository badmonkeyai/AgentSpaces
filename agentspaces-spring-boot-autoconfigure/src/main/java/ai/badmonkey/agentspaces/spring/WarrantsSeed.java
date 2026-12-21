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

package ai.badmonkey.agentspaces.spring;

import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.GroupId;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The founding book's roles and grants of a warranted group this peer founds, asked by the starter before it builds the
 * group's application spaces (srad/authorization.md §10.33 MF-5, option (b); task c2c9df40). A Java SPI of the starter,
 * with no wire change: declare it as a bean.
 *
 * <p>Without a seed the founder writes book v1 from its configuration alone (no roles) and builds the application
 * spaces while its node already listens, so a member's entry that arrives in that window is judged against a book with
 * no roles and refused until the application writes its own book. With a seed, book v1 already holds the seed's roles,
 * spaces and keys, and the seed's grants are written right after it, all before the first application space exists.
 *
 * <p>The starter asks only when this peer is the group's founder and its {@code warrants} space holds no book yet; a
 * group with no seed, or a seed that answers empty, is founded as before.
 */
public interface WarrantsSeed {

    /**
     * Whether this seed applies to a configured group.
     *
     * @param groupName the group's configured name
     * @return true for every group by default
     */
    default boolean appliesTo(String groupName) {
        return true;
    }

    /**
     * The founding book's content and grants for a group this peer founds.
     *
     * @param groupName the group's configured name
     * @param group     the group's id
     * @return the founding, or empty to found the group from the configuration alone
     */
    Optional<Founding> founding(String groupName, GroupId group);

    /**
     * What a seed adds to the founding book, and the grants written right after it.
     *
     * @param defaultPosture the book's default posture, or null for the configured one
     * @param roles          custom roles, by name
     * @param spaces         space rules, by space name; these win over a configured space's posture
     * @param delegationKeys delegation signer keys (D25) beside the configured ones, as lower-case hex
     * @param grants         the grants the founder signs right after the book
     */
    record Founding(String defaultPosture, Map<String, RoleBook.CustomRole> roles, Map<String, RoleBook.SpaceRule> spaces,
                    List<String> delegationKeys, List<Grant> grants) {

        public Founding {
            roles = roles == null ? Map.of() : Map.copyOf(roles);
            spaces = spaces == null ? Map.of() : Map.copyOf(spaces);
            delegationKeys = delegationKeys == null ? List.of() : List.copyOf(delegationKeys);
            grants = grants == null ? List.of() : List.copyOf(grants);
        }

        /** A founding of roles and grants alone, keeping the configured posture, spaces and keys. */
        public static Founding of(Map<String, RoleBook.CustomRole> roles, List<Grant> grants) {
            return new Founding(null, roles, null, null, grants);
        }
    }

    /**
     * One grant a seed asks the founder to sign.
     *
     * @param subject  {@code peer:}, {@code agent:}, {@code delegation:} or {@code person:}
     * @param roles    the roles, at least one
     * @param lifetime the grant's lifetime, at most {@link WarrantRules#MAX_GRANT_LIFETIME}; renewed daily by the founder
     */
    record Grant(String subject, List<String> roles, Duration lifetime) {

        public Grant {
            Objects.requireNonNull(subject, "subject");
            if (!WarrantRules.isSubject(subject)) {
                throw new IllegalArgumentException("a seed grant names a subject: " + subject);
            }
            roles = List.copyOf(Objects.requireNonNull(roles, "roles"));
            if (roles.isEmpty()) {
                throw new IllegalArgumentException("a seed grant names at least one role: " + subject);
            }
            lifetime = lifetime == null ? WarrantRules.DEFAULT_GRANT_LIFETIME : lifetime;
            if (lifetime.isNegative() || lifetime.isZero() || lifetime.compareTo(WarrantRules.MAX_GRANT_LIFETIME) > 0) {
                throw new IllegalArgumentException("a seed grant lives more than 0 and at most "
                        + WarrantRules.MAX_GRANT_LIFETIME.toDays() + " days: " + lifetime);
            }
        }
    }
}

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

package ai.badmonkey.agentspaces.peering.warrants;

import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.GroupId;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Where a peer finds its own role grants before it joins a warranted group (srad/authorization.md §3.7 step 1,
 * AZ-J-02): the grants it carries in its self-advertisement under {@value WarrantRules#ROLES_HINT}, so every member
 * judges its first write correctly. Sources are collected like {@code BeaconLocator}s; the grants of every source that
 * applies to a group are joined, the newest four kept.
 *
 * <p>Shipped here: {@link #none()}, {@link #of(List)} and {@link #configured(String)} (the hint text, a {@code file:}
 * path or an {@code env:} variable). The invite-key source (AZ-J-11) belongs to the social bootstrap module.
 */
@FunctionalInterface
public interface GrantSource {

    /**
     * This peer's grants for a group, before it joins. Grants for another group are ignored by the caller.
     *
     * @param group the group being joined
     * @return the grants, possibly empty
     */
    List<RoleGrant> grants(GroupId group);

    /**
     * Whether the source applies to a configured group, by its name.
     *
     * @param groupName the configured name
     * @return whether to ask it; true by default
     */
    default boolean appliesTo(String groupName) {
        return true;
    }

    /** A source with no grants: the peer joins as {@code member}. */
    static GrantSource none() {
        return group -> List.of();
    }

    /**
     * A source holding grants already in hand.
     *
     * @param grants the grants
     * @return the source
     */
    static GrantSource of(List<RoleGrant> grants) {
        List<RoleGrant> held = List.copyOf(Objects.requireNonNull(grants, "grants"));
        return group -> held.stream().filter(g -> g.group().equals(group)).toList();
    }

    /**
     * The configured source (the starter's {@code agentspaces.groups[].authz.grant}): the value is the hint text
     * itself (base64url canonical CBOR of the grants, as {@link WarrantRules#hint} writes it), {@code file:<path>} for
     * a file holding that text (re-read on each ask, so a launcher can render it), or {@code env:<NAME>} for an
     * environment variable holding it. A blank value is no grant.
     *
     * @param value the configured value
     * @return the source
     * @throws IllegalArgumentException when the value is set but holds no valid hint
     */
    static GrantSource configured(String value) {
        return configured(value, System::getenv);
    }

    /**
     * {@link #configured(String)} with the environment given.
     *
     * @param value the configured value
     * @param env   reads an environment variable, or answers null
     * @return the source
     */
    static GrantSource configured(String value, Function<String, String> env) {
        Objects.requireNonNull(env, "env");
        String trimmed = value == null ? "" : value.trim();
        if (trimmed.isEmpty()) {
            return none();
        }
        if (!trimmed.startsWith("file:") && !trimmed.startsWith("env:")) {
            List<RoleGrant> parsed = parse(trimmed, "agentspaces.groups[].authz.grant");
            return group -> parsed.stream().filter(g -> g.group().equals(group)).toList();
        }
        return group -> {
            String text;
            String where;
            if (trimmed.startsWith("file:")) {
                Path path = Path.of(trimmed.substring("file:".length()));
                where = trimmed;
                if (!Files.exists(path)) {
                    return List.of(); // not rendered yet: the peer joins as member and republishes when it appears
                }
                try {
                    text = Files.readString(path, StandardCharsets.UTF_8).trim();
                } catch (IOException e) {
                    throw new UncheckedIOException("cannot read the role grant file " + path, e);
                }
            } else {
                String name = trimmed.substring("env:".length());
                where = "the environment variable " + name;
                text = env.apply(name);
                text = text == null ? "" : text.trim();
            }
            if (text.isEmpty()) {
                return List.of();
            }
            return parse(text, where).stream().filter(g -> g.group().equals(group)).toList();
        };
    }

    /**
     * Reads a roles hint text strictly, keeping the grants that verify.
     *
     * @param text  the hint text
     * @param where where it came from, for the error
     * @return the grants
     * @throws IllegalArgumentException when the text is no valid hint or a grant does not verify
     */
    static List<RoleGrant> parse(String text, String where) {
        List<RoleGrant> grants;
        try {
            grants = WarrantRules.readHint(text);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(where + " is not a roles hint (base64url canonical CBOR of 1 to "
                    + WarrantRules.MAX_HINT_GRANTS + " signed role grants): " + e.getMessage(), e);
        }
        List<RoleGrant> out = new ArrayList<>();
        for (RoleGrant grant : grants) {
            if (!grant.verifies()) {
                throw new IllegalArgumentException(where + " holds a role grant whose signature does not verify: " + grant);
            }
            out.add(grant);
        }
        return List.copyOf(out);
    }
}

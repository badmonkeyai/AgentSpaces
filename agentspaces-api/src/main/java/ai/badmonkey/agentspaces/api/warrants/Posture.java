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

import java.util.Objects;

/**
 * What a member with no grant may do in a space of a warranted group (SPEC §7.5a). A legacy group treats every space
 * as {@link #OPEN}; a space of a warranted group with no posture of its own takes the role book's default, which is
 * {@link #GUARDED} when the book names none.
 *
 * <p>In every posture three things need an explicit permission: writing a reserved warrants kind, setting an attested
 * tag, and taking another's entry outside {@code open}.
 */
public enum Posture {

    /** Read; write own; take any. The legacy behaviour. */
    OPEN("open"),
    /** Read; write own; take own. The default of a warranted group. */
    GUARDED("guarded"),
    /** Nothing: a holder does not serve the space to the member. */
    CLOSED("closed");

    private final String wire;

    Posture(String wire) {
        this.wire = wire;
    }

    /** The name a role book carries. */
    public String wire() {
        return wire;
    }

    /**
     * The posture a name denotes.
     *
     * @param name {@code open}, {@code guarded} or {@code closed}
     * @return the posture
     * @throws IllegalArgumentException for any other name
     */
    public static Posture parse(String name) {
        Objects.requireNonNull(name, "posture");
        for (Posture posture : values()) {
            if (posture.wire.equals(name)) {
                return posture;
            }
        }
        throw new IllegalArgumentException("a posture is open, guarded or closed: " + name);
    }

    /**
     * Whether a member with no grant may act in a space of this posture, by the table of SPEC §7.5a. Attested tags and
     * reserved kinds are judged apart and always need a permission.
     *
     * @param verb  {@link Permission#READ}, {@link Permission#WRITE} or {@link Permission#TAKE}
     * @param whose {@link Permission#OWN} or {@link Permission#ANY}: whose entry the act touches
     * @return whether the posture allows it
     */
    public boolean memberMay(String verb, String whose) {
        Objects.requireNonNull(verb, "verb");
        Objects.requireNonNull(whose, "whose");
        if (this == CLOSED) {
            return false;
        }
        return switch (verb) {
            case Permission.READ -> true;
            case Permission.WRITE -> Permission.OWN.equals(whose);
            case Permission.TAKE -> this == OPEN || Permission.OWN.equals(whose);
            default -> false;
        };
    }
}

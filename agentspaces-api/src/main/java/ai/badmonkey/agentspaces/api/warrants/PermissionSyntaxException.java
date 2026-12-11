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

/**
 * A permission text the grammar of SPEC §7.5a refuses, with the position of the first token it could not take and
 * what it expected there.
 */
public final class PermissionSyntaxException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final String text;
    private final int position;
    private final String expected;

    /**
     * @param text     the refused text
     * @param position the 0-based character offset of the first token the grammar could not take; the text's length
     *                 when it ended early
     * @param expected what the grammar expected there
     */
    public PermissionSyntaxException(String text, int position, String expected) {
        super("permission '" + text + "' at " + position + ": expected " + expected);
        this.text = text;
        this.position = position;
        this.expected = expected;
    }

    /** The refused text. */
    public String text() {
        return text;
    }

    /** The 0-based character offset of the first token the grammar could not take. */
    public int position() {
        return position;
    }

    /** What the grammar expected at {@link #position()}. */
    public String expected() {
        return expected;
    }
}

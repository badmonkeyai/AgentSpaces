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
package ai.badmonkey.agentspaces.a2a;

/**
 * A message a binding cannot take, answered as a JSON-RPC error (and the HTTP+JSON binding's equivalent).
 */
public class A2aRequestException extends RuntimeException {

    private final int code;
    private final String reason;

    /**
     * Creates the refusal.
     *
     * @param code    the JSON-RPC error code, such as -32602 (invalid params)
     * @param reason  the A2A 1.0 {@code ErrorInfo} reason, such as {@code INVALID_PARAMS}
     * @param message what the caller is told
     */
    public A2aRequestException(int code, String reason, String message) {
        super(message);
        this.code = code;
        this.reason = reason;
    }

    /** An invalid-params refusal. */
    public static A2aRequestException invalidParams(String message) {
        return new A2aRequestException(-32602, "INVALID_PARAMS", message);
    }

    /** The JSON-RPC error code. */
    public int code() {
        return code;
    }

    /** The A2A 1.0 error reason. */
    public String reason() {
        return reason;
    }
}

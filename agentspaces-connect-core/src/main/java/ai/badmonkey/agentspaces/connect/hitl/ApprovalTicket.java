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

package ai.badmonkey.agentspaces.connect.hitl;

import java.time.Instant;
import java.util.Objects;

/**
 * One use of a person's approval (srad/springai-callback-updates.md SCU-A-02, D4): the desk's issuer writes one beside
 * each approving decision it marks {@link Hitl#TICKET}, in the space it takes asks in, and whoever acts on the approval
 * takes it, by the desk's own writer ({@code Template.writtenBy}), before acting. A space's take is exclusive across the
 * fleet, so one approval runs one call or one entry however many replicas try.
 *
 * @param v            the record version, {@value #VERSION}
 * @param invocationId the ask the decision answers
 * @param argsHash     the hash the decision approved
 * @param validUntil   until when it may be used; null for the default validity after it was written
 */
public record ApprovalTicket(int v, String invocationId, String argsHash, Instant validUntil) {

    public static final int VERSION = 1;

    public ApprovalTicket {
        Objects.requireNonNull(invocationId, "invocationId");
        argsHash = argsHash == null ? "" : argsHash;
    }

    /** The ticket for an approving decision. */
    public static ApprovalTicket of(Hitl.Decision approving) {
        return new ApprovalTicket(VERSION, approving.invocationId(), approving.argsHash(), approving.validUntil());
    }
}

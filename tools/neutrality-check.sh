#!/usr/bin/env bash
# The neutrality guard of the platform-names review (ISSUE-AppCardOriginFormats §17 step 6): golden.json, the api,
# a2ui, and commerce pins, the specification, and the main sources of the core, agentspaces-a2ui, and
# agentspaces-commerce name no part of the platform that builds on AgentSpaces. The specification is public, so its
# documents (agentspaces-spec/*.md and agentspaces-spec/docs/**/*.md) also name no internal reference: no internal
# ticket name, no srad/ or reviews/ path, no internal plan or finding id, no SRAD or review-round label, and no process
# wording about the owner's rulings, decisions, or answers. It needs only a JDK, prints each platform name or internal
# reference as file:line:column, and exits 1 when it finds one.
# It also sweeps the public text for rule B (owner, 2026-12-22): every git-listed text file of the core and of the
# published repositories beside it (and agentspaces-spec's Markdown) cites no platform-only design document (the list
# tools/neutrality/platform-documents.txt) and names no platform.
# The core gate runs the same sweep as NeutralityGuardTest in agentspaces-api.
#
# Usage: agentspaces/tools/neutrality-check.sh   (from anywhere; it reads the core and the directories beside it)
set -euo pipefail
core="$(cd "$(dirname "$0")/.." && pwd)"
exec java "$core/agentspaces-api/src/test/java/ai/badmonkey/agentspaces/api/neutrality/NeutralityGuard.java" "$core"

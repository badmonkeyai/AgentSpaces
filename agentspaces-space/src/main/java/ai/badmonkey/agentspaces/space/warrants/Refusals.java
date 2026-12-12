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

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.common.id.AgentId;

import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The refusal counters and the refusal log of one warranted group (srad/authorization.md AZ-E-07, AZ-E-08), and the
 * officer counters (AZ-E-14). Every refusal is counted by space, verb and reason; each is logged with its explanation
 * at most once a minute per writer, space and reason, so an operator sees why a write did not count without a flood
 * of lines. Every write an officer makes is counted per officer with the time of the last.
 *
 * <p>Thread-safe; the counters are read by {@link #counts()} and {@link #officerWrites()}.
 */
public final class Refusals {

    private static final System.Logger LOG = System.getLogger(Refusals.class.getName());

    /** The least time between two log lines for one writer, space and reason (AZ-E-08). */
    public static final long LOG_INTERVAL_MILLIS = 60_000L;
    /** The most writer, space and reason keys the log remembers; past it the oldest are forgotten. */
    static final int MAX_LOG_KEYS = 4096;
    /**
     * The most refusal lines logged in one minute, whatever the keys (authorization audit 2026-12-10, AZ6-04): a member
     * that names a new agent on each write would otherwise make every refusal a fresh key and log each one. Past it the
     * lines are counted as suppressed, and the next minute's first line says how many were.
     */
    static final int MAX_LINES_PER_MINUTE = 600;
    /** The most characters of a writer's name, and of an explanation, a log line carries. */
    static final int MAX_WRITER_CHARS = 200;
    static final int MAX_EXPLAIN_CHARS = 1000;

    /** What an officer did: how many writes, and when the last was judged. */
    public record OfficerWrites(long count, long lastMillis) {
    }

    private final String group;
    private final Map<String, AtomicLong> counts = new ConcurrentHashMap<>();
    private final Map<String, Long> lastLogged = new ConcurrentHashMap<>();
    private final Map<String, OfficerWrites> officers = new ConcurrentHashMap<>();
    private final AtomicLong logged = new AtomicLong();
    private final AtomicLong suppressed = new AtomicLong();
    private long windowStart = Long.MIN_VALUE;
    private int windowLines;
    private long windowSuppressed;

    /**
     * Counters for one group.
     *
     * @param group the group's id, for the log lines
     */
    public Refusals(String group) {
        this.group = Objects.requireNonNull(group, "group");
    }

    /**
     * Counts one refusal and logs it unless the same writer, space and reason was logged within the last minute.
     *
     * @param writer    the refused agent
     * @param space     the space
     * @param verb      read, write, take or op
     * @param reason    the reason (no-grant, posture, kind, others, stamp, expired, late-book, standing, ...)
     * @param explain   the explanation the log line carries
     * @param nowMillis the space clock
     */
    public void refused(AgentId writer, String space, String verb, String reason, String explain, long nowMillis) {
        counts.computeIfAbsent(space + "|" + verb + "|" + reason, k -> new AtomicLong()).incrementAndGet();
        String key = (writer == null ? "?" : writer.encoded()) + "|" + space + "|" + reason;
        Long last = lastLogged.get(key);
        if (last != null && nowMillis - last < LOG_INTERVAL_MILLIS && nowMillis >= last) {
            suppressed.incrementAndGet();
            return;
        }
        if (lastLogged.size() >= MAX_LOG_KEYS && last == null) {
            lastLogged.clear(); // bounded: a hostile flood of writer names forgets the log memory, never the counts
        }
        lastLogged.put(key, nowMillis);
        long flooded;
        synchronized (this) {
            if (windowStart == Long.MIN_VALUE || nowMillis - windowStart >= LOG_INTERVAL_MILLIS || nowMillis < windowStart) {
                flooded = windowSuppressed;
                windowStart = nowMillis;
                windowLines = 0;
                windowSuppressed = 0;
            } else {
                flooded = 0;
            }
            if (windowLines >= MAX_LINES_PER_MINUTE) {
                windowSuppressed++;
                suppressed.incrementAndGet();
                return;
            }
            windowLines++;
        }
        logged.incrementAndGet();
        if (flooded > 0) {
            LOG.log(System.Logger.Level.WARNING, "warrants refusals of group " + group + ": " + flooded
                    + " more refusal lines were not logged in the last minute (more than " + MAX_LINES_PER_MINUTE
                    + " a minute); the counters hold every refusal");
        }
        LOG.log(System.Logger.Level.INFO, line(group, writer, space, verb, reason, explain));
    }

    /**
     * One refusal's log line. Every part that entry data can name (the writer's agent name, the space, the explanation,
     * which names the entry's kind) is made printable and bounded, so a hostile writer cannot forge log lines or grow
     * them (authorization audit 2026-12-10, AZ6-04).
     */
    static String line(String group, AgentId writer, String space, String verb, String reason, String explain) {
        return "warrants refused " + verb + " by " + (writer == null ? "an unknown writer"
                : printable(writer.encoded(), MAX_WRITER_CHARS)) + " on space '" + printable(space, MAX_WRITER_CHARS)
                + "' of group " + group + " (" + printable(reason, 64) + "): " + printable(explain, MAX_EXPLAIN_CHARS);
    }

    /** The text with every control character shown as {@code ?} and cut to the bound, marked with an ellipsis. */
    static String printable(String text, int max) {
        if (text == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(Math.min(text.length(), max + 1));
        for (int i = 0; i < text.length() && out.length() < max; i++) {
            char c = text.charAt(i);
            out.append(Character.isISOControl(c) || Character.getType(c) == Character.LINE_SEPARATOR
                    || Character.getType(c) == Character.PARAGRAPH_SEPARATOR ? '?' : c);
        }
        if (text.length() > max) {
            out.append('\u2026');
        }
        return out.toString();
    }

    /**
     * Counts one write an officer made (AZ-E-14).
     *
     * @param officer   the officer's subject
     * @param nowMillis the space clock
     */
    public void officerWrote(String officer, long nowMillis) {
        officers.merge(officer, new OfficerWrites(1, nowMillis),
                (a, b) -> new OfficerWrites(a.count() + 1, Math.max(a.lastMillis(), b.lastMillis())));
    }

    /** The refusal counts, keyed {@code space|verb|reason}, in key order. */
    public Map<String, Long> counts() {
        Map<String, Long> out = new TreeMap<>();
        counts.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }

    /** The count of one space, verb and reason. */
    public long count(String space, String verb, String reason) {
        AtomicLong n = counts.get(space + "|" + verb + "|" + reason);
        return n == null ? 0 : n.get();
    }

    /** Every refusal of one reason, over every space and verb. */
    public long countReason(String reason) {
        long total = 0;
        for (Map.Entry<String, AtomicLong> e : counts.entrySet()) {
            if (e.getKey().endsWith("|" + reason)) {
                total += e.getValue().get();
            }
        }
        return total;
    }

    /** Every refusal counted. */
    public long total() {
        return counts.values().stream().mapToLong(AtomicLong::get).sum();
    }

    /** The officer counters, keyed by officer subject. */
    public Map<String, OfficerWrites> officerWrites() {
        return new TreeMap<>(officers);
    }

    /** How many refusal lines were logged. */
    public long logged() {
        return logged.get();
    }

    /** How many refusals were counted but not logged, because the same key was logged within the minute. */
    public long suppressed() {
        return suppressed.get();
    }
}

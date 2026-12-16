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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.connect.SchemaRenderings.Keyword;
import ai.badmonkey.agentspaces.connect.SchemaRenderings.Symbol;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Canonical EDN (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L2, D24): the bytes a Malli schema card's digest is taken over.
 * Golden fixtures under {@code schema-forms/} pin the canonical bytes of a Malli schema and of a value that exercises every
 * rule; round trips show the canonical text is a fixed point; refusals show what EDN or the canonical form does not carry.
 */
class EdnTest {

    /** A fixture's bytes. The canonical fixtures are written with no newline after the value, as the bytes are. */
    static String fixture(String name) {
        try (InputStream in = EdnTest.class.getResourceAsStream("/schema-forms/" + name)) {
            assertThat(in).as(name).isNotNull();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aMalliSchemasCanonicalBytesAreItsGoldenFixture() {
        String written = fixture("claim.malli.edn");
        String canonical = fixture("claim.malli.canonical.edn");
        assertThat(new String(Edn.canonicalBytes(written), StandardCharsets.UTF_8)).isEqualTo(canonical);
        assertThat(Edn.canonical(Edn.read(canonical))).as("a fixed point").isEqualTo(canonical);
    }

    @Test
    void everyRuleOfTheCanonicalFormHoldsOnTheValuesFixture() {
        String canonical = fixture("values.canonical.edn");
        assertThat(Edn.canonical(Edn.read(fixture("values.edn")))).isEqualTo(canonical);
        assertThat(Edn.canonical(Edn.read(canonical))).as("a fixed point").isEqualTo(canonical);
    }

    @Test
    void readsEachKindIntoPlainJavaValues() {
        Object value = Edn.read("{:k [1 9223372036854775808 7N 1.5 2.50M \"s\" \\a nil true #{:x} (a b) #uuid \"u\"]}");
        assertThat(value).isInstanceOf(Map.class);
        List<?> v = (List<?>) ((Map<?, ?>) value).get(new Keyword("k"));
        assertThat(v.get(0)).isEqualTo(1L);
        assertThat(v.get(1)).isEqualTo(new BigInteger("9223372036854775808"));
        assertThat(v.get(2)).isEqualTo(BigInteger.valueOf(7));
        assertThat(v.get(3)).isEqualTo(1.5);
        assertThat(v.get(4)).isEqualTo(new BigDecimal("2.50"));
        assertThat(v.get(5)).isEqualTo("s");
        assertThat(v.get(6)).isEqualTo('a');
        assertThat(v.get(7)).isNull();
        assertThat(v.get(8)).isEqualTo(true);
        assertThat(v.get(9)).isEqualTo(Set.of(new Keyword("x")));
        assertThat(v.get(10)).isEqualTo(new Edn.EdnList(List.of(new Symbol("a"), new Symbol("b"))));
        assertThat(v.get(11)).isEqualTo(new Edn.Tagged("uuid", "u"));
    }

    @Test
    void numbersStringsAndCharactersAreWrittenOneWay() {
        assertThat(Edn.canonical(Arrays.asList(+5L, -0.0, 0.1, 1e-7, 123456789012345680000.0, 1e21, 2.0, new BigDecimal("0.00"),
                new BigDecimal("-12.3400"), new BigDecimal("1E+3"), BigInteger.TEN.pow(30))))
                .isEqualTo("[5 0.0 0.1 1e-7 123456789012345680000.0 1e+21 2.0 0M -12.34M 1000M 1000000000000000000000000000000]");
        assertThat(Edn.canonical("q\" b\\ n\n r\r t\t del\u007f é 😀"))
                .isEqualTo("\"q\\\" b\\\\ n\\n r\\r t\\t del\\u007f é 😀\"");
        assertThat(Edn.canonical(List.of('\n', ' ', '\t', '\r', '\f', '\b', '\u0001', 'z', '(')))
                .isEqualTo("[\\newline \\space \\tab \\return \\formfeed \\backspace \\u0001 \\z \\(]");
        assertThat(Edn.read("[\\newline \\u0041 \\space]")).isEqualTo(List.of('\n', 'A', ' '));
    }

    @Test
    void mapKeysAndSetElementsSortByTheirCanonicalTextsAsUtf8Bytes() {
        Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put("\uD83D\uDE00", 2);    // U+1F600: before U+FF5E in UTF-16 units (a surrogate), after it in UTF-8
        keys.put("\uFF5E", 1);
        keys.put(new Keyword("b"), 3);
        keys.put(10L, 4);
        keys.put(9L, 5);
        assertThat(Edn.canonical(keys)).isEqualTo("{\"\uFF5E\" 1 \"\uD83D\uDE00\" 2 10 4 9 5 :b 3}");
        assertThat(Edn.canonical(Edn.read("#{\"b\" :a 2 1}"))).isEqualTo("#{\"b\" 1 2 :a}");
    }

    @Test
    void whatEdnOrItsCanonicalFormDoesNotCarryIsRefused() {
        for (String bad : List.of("{:a 1 :a 2}", "#{1 1}", "{1 :a 1N :b}", "1/2", "##Inf", "::x", "^:meta x", "[1 2] [3]",
                "\"open", "(1", "{:a}", "0x1F", "08", "#\"re\"", "'quoted", "@deref", "#?(:clj 1)", "", "; only a comment",
                "#_ ", "\\unknown", ":")) {
            assertThatThrownBy(() -> Edn.read(bad)).as(bad).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("EDN:");
        }
        assertThatThrownBy(() -> Edn.canonical(Double.NaN)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Edn.canonical(new Object())).isInstanceOf(IllegalArgumentException.class);
        Map<Object, Object> twice = new LinkedHashMap<>();
        twice.put(1L, "a");
        twice.put(BigInteger.ONE, "b");
        assertThatThrownBy(() -> Edn.canonical(twice)).hasMessageContaining("twice");
    }

    @Test
    void layoutCommentsAndDiscardsLeaveTheCanonicalBytesAlone() {
        String a = Edn.canonical(Edn.read("[:map [:a :int] [:b {:optional true} :string]]"));
        String b = Edn.canonical(Edn.read("""
                ; the same schema, laid out by hand
                [:map,
                   [:a :int]   #_[:old :int]
                   [:b {:optional true}
                       :string]]
                """));
        assertThat(b).isEqualTo(a);
        assertThat(Edn.canonical(Edn.read("[:map [:a :int] [:b {:optional true} :int]]"))).isNotEqualTo(a);
    }
    /**
     * The reader's bounds (srad/a2ui-remix.md §10.37, the adversarial review's S5; SPEC §6.1a): a 10,000-deep vector, a
     * chain of discards as deep, and a document past 1 MiB are refused with {@link IllegalArgumentException}, never a
     * {@link StackOverflowError}; 64 levels read, 65 do not. The Python and TypeScript ports hold the same two limits.
     */
    @Test
    void aDocumentTooDeepOrTooLongIsRefusedCleanly() {
        assertThat(Edn.MAX_DEPTH).isEqualTo(64);
        assertThat(Edn.MAX_BYTES).isEqualTo(1_048_576);
        String deep = "[".repeat(10_000) + "]".repeat(10_000);
        assertThatThrownBy(() -> Edn.read(deep)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("EDN: nesting deeper than 64 levels");
        assertThatThrownBy(() -> Edn.read("#_".repeat(10_000) + "1 2")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("EDN: nesting deeper than 64 levels");
        assertThatThrownBy(() -> Edn.read("#t ".repeat(10_000) + "1")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("EDN: nesting deeper than 64 levels");
        assertThat(Edn.canonical(Edn.read("[".repeat(64) + "]".repeat(64)))).isEqualTo("[".repeat(64) + "]".repeat(64));
        assertThatThrownBy(() -> Edn.read("[".repeat(65) + "]".repeat(65))).hasMessageStartingWith("EDN: nesting deeper");
        assertThatThrownBy(() -> Edn.read("{:a " + "(".repeat(64) + ")".repeat(64) + "}")).hasMessageStartingWith("EDN: nesting deeper");

        String longest = "\"" + "a".repeat(Edn.MAX_BYTES - 2) + "\"";
        assertThat(Edn.read(longest)).isInstanceOf(String.class);
        assertThatThrownBy(() -> Edn.read(longest + " ")).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("EDN: the document is longer than 1048576 bytes");
        String wide = "\"" + "\u00e9".repeat(Edn.MAX_BYTES / 2) + "\"";   // 2 bytes each in UTF-8
        assertThatThrownBy(() -> Edn.read(wide)).hasMessage("EDN: the document is longer than 1048576 bytes");

        Object value = 1L;
        for (int i = 0; i < 10_000; i++) {
            value = List.of(value);
        }
        Object tooDeep = value;
        assertThatThrownBy(() -> Edn.canonical(tooDeep)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("EDN: nested deeper than 64 levels");
        assertThatThrownBy(() -> SchemaRenderings.jsonSchemaOfMalli(tooDeep)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Malli: nested deeper than 64 levels");
        assertThatThrownBy(() -> SchemaRenderings.edn(tooDeep)).hasMessage("EDN: nested deeper than 64 levels");
        Map<String, Object> schema = Map.of("type", "string");
        for (int i = 0; i < 10_000; i++) {
            schema = Map.of("type", "array", "items", schema);
        }
        Map<String, Object> deepSchema = schema;
        assertThatThrownBy(() -> SchemaRenderings.malli(deepSchema)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Malli: nested deeper than 64 levels");
    }
}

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

import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/**
 * The schema card forms this peer holds (SPEC §6.1a, {@code REGISTRY.md} §5, srad/a2ui-remix.md §6.3.6 L1, L2): JSON
 * Schema 2020-12, JSON-LD and Malli from the connector SDK, then every {@link SchemaForm} its classpath lists through
 * {@link ServiceLoader} ({@code agentspaces-connect-schemas} adds Avro, Iceberg, CSVW, Parquet, Turtle and XSD). A form
 * the SDK holds is never replaced by one from the classpath.
 *
 * <p>The digest rule of every canonical form is one: {@code sha256:} and the lower-case hex SHA-256 of the form's
 * canonical bytes ({@link #digest}). For JSON Schema those are its canonical JSON (RFC 8785); for Malli its canonical EDN
 * ({@link Edn}).
 */
public final class SchemaForms {

    /** JSON Schema 2020-12, the canonical form of release 1: canonical JSON, and the checks' own schema. */
    public static final SchemaForm JSON_SCHEMA = new SchemaForm() {
        @Override
        public String mediaType() {
            return SchemaCard.CANONICAL;
        }

        @Override
        public String render(Map<String, Object> jsonSchema) {
            return SchemaCards.canonicalJson(jsonSchema);
        }

        @Override
        public boolean canonical() {
            return true;
        }

        @Override
        public byte[] canonicalBytes(String document) {
            return SchemaCards.canonicalJson(SchemaCards.parse(document)).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Optional<Map<String, Object>> jsonSchema(String document) {
            return Optional.of(SchemaCards.parse(document));
        }
    };

    /** JSON-LD: a rendering only ({@link SchemaRenderings#jsonLd}). */
    public static final SchemaForm JSON_LD = new SchemaForm() {
        @Override
        public String mediaType() {
            return SchemaCard.JSON_LD;
        }

        @Override
        public String render(Map<String, Object> jsonSchema) {
            return SchemaRenderings.jsonLd(jsonSchema);
        }
    };

    /**
     * Malli (D24): a rendering of release 1 ({@link SchemaRenderings#malli}), and since release 2 a canonical form, whose
     * bytes are the document's canonical EDN ({@link Edn#canonical}) and whose items are checked through the JSON Schema
     * it maps to ({@link SchemaRenderings#jsonSchemaOfMalli}).
     */
    public static final SchemaForm MALLI = new SchemaForm() {
        @Override
        public String mediaType() {
            return SchemaCard.MALLI;
        }

        @Override
        public String render(Map<String, Object> jsonSchema) {
            return SchemaRenderings.malli(jsonSchema);
        }

        @Override
        public boolean canonical() {
            return true;
        }

        @Override
        public byte[] canonicalBytes(String document) {
            return Edn.canonicalBytes(document);
        }

        @Override
        public Optional<Map<String, Object>> jsonSchema(String document) {
            return Optional.of(SchemaRenderings.jsonSchemaOfMalli(Edn.read(document)));
        }
    };

    private static volatile List<SchemaForm> loaded;

    private SchemaForms() {
    }

    /**
     * Every form this peer holds: JSON Schema, JSON-LD and Malli, then the classpath's in the order its service files
     * list them, one per media type.
     *
     * @return the forms
     */
    public static List<SchemaForm> all() {
        List<SchemaForm> forms = loaded;
        if (forms == null) {
            synchronized (SchemaForms.class) {
                forms = loaded;
                if (forms == null) {
                    forms = load();
                    loaded = forms;
                }
            }
        }
        return forms;
    }

    private static List<SchemaForm> load() {
        Map<String, SchemaForm> out = new LinkedHashMap<>();
        out.put(JSON_SCHEMA.mediaType(), JSON_SCHEMA);
        out.put(JSON_LD.mediaType(), JSON_LD);
        out.put(MALLI.mediaType(), MALLI);
        List<ClassLoader> loaders = new ArrayList<>();
        loaders.add(SchemaForms.class.getClassLoader());
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context != null && context != SchemaForms.class.getClassLoader()) {
            loaders.add(context);
        }
        for (ClassLoader loader : loaders) {
            try {
                for (SchemaForm form : ServiceLoader.load(SchemaForm.class, loader)) {
                    out.putIfAbsent(form.mediaType(), form);
                }
            } catch (ServiceConfigurationError broken) {
                System.getLogger(SchemaForms.class.getName()).log(System.Logger.Level.WARNING,
                        "a schema form on the classpath could not be loaded", broken);
            }
        }
        return List.copyOf(out.values());
    }

    /**
     * The form of a media type or token.
     *
     * @param mediaType the form's entry, such as {@code application/vnd.apache.avro+json}
     * @return the form, or empty when this peer holds none of that name
     */
    public static Optional<SchemaForm> find(String mediaType) {
        if (mediaType == null || mediaType.isBlank()) {
            return Optional.empty();
        }
        String wanted = mediaType.strip();
        return all().stream().filter(f -> f.mediaType().equals(wanted)).findFirst();
    }

    /**
     * A canonical form by its media type.
     *
     * @param mediaType the form's entry
     * @return the form
     * @throws IllegalArgumentException when this peer holds no such form, or holds it as a rendering only
     */
    public static SchemaForm canonical(String mediaType) {
        SchemaForm form = find(mediaType).orElseThrow(() -> new IllegalArgumentException(
                "no schema form " + mediaType + " is on this peer's classpath"));
        if (!form.canonical()) {
            throw new IllegalArgumentException(mediaType + " is a rendering only, never a schema card's canonical form");
        }
        return form;
    }

    /**
     * A canonical document's digest: {@code sha256:} and the lower-case hex SHA-256 of the form's canonical bytes.
     *
     * @param mediaType the canonical form
     * @param document  the document's text
     * @return the digest
     * @throws IllegalArgumentException when the form is unknown or not canonical, or the text is not a document of it
     */
    public static String digest(String mediaType, String document) {
        byte[] bytes = canonical(mediaType).canonicalBytes(document);
        return "sha256:" + HexFormat.of().formatHex(Digests.sha256(bytes));
    }

    /**
     * The canonical text of a document: its canonical bytes as UTF-8.
     *
     * @param mediaType the canonical form
     * @param document  the document's text
     * @return the canonical text
     */
    public static String canonicalText(String mediaType, String document) {
        return new String(canonical(mediaType).canonicalBytes(document), StandardCharsets.UTF_8);
    }

    /**
     * The renderings this peer derives from a JSON Schema document, every form but JSON Schema itself, by media type in
     * the order of {@link #all()}.
     *
     * @return media type to renderer
     */
    public static Map<String, java.util.function.Function<Map<String, Object>, String>> renderers() {
        Map<String, java.util.function.Function<Map<String, Object>, String>> out = new LinkedHashMap<>();
        for (SchemaForm form : all()) {
            if (!form.mediaType().equals(SchemaCard.CANONICAL)) {
                out.put(form.mediaType(), form::render);
            }
        }
        return out;
    }
}

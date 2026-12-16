# agentspaces-connect-schemas

The schema card forms beyond the connector SDK's own: Avro, Iceberg, CSVW, Parquet, RDF/OWL with
SHACL in Turtle, and XSD. Each is a `SchemaForm` that `agentspaces-connect-core` finds through
`ServiceLoader`, so a connector host with this module on its classpath serves every one of them
through a schema card's `format` parameter, and a reader verifies cards whose canonical form is one
of them. The module holds the libraries the forms need, so the SDK stays free of them.

**Architecture position.** Gateways and served interfaces. SPEC §6.1a (schema cards, canonical
forms), `REGISTRY.md` §5 (the forms); srad/a2ui-remix.md §6.3.6 (L1 to L3) and §10.19.

## Key files

| File | What it is |
| --- | --- |
| `AvroForm` | `application/vnd.apache.avro+json`. Rendering: a record schema (nested records `<Parent>_<field>`, optional fields as `["null", T]` with default `null`, date and time formats as logical types, a decimal with `x-precision` as a `bytes` decimal). Canonical bytes: the Avro Parsing Canonical Form with each `logicalType`, and a decimal's `precision` and `scale` (0 when absent), kept (srad/a2ui-remix.md §6.8 L10, SPEC §6.1a), so a logical type reaches the digest. Checks: the JSON Schema of the document, logical types read from it. |
| `IcebergForm` | `application/vnd.apache.iceberg.schema+json`, plain JSON with no Iceberg library. Rendering: a `struct` with field ids numbered depth first. Canonical bytes: canonical JSON (RFC 8785). Checks: the JSON Schema of the struct. |
| `CsvwForm` | `application/csvm+json`. Rendering: a table description with one column per property, facets in the datatype, a text enum as the pattern `^(?:a\|b)$`; nested objects and arrays are refused. Canonical bytes: canonical JSON. Checks: the JSON Schema of the columns. |
| `ParquetForm` | `application/vnd.apache.parquet.schema`. Rendering: a message type (`parquet-column`'s `MessageTypeParser`). Canonical bytes: the message type parsed and printed again by Parquet. Checks: the JSON Schema of the message (`LIST` groups and repeated fields as arrays). |
| `TurtleForm`, `Turtle` | `text/turtle`. Rendering: OWL classes and properties with SHACL shapes, every node named by an IRI, so no blank nodes. Canonical bytes: RDFC-1.0 canonical N-Quads (Titanium RDFC), lines sorted. `Turtle` reads the whole Turtle 1.1 grammar into triples. Descriptive: no checks. |
| `XsdForm` | `xsd`. A rendering only: a named complex type with an `xs:all` group, facets for lengths, patterns (anchored the XSD way), bounds and enums. Never canonical, never used for checks. |
| `Model` | The JSON Schema subset every rendering reads (the Malli subset plus `contentEncoding`, `x-precision`, `x-scale`), refusing the rest by path. |
| `META-INF/services/ai.badmonkey.agentspaces.connect.spi.SchemaForm` | Lists the six forms, in the order a card lists them. |

## Key dependencies

`agentspaces-connect-core` (the `SchemaForm` SPI, `SchemaForms`, `SchemaCards`); Apache Avro 1.12
(schema parsing only; `commons-compress` is excluded); Apache Parquet `parquet-column` 1.15 (no
Hadoop); Titanium RDFC 2.0 with the Titanium RDF API and N-Quads (Apache 2.0).

## Notes

- Structural forms (Avro, Iceberg, Parquet) carry types and structure and leave value constraints
  out; a decimal needs `x-precision` (and `x-scale`) in the JSON Schema to have a type in them.
  CSVW, Turtle and XSD carry constraints.
- Tests use golden fixtures under `src/test/resources/forms/`: the canonical bytes of each form
  (`*.canonical`, the Avro and Turtle ones written by hand from their specifications) and the
  renderings (`*.expected`), plus round trips and a run over a simulated network
  (`SchemaFormsOverTheSpaceTest`).
- No platform module depends on this module yet; a connector host serves these forms once it is on
  the host's classpath.

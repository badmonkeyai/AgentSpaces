# agentspaces-connect-core

The open connector SDK behind the AssetCard model: how a data-provider peer describes assets,
answers queries for them through the space, and pushes source changes in as leased entries. The
SPI and protocol stay Apache 2 so anyone can build a connector.

**Architecture position.** Gateways and served interfaces. SPEC §6.1a, §6.3; TECH-SPEC §6.

## Key files

| File | What it is |
| --- | --- |
| `AssetProvider`, `TableAssetProvider` | The SPI a connector implements: enumerate assets, answer queries, optionally run an allowlisted operation (`invoke`, refusing by default); a table-shaped reference implementation. |
| `ConnectorBinder`, `DeclaredAssetProvider`, `annotation/`, `spi/` | Declared connectors (srad/connector-binder.md): annotate a class `@AssetSource` and its methods `@AssetQuery`, `@AssetOperation`, `@Assets` (run-time `AssetDescriptor`s), `@Changes`; `ConnectorBinder.bind(source)` returns the `AssetProvider`, checking every request against the declaration (names, required parameters, types, the row cap) and rendering rows of records, beans or maps as text. `AssetDeclarationReader` lets a framework declare assets its own way. The Spring Boot starter serves `@AssetSource` beans with `agentspaces.connectors.bind=true`. |
| `ConnectorRuntime` | Publishes leased `AssetCard`s and serves the `aspace:cap/data-query` protocol through the space; asks the `Authorizer` `CONNECTOR_SERVE` about itself before advertising an asset; serves `aspace:cap/asset-invoke` from the invocation space, running only operations the card's `invoke-ops` lists and, under an authorizer, only for a requester permitted `CONNECTOR_INVOKE` in `<asset>:<operation>`. |
| `AssetInvocations` | The asset-invoke protocol (SPEC annex F): `AssetInvocation` and `AssetInvocationResult` (with `v`, unknown fields ignored, golden `asset_invocation_cbor` / `asset_invocation_result_cbor`), `invoke(space, card, operation, params)` returning a future result, `retry` under the original id. |
| `DataQueryClient`, `DataQueryEntries` | The consumer side: publish a query, await the correlated result (`Fetched`, with `result().rows()`), pull-once caching by canonical hash, trust only issuers the authorizer permits. Typed results (SPEC §6.1a): `DataQuery.accepts`, `DataResult` with `SchemaRef`, `Item`, `Page`, `asOf`, `errorCode`; `items(card, params, timeout)` asks for items only when the card lists `items` in `results` and accepts only the card's issuer, and `items(card, params, schema, timeout)` names one of its `conformsTo` schemas in `accepts` (`schema:<iri>@<version>`, refused with `unknown-schema`), and `Fetched.items()` / `as(Class)` read typed and text answers alike. A typed answer is checked by default (`SchemaCards.checked`: the entry's writer against the card's issuer, `not-declared`, the digest, each item): a result that fails is refused (`untrusted-result`), an item that fails is left out, `Fetched.findings()` says why; give the resolver with `schemaCards(discovery)` (without one, digests are `unresolved`), and opt out with `checkSchemas(false)` or `items(..., false)`. |
| `TypedValues`, `AssetProvider.queryItems` | The value rules (decimals and dates as text, files as content references, GeoJSON) and the provider's typed answer; the runtime answers items to an asker that accepts them, text rows to every other. |
| `DataCard` | The data card view of any AssetCard (D23): the schemas its data conforms to (`access.conformsTo`, `<iri>@<version>[#<digest>]`, zero or more) and whether it answers typed items; `declare` writes both keys when a provider builds its card. |
| `SchemaCard` | The schema card view of an AssetCard of shape `schema:<iri>@<version>`: IRI, version, digest, canonical form, renderings, `query`/`parameters` (`format`), optional bundle `root`/`size`, identity; the builder, whose id carries its issuer (`schema.<name>@<version>~<issuer>`). |
| `SchemaCards` | The resolver: finds a schema card local first across trusted publishers, reads it by query (`DataQueryClient`, shared by hash) or from its bundle (an injected fetch: this module cannot call the content swarm, which builds on it), verifies the digest of canonical JSON (RFC 8785), caches by digest, reports conflicts, and checks a typed result's issuer, its schema against the data card's `conformsTo` (`not-declared`), its digest and its items. `SchemaCards.Server` publishes and answers the schema cards of a provider's typing documents (`SchemaCards.Source`) beside its runtime. |
| `SchemaRenderings` | Renderings derived from JSON Schema: JSON-LD (OWL class, SHACL shape) and Malli (`application/edn;profile=malli`, refusing what it cannot map); an EDN writer for Malli text and EDN export lines; `jsonSchemaOfMalli`, the JSON Schema a Malli schema maps to (release 2). |
| `spi/SchemaForm`, `SchemaForms` | The schema card form SPI (SPEC §6.1a canonical forms; `REGISTRY.md` §5): a form renders from JSON Schema, may be canonical (its canonical bytes give a card's digest) and may map back to JSON Schema for checks. `SchemaForms` holds JSON Schema, JSON-LD and Malli and finds the rest through `ServiceLoader` (`agentspaces-connect-schemas`); `SchemaForms.renderers()` serves them all (`SchemaRenderings.standard()` is its deprecated alias). |
| `Edn` | EDN read into plain values and written in canonical EDN (SPEC §6.1a), the bytes of a Malli schema card's digest. |
| `MaterializingAssetProvider` | Pushes source changes into a space as leased entries. |
| `DataSpaces` | Wires the block exchange so bulk results travel content-addressed. |

## Typed declared queries

A declared connector answers typed items (SPEC §6.1a) when its `@AssetQuery` asks for it. Text askers
still get the same rows; an asker that accepts items gets one `Item` per row, its values typed under the
value rules (`TypedValues`: decimals and dates as text, files as content references).

```java
@AssetSource(name = "claims", description = "Insurance claims")
public class ClaimsSource {
    public record Claim(String id, BigDecimal amount, LocalDate filed, boolean urgent) { }

    @AssetQuery(name = "claims.open", typed = true)                       // schema derived, IRI = the card's URI
    public List<Claim> open(@Limit int limit) { ... }

    @AssetQuery(name = "claims.all", schema = "https://example.org/schema/claim@3", key = "id")
    public Claim[] all() { ... }

    @AssetQuery(name = "claims.own", schema = "https://example.org/schema/claim@7")
    public AssetProvider.ItemsResult own() { ... }                          // names its own schema and items
}
```

- `typed = true`, a `schema`, or a method returning `ItemsResult` makes the asset typed. Its card is the asset's
  data card: it lists `results=items` and names the schema in `conformsTo` when the schema is known before a query runs.
- `schema` is `<iri>` or `<iri>@<version>`. The binder derives the JSON Schema from the element type the method
  declares (a record's components, a bean's getters); the version is the one named, or the first 12 hex digits of
  the document's digest. Empty: the card's URI is the IRI. `DeclaredAssetProvider.schemas()` hands the derived
  schemas to a host, which serves their schema cards (`SchemaCards.Server`).
- `key` names the field whose value keys each item. Empty: the field `key`, else `id`, else the item's position.
- A declared asset answers in one schema. An asker that names another one of a data card's schemas in `accepts`
  (`schema:<iri>@<version>`) is refused with `unknown-schema`; an asset with several schemas implements
  `AssetProvider.queryItems(asset, params, schema)` itself (SPEC §6.1a, a schema chosen with `accepts`).

## Key dependencies

`agentspaces-api`, `agentspaces-common`, `agentspaces-identity`, `agentspaces-discovery`,
`agentspaces-space`, `agentspaces-peering`.

## Notes

- `example-10-data-fleet` is the worked example; the finished enterprise connectors and the
  console panels are the commercial layer (ENTERPRISE §6).

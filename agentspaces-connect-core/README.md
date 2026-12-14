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
| `DataQueryClient`, `DataQueryEntries` | The consumer side: publish a query, await the correlated result (`Fetched`, with `result().rows()`), pull-once caching by canonical hash, trust only issuers the authorizer permits. Typed results (SPEC §6.1a, srad/a2ui-remix.md D20): `DataQuery.accepts`, `DataResult` with `SchemaRef`, `Item`, `Page`, `asOf`, `errorCode`; `items(card, params, timeout)` asks for items only when the card lists `items` in `results` and accepts only the card's issuer, and `Fetched.items()` / `as(Class)` read typed and text answers alike. |
| `TypedValues`, `AssetProvider.queryItems` | The value rules (decimals and dates as text, files as content references, GeoJSON) and the provider's typed answer; the runtime answers items to an asker that accepts them, text rows to every other. |
| `DataCards` | Data cards (shape `schema:<iri>@<version>`): canonical JSON (RFC 8785) and the digest, the bundle, the card; a resolver that finds a card local first, fetches its bundle through an injected fetch (this module cannot call the content swarm, which builds on it), verifies the digest, caches by digest, reports conflicts, and checks a typed result's issuer, digest and items. |
| `MaterializingAssetProvider` | Pushes source changes into a space as leased entries. |
| `DataSpaces` | Wires the block exchange so bulk results travel content-addressed. |

## Key dependencies

`agentspaces-api`, `agentspaces-common`, `agentspaces-identity`, `agentspaces-discovery`,
`agentspaces-space`, `agentspaces-peering`.

## Notes

- `example-10-data-fleet` is the worked example; the finished enterprise connectors and the
  console panels are the commercial layer (ENTERPRISE §6).

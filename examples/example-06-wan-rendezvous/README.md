# Example 06: WAN Rendezvous

Two sites form one fleet. The rendezvous peer at headquarters holds the only
address anyone is configured with. Peers from both sites join through it,
membership and discovery converge across sites, and remote queries prefer
rendezvous peers (SPEC §5.4, §6.3). The shared task space spans every peer, so
work written at one site completes at the other.

The earlier examples ran every peer on one LAN and seeded each peer from its
neighbor. This example introduces peer roles: one peer advertises
`PeerRole.RENDEZVOUS`, carries a discovery cache four times larger than the
default, and acts as the well-known entry point that a WAN deployment needs.

The [examples chapter of the developer guide](https://badmonkey.ai/agentspaces/developer-guide-examples.html#ex-numbered) places this example among the others.

## What it demonstrates

- **One well-known address.** Each site peer seeds only from the rendezvous;
  SWIM-style gossip then teaches every peer about every other peer, at both sites.
- **Roles in the membership view.** `membership().withRole(PeerRole.RENDEZVOUS)`
  lets any peer find the rendezvous peers it knows, and discovery routes remote
  queries through them first.
- **Cross-site discovery.** Site A publishes a signed AgentCard for its analyst,
  and site B finds it through its own cache.
- **Cross-site work.** Site B writes a `SiteTask`, a site A worker takes and
  completes it, and site B reads the `SiteResult`.

## The API in this example

The role is a builder option on the node:

```java
PeerNode node = PeerNode.builder(identity)
        .roles(rendezvous ? Set.of(PeerAdvertisement.PeerRole.RENDEZVOUS) : Set.of())
        .build();
```

Finding the rendezvous peers:

```java
List<PeerId> rendezvous = siteB.runtime().membership()
        .withRole(PeerAdvertisement.PeerRole.RENDEZVOUS);
```

Publishing a card by hand, signed with the peer's key (examples 03 and 11 let
the binder do this):

```java
AgentCard card = new AgentCard(uri, peerId, groupId, Instant.now(), Duration.ofMinutes(15),
        identity.agent("analyst"), "Analyzes cross-site workloads", List.of("analyze"),
        List.of(), List.of(SiteResult.class.getName() + "#v1"), Map.of());
siteA.discovery().publish(new AdvertisementSigner().sign(card, identity));
```

| Type or call | Module | Role here |
| --- | --- | --- |
| `PeerNode.Builder.roles(Set<PeerRole>)` | `agentspaces-peering` | Declares RENDEZVOUS (or RELAY) in the peer's advertisement |
| `GroupMembership.withRole(role)`, `allMembers()` | `agentspaces-peering` | The membership view, filtered by role |
| `AgentCard`, `AdvertisementSigner` | `agentspaces-api`, `agentspaces-identity` | A hand-built, signed card |
| `DiscoveryService.publish`, `find` | `agentspaces-discovery` | Cross-site discovery through the ad-cache |

Source: [WanFleet.java](src/main/java/ai/badmonkey/agentspaces/examples/wan/WanFleet.java).

## Running it

From the `agentspaces/` repository root (after one
`mvn install -DskipTests`), five peers on
ports 7491 to 7495, with 7491 as the rendezvous:

```
mvn -q -pl examples/example-06-wan-rendezvous exec:java
```

Every peer runs on localhost, so the "sites" are logical. To try a real WAN,
run the rendezvous on a reachable host and point each site's seed endpoint at
it; nothing else changes.

[WanFleetFlowTest](src/test/java/ai/badmonkey/agentspaces/examples/wan/WanFleetFlowTest.java)
asserts that a site peer learns the full membership and exactly one rendezvous
through the one seed, and that a task written at site B completes at site A:

```
mvn -q -pl examples/example-06-wan-rendezvous test
```

## Next steps

- **Harden the links.** The
  [starter README](../../agentspaces-spring-boot-starter/README.md#security-profile-and-authorization)
  lists the TLS 1.3, QUIC, and security profile properties for links between sites.
- **Federate a model across sites.** [Example 14](../example-14-gossip-learning/README.md)
  converges sites on a shared model, with only weights crossing the WAN.

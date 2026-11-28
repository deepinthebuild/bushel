# NAT traversal

Bushel's content host uses libp2p AutoNAT, TCP hole punching (DCUtR), and
circuit-relay v2. Direct connections remain preferred. If a direct connection
cannot be established, Bushel can transfer manifests, membership hints,
Bitswap chunks, and federated seed offers over a bounded relay connection.
Chunk and complete-blob verification, local caching, and publication limits
are unchanged.

Relays are explicitly configured Bushel peers. Public IPFS connections remain
on the separate discovery host, with relaying disabled; only the fixed Bushel
rendezvous key is advertised there. Blob-provider records stay in the Bushel
DHT. A relay address can accompany a rendezvous or provider record, but the
record's content key and the subsequent transfer remain separate concerns.

On a publicly reachable machine, opt in to relaying:

```sh
bazel run //cmd/bushel -- -relay-service -reachability=public
```

Use `public` only when the content TCP listener is reachable from the internet.
Otherwise leave `-reachability=auto` to let AutoNAT determine reachability. On a
machine known to be behind NAT, configure one or more relay addresses:

```sh
bazel run //cmd/bushel -- -reachability=private '-relay=/ip4/RELAY_IP/tcp/8981/p2p/RELAY_ID'
```

Replace `RELAY_IP` and `RELAY_ID` with the relay's public address and peer ID.
`-relay` is repeatable, with at most four distinct candidates and at most two
active reservations. AutoRelay renews reservations and replaces lost relays;
failed candidates back off for a minute. Private reachability starts reservation
attempts immediately instead of waiting for observations. Relay addresses and
reachability changes appear in the daemon log after startup. The generated
identity in the state directory survives restarts and listener-port changes.

`-nat-port-map` additionally requests UPnP/NAT-PMP mappings from the local
gateway. It is off by default. Hole punching is enabled on the content host
without this flag. Existing inbound relay connections are retried after both peers
advertise DCUtR support. One retry runs at a time, starts are at least 15 seconds
apart globally, and per-peer backoff grows from 15 seconds to five minutes.
Protocol changes and disconnects do not refill the global allowance. Shutdown
closes the transport before the retry worker; a DCUtR attempt already in its
half-RTT synchronization wait can still take up to about 30 seconds to finish
under the upstream handshake deadline.
Neither approach guarantees a direct connection: NAT and
firewall behavior can require continued relaying. IPv4 and IPv6 TCP listeners
are supported through `-p2p-listen`; the CLI defaults to IPv4.

Each content peer can occupy at most three connections, allowing an existing
relay connection alongside outgoing and incoming direct connection attempts.
The configured total connection limit still applies. Routing buckets shrink when
needed to reserve all configured relay candidates, the unprotected-peer allowance,
and two slots for direct connection attempts. Configurations too small for a peer
in each routing bucket are rejected; the default connection limit remains 64.

The relay service is off by default. When enabled, its limits are:

- 16 reservations, at most four per source IP and 16 per ASN, lasting one hour.
- Two concurrent circuits per participating peer; the host's connection,
  stream, memory, and descriptor limits also apply.
- Five minutes and 64 MiB in each direction per circuit. These bounds can end
  large or slow transfers before completion; a successful hole punch moves
  new streams onto the direct connection.
- A rolling minute permits 32 reservation/circuit attempts in total and four
  per identity, counting attempts that subsequently fail. This allowance is
  process-local and resets on restart. AutoNAT service probes are separately
  limited to 16 per minute and two per peer.

Relay failure, expired reservations, exhausted quotas, and stale addresses are
availability failures. They do not imply corrupt content. Reads retain their
normal peer fallback, and verified local copies remain readable after relay or
source loss. Relays forward encrypted connections; they can observe endpoints
and traffic volume, and can interrupt traffic.

Discovered direct addresses and relay endpoints must be literal public TCP
addresses. DNS names, nested circuits, unsupported transports, and IPv6
transition addresses are rejected. Explicit private relay endpoints are allowed
only at their configured address and peer ID. Trust in a destination does not
authorize dialing arbitrary private relay endpoints. DCUtR address proposals
pass the same dial gate before any connection attempt. Private relay addresses
are not publicly advertised by AutoRelay; private networks can use explicit
full circuit addresses with the relay configured at both ends.

The portable tests run real IPv4/IPv6 relay reservations and multichunk Bitswap
transfers and federated writes, exercise relay replacement and direct-connection
upgrades, and verify cached reads after peers disappear. Property tests cover
admission under churn
and clock changes; address-policy fuzzing rejects malicious circuit shapes.
The [Linux namespace test](testing.md) additionally runs actual daemons behind
two SNAT routers and stateful firewalls. A fresh topology checks a read after a direct
upgrade and relay shutdown. Rapid restarts can leave stale TCP/NAT state that
prevents direct upgrades while relay reads still work; see [#35](https://github.com/deepinthebuild/bushel/issues/35).
This does not establish that every NAT supports DCUtR.

Protocol references: [DCUtR](https://libp2p.io/docs/dcutr/) and
[circuit relay](https://libp2p.io/docs/circuit-relay/).

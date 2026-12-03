# garnet-net

Multiplayer networking, snapshot replication, typed RPCs, and client-side prediction/rollback for Garnet.

## Features

- **Transport abstraction (`Net::Transport`):**
  - `LoopbackTransport` + `LoopbackBus` for deterministic in-process multi-peer simulation with configurable latency, jitter, packet loss, and reordering (`NetworkConditions`).
  - `ReliableTransport` framing layer adding sequence numbers, ACKs, retransmission, deduplication, and ordered reliable delivery over any unreliable transport. It measures smoothed RTT per peer (`#rtt`, Karn's rule) and, with `adaptive_rto: true`, sets each peer's retransmission timeout from it with per-packet exponential backoff.
  - `UdpTransport` non-blocking UDP peer/server socket transport.
  - `WebSocketTransport` adapter surface for Web/relay hosts.
- **Schema-driven snapshot replication & delta compression (`ReplicationRegistry`, `WorldSnapshot`, `SnapshotDelta`):**
  - `@[Net::Replicated]` annotation + component codecs, `NetId` ownership & `Authority`, spatial interest filtering (`SpatialInterest` / `InterestObserver`), and per-peer acknowledged baseline delta compression.
- **Typed RPCs (`RpcRegistry`):** reliable RPC registration, dispatch, and optional authority gating.
- **Endpoints and replication plugins:** `EndpointPlugin` installs an `Endpoint` resource that polls a transport once per frame and files packets by channel, so several systems can `drain` their own. `ServerReplication` sends each connected client snapshot deltas on `CHANNEL_REL` every N fixed ticks (optionally filtered by interest); `ClientReplication` applies them.
- **Client-side prediction & rollback (`ClientPredictor`):** fixed-step input history buffer, server reconciliation, deterministic replay, and `Garnet::Diagnostics` counters (`:net_reconciliations`, `:net_rollbacks`, `:net_replayed_ticks`).

Run the headless multiplayer demo with `crystal run examples/multiplayer_arena.cr`.

## Virtual peers (`PeerSession`)

Multiplayer testing runs every peer in one process: a server and N clients,
each a headless `Garnet::World` with its own resources, joined by a
deterministic `SimulatedNetwork`. This is what the editor's Multiplayer mode
and QA soak runs drive.

```crystal
registry = MyGame.registry
session = Garnet::Net::PeerSession.new(seed: 42_u64, tick_seconds: 1.0 / 60.0)
session.add_server do |peer|
  peer.world.add_plugin(MyGame::Server.new)
  peer.world.add_plugin(Garnet::Net::ServerReplication.new(registry, send_interval: 2))
end
lossy = Garnet::Net::NetworkConditions.new(latency_ms: 80.0, jitter_ms: 20.0, loss_rate: 0.05, duplicate_rate: 0.02)
capped = lossy.copy_with(bandwidth: 16_000.0, queue_limit: 2_500)
3.times do |index|
  session.add_client(up: lossy, down: capped) do |peer|
    peer.world.add_plugin(Garnet::Input::Plugin.new)
    peer.world.add_plugin(Garnet::Net::ClientReplication.new(registry))
    peer.world.add_plugin(MyGame::Client.new(peer.id))
    peer.play(tapes[index]) # a Garnet::Input::Tape per client
  end
end
session.network.outage(2_u32, at: 2.0, duration: 1.0)   # disconnect, then reconnect
session.network.spike(250.0, at: 4.0, duration: 0.5)    # +250 ms on every link
session.network.at(5.0) { |net| net.set_link(0_u32, 3_u32, lossy.copy_with(loss_rate: 0.3)) }
session.run(8.0)

session.stats.each { |stats| puts stats.to_json }      # RTT, loss, bytes/s per channel, entity counts
session.divergences(registry, session.peer(1_u32))     # entities whose replicated fields differ
session.diff(registry, 101_u32, session.peer(1_u32))   # one entity, field by field
```

- **Links.** Every direction between two peers is a `SimulatedLink` with
  its own `NetworkConditions`: latency, jitter, loss, duplication,
  reordering, and a bandwidth cap with a bounded queue. Each link draws a
  fixed number of random values per packet from its own seeded stream, so a
  run is reproducible from the seed, and one link's traffic never changes
  another's randomness. `LinkStats` counts what each link sent, lost,
  duplicated, and dropped at its queue or during an outage.
- **Script.** `#at(time) { |net| ... }` runs any change at network time;
  `#outage` and `#spike` cover the common cases. `#events` records what
  happened for timelines.
- **Peers and clocks.** Each `Peer` runs one fixed tick per frame on the
  session clock. Peers can use different `tick_seconds`, run fast or slow
  with `time_scale`, or be `paused`. Each World has an `Endpoint` whose
  transport is a `ReliableTransport` (adaptive RTO) over the peer's
  `SimTransport`. Inject input with `Peer#play(tape)` (needs
  `Garnet::Input::Plugin`) or `Peer#before_tick`.
- **Threads.** Set `session.jobs = Garnet::Jobs.new(3)` to step peers on
  worker threads (with `-Dpreview_mt -Dexecution_context`). Peers only touch
  their own World and transport while stepping, and the network is only
  touched between steps, so results match a serial run.
- **Inspection.** `PeerStats` (`#to_json`) has per-peer RTT, packets lost
  out and in, duplicates, retransmissions, bytes and bytes per second per
  channel, and the replicated entity count. `EntityDiff` compares one
  entity's replicated components between the server and a client through
  the `ReplicationRegistry` codecs, with a numeric tolerance for
  quantization.

A packet sent during a step reaches its receiver at the next step at the
earliest. Game code that keeps process-wide state (class variables,
singletons) still leaks between peers; keep game state in the World.

`spec/peer_session_spec.cr` runs a small replicated game (circling bots,
predicted players driven by input tapes) with 1 server and 3 clients over
lossy, duplicating, capped links with an outage and a latency spike, and
checks that every client converges to the server, that rollbacks happen
where inputs were lost, and that a seed always gives the same results,
serially or on `Jobs` workers.

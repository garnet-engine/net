# garnet-net

Multiplayer networking, snapshot replication, typed RPCs, and client-side prediction/rollback for Garnet.

## Features

- **Transport abstraction (`Net::Transport`):**
  - `LoopbackTransport` + `LoopbackBus` for deterministic in-process multi-peer simulation with configurable latency, jitter, packet loss, and reordering (`NetworkConditions`).
  - `ReliableTransport` framing layer adding sequence numbers, ACKs, retransmission, deduplication, and ordered reliable delivery over any unreliable transport. It measures smoothed RTT per peer (`#rtt`, Karn's rule) and, with `adaptive_rto: true`, sets each peer's retransmission timeout from it with per-packet exponential backoff.
  - `UdpTransport` non-blocking UDP peer/server socket transport.
  - `WebSocketTransport` adapter surface for Web/relay hosts.
- **Schema-driven snapshot replication & delta compression (`ReplicationRegistry`, `WorldSnapshot`, `SnapshotDelta`, `CompactSnapshot`):**
  - `@[Net::Replicated]` annotation + component codecs, `NetId` ownership & `Authority`, spatial interest filtering (`SpatialInterest` / `InterestObserver`), and per-peer acknowledged baseline delta compression.
  - Compact snapshots (the default): a binary encoding where each codec can declare its `Field`s (`quantized(step)`, `f32`, `f64`, `int`, `bool`, `string`). Quantized and integer fields travel as varint deltas against the client's acknowledged baseline. See [Snapshots](#snapshots).
- **Typed RPCs (`RpcRegistry`):** reliable RPC registration, dispatch, and optional authority gating.
- **Endpoints and replication plugins:** `EndpointPlugin` installs an `Endpoint` resource that polls a transport once per frame and files packets by channel, so several systems can `drain` their own. `ServerReplication` sends each connected client snapshot deltas every N fixed ticks (optionally filtered by interest); `ClientReplication` applies them.
- **Ping (`Ping`):** clients ping the server on `CHANNEL_PING` and keep smoothed RTT, jitter (RFC 3550), min/max and lost pings per peer.
- **Client-side prediction & rollback (`ClientPredictor`, `ClientPrediction`, `ServerInputs`):** fixed-step input history buffer, server reconciliation, deterministic replay, and `Garnet::Diagnostics` counters (`:net_reconciliations`, `:net_rollbacks`, `:net_replayed_ticks`). `ClientPrediction` and `ServerInputs` are the plugins that wire it to an `Endpoint`. See [Prediction](#prediction).
- **Shared-state check (`SharedState`):** finds game code that keeps process-wide state, which in-process peers would share. See [Shared process-wide state](#shared-process-wide-state).

Channels 16 to 31 are reserved for garnet-net (`CHANNEL_SNAPSHOT`, `CHANNEL_SNAPSHOT_ACK`, `CHANNEL_PING`, `CHANNEL_INPUT`).

Run the headless multiplayer demo with `crystal run examples/multiplayer_arena.cr`. It runs a server and two predicted clients as `PeerSession` peers over a lossy network with an outage and a latency spike, and prints each peer's bandwidth, RTT, jitter and rollbacks.

## Snapshots

`ServerReplication` sends `SnapshotEncoding::Compact` snapshots by default:

- **Encoding.** `CompactSnapshot` writes entity ids gap-coded, components by
  codec index, a bitmask of the fields present, and each value by its
  `Field`. A codec without fields still works; it sends each changed field's
  name and a tagged value.
- **Quantization.** A field like `Field.quantized("x", 0.01)` is rounded on
  capture, on the server too, so the server's baselines hold exactly what
  clients rebuild and an unchanged position never resends. A small move costs
  about one byte.
- **Acknowledged baselines.** Snapshots go unreliably on `CHANNEL_SNAPSHOT`
  and are sequenced: a client drops one older than what it has. The client
  acknowledges the newest one it applied on `CHANNEL_SNAPSHOT_ACK`. The
  server encodes each delta against the newest acknowledged snapshot, or
  sends a full one when there's none or it has fallen out of the server's
  `history`. A lost snapshot is never resent; the next one covers it. While a
  client has acknowledged the current state, nothing is sent.
- **Reading.** The client decodes each snapshot against the baseline it names
  and applies the difference from what it has. `CompactSnapshot.decode`
  turns any compact snapshot into a readable `SnapshotDelta` for inspection,
  and `SnapshotEncoding::Json` keeps the old JSON-on-`CHANNEL_REL` path for
  debugging on the wire.

`bench/snapshot_bandwidth.cr` measures snapshot traffic (deltas plus acks,
wire bytes with framing) on the arena example. The setup is 4 clients, 32
circling bots, 30 Hz snapshots and 10% loss:

| Encoding | Bytes/s per client |
| --- | --- |
| JSON on the reliable channel (before) | 100,219 |
| Compact, lossless `f64` fields | 27,443 |
| Compact, positions quantized to 1 cm | 8,975 |

JSON also pays for retransmissions. The compact encoding is about 11 times
smaller with quantized positions.

## Prediction

`ClientPrediction(TInput, TState)` predicts the client's own entity, its
avatar. The avatar carries a replicated `InputAck`.

1. **Sample and predict.** Each fixed tick it samples input, steps the
   predicted state and buffers the input.
2. **Send.** The inputs the server hasn't acknowledged, the last
   `redundancy` of them, go out on the unreliable `CHANNEL_INPUT`.
3. **Reconcile.** When the server's `InputAck` advances, or the server moves
   the avatar on its own, it rolls back to the server's state and replays
   the buffered inputs.
4. **Smooth.** With a `blend` function, a correction eases in over
   `smoothing_ticks`. The display moves from the old predicted path, which
   still follows input, to the corrected one, so corrections never
   teleport.

`ServerInputs(TInput)` is the server half. It applies each client's inputs
in tick order, skips ticks that never arrived, and sets the avatar's
`InputAck`. Write the shown state with `write_display` to a component that
isn't replicated. `spec/client_prediction_spec.cr` tests both plugins over
lossy, reordering and duplicating links, with a server-side knockback and an
outage.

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
timeline = session.record_stats(rate: 10.0, seconds: 30.0) # a stats ring buffer for scrubbing
session.run(8.0)

session.stats.each { |stats| puts stats.to_json }      # RTT, ping jitter, loss, bytes/s per channel, entity counts
session.divergences(registry, session.peer(1_u32))     # entities whose replicated fields differ
session.diff(registry, 101_u32, session.peer(1_u32))   # one entity, field by field
timeline.at(4.2)                                       # every peer's stats as of 4.2 s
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
- **Inspection.** `PeerStats` (`#to_json`) has, per peer:
  - RTT from reliable ACKs, and `Ping`'s RTT, jitter and lost pings per peer
    (sessions ping every `ping_interval`, 0.25 s by default);
  - packets lost out and in, duplicates and retransmissions;
  - bytes, and bytes per second, per channel;
  - the replicated entity count;
  - `PredictionStats` and `InputStats` when the World has them.

  `EntityDiff` compares one entity's replicated components between the
  server and a client through the `ReplicationRegistry` codecs, with a
  numeric tolerance for quantization.
- **Timeline.** `session.record_stats(rate: 10.0, seconds: 30.0)` keeps a
  `StatsTimeline`: a ring buffer of every peer's `PeerStats`, sampled on a
  fixed grid. Scrub it with `#at(time)`, plot it with
  `#series(peer) { |stats| ... }`, and slice it with `#between`.

A packet sent during a step reaches its receiver at the next step at the
earliest.

`spec/peer_session_spec.cr` runs a small replicated game (circling bots,
predicted players driven by input tapes) with 1 server and 3 clients over
lossy, duplicating, capped links with an outage and a latency spike, and
checks that every client converges to the server, that rollbacks happen
where inputs were lost, and that a seed always gives the same results,
serially or on `Jobs` workers.

## Shared process-wide state

Every peer is a World in one process. Game code that keeps state outside the
World (class variables, constants that hold containers, singletons) shares
one copy between the server and all clients, and the session stops being a
real test. Keep game state in the World.

`Garnet::Net::SharedState` (`require "garnet-net/shared_state"`) finds such
code. It parses source with Crystal's own parser and reports each finding
with its file, line and a stable code:

| Code | What it catches |
| --- | --- |
| `class_var_write` | Assigning a class variable inside a method. |
| `class_var_mutation` | Mutating a class variable (`<<`, `[]=`, setters, `!` methods, …). |
| `constant_mutation` | Mutating a constant at run time (`CACHE[k] = v`). |
| `class_state_write` | Writing through a type (`Game.score = 1`, `Game.instance.lives -= 1`). |
| `class_property` | Declaring `class_property` or `class_setter` (a warning). |

Top-level and class-body code runs once at startup, the same for every peer,
so it isn't reported. The check can't see writes hidden behind a method call
(they're reported where the class variable is written), state in C libraries
or thread locals, or module instance variables. A type named in
SCREAMING_CASE (`Digest::CRC32.update`) reads as a constant. Mark intended
process-wide state with `# garnet:shared-ok` on the line or the one above.

```sh
crystal run lib/garnet-net/tools/shared_state_check.cr -- src [--json] [--strict]
```

It exits 1 on errors (and, with `--strict`, warnings). The repository's
games (Jeepney Jam, Tideweave, Relay) come back clean.

A static check was chosen over a runtime one. Crystal can't enumerate class
variables at run time. Hashing them per World would mean reopening every
type with a macro and calling `#hash` on arbitrary values, which misses
mutations inside reference types and can have side effects. The parser sees
every write with its location, before the game runs.

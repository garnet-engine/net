module Garnet::Net
  # What a peer is in a session.
  enum Role
    Server
    Client
  end

  # A World's network connection, installed as a resource by `EndpointPlugin`.
  #
  # The plugin polls the transport once per frame, at the start of the
  # `Input` phase, and files packets by channel. Systems take the packets of
  # their channel with `#drain`, so several systems can share one transport.
  # A channel nobody drains keeps at most *max_queued* packets (the oldest
  # are dropped).
  #
  # The clock passed to `Transport#receive` advances by each frame's
  # duration, unless something else drives it with `#drive` (as
  # `PeerSession` does).
  class Endpoint
    getter peer : PeerId
    getter role : Role
    getter transport : Transport
    getter clock : Float64 = 0.0
    getter max_queued : Int32
    # Packets dropped because their channel's queue was full.
    getter overflowed : Int64 = 0_i64
    @queues = {} of Channel => Deque(Packet)
    @driven = false

    def initialize(@peer : PeerId, @role : Role, @transport : Transport, *, @max_queued : Int32 = 4096)
    end

    def server? : Bool
      @role.server?
    end

    def client? : Bool
      @role.client?
    end

    # Sets the transport clock for the next poll and stops the per-frame
    # advance.
    def drive(clock : Float64) : Nil
      @driven = true
      @clock = clock
    end

    # :nodoc:
    def advance(seconds : Float64) : Nil
      @clock += seconds unless @driven
    end

    # Receives every packet due at `#clock` into the channel queues.
    def poll : Nil
      @transport.receive(@clock).each do |packet|
        queue = (@queues[packet.channel] ||= Deque(Packet).new)
        if queue.size >= @max_queued
          queue.shift
          @overflowed += 1
        end
        queue << packet
      end
    end

    # Yields and removes the queued packets of *channel*, oldest first.
    def drain(channel : Channel, & : Packet ->) : Nil
      queue = @queues[channel]? || return
      until queue.empty?
        yield queue.shift
      end
    end

    # Packets waiting in *channel*.
    def queued(channel : Channel) : Int32
      @queues[channel]?.try(&.size) || 0
    end

    # Sends through the transport.
    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      @transport.send(to, payload, channel: channel, reliable: reliable)
    end

    # Peers the transport can reach now.
    def connected_peers : Array(PeerId)
      @transport.connected_peers
    end
  end

  # Installs an `Endpoint` resource and polls it each frame.
  class EndpointPlugin
    include Garnet::Plugin

    getter endpoint : Endpoint

    def initialize(@endpoint : Endpoint)
    end

    def build(world : Garnet::World) : Nil
      world.add_resource(@endpoint)
      endpoint = @endpoint
      world.schedule.add(:input, order: Int32::MIN, name: "net.receive") do |_, seconds|
        endpoint.advance(seconds.to_f64)
        endpoint.poll
      end
    end
  end

  # How `ServerReplication` sends snapshots.
  enum SnapshotEncoding
    # Binary (`CompactSnapshot`), quantized by each codec's `Field`s and
    # delta-compressed against the newest snapshot the client acknowledged,
    # on the unreliable `CHANNEL_SNAPSHOT`. A lost snapshot is never resent:
    # the next one is encoded against what the client has.
    Compact
    # Direct zero-JSON, zero-Hash binary delta replication backed by
    # `garnet-reflect` (`BinaryReplicator`), delta-compressed per peer against
    # each client's newest acknowledged tick on `CHANNEL_SNAPSHOT`.
    ReflectBinary
    # JSON (`SnapshotDelta#to_bytes`), delta-compressed against the last
    # snapshot sent, on the reliable ordered `CHANNEL_REL`. Readable on the
    # wire, for debugging; larger, and retransmitted when lost.
    Json
  end

  # Server half of snapshot replication: every *send_interval* fixed ticks,
  # captures the replicated entities and sends each connected client a
  # delta. Needs `EndpointPlugin`.
  #
  # With `SnapshotEncoding::Compact` (the default) each delta is against the
  # newest snapshot the client acknowledged on `CHANNEL_SNAPSHOT_ACK` (a
  # full snapshot until it has acknowledged one, or once that snapshot is
  # more than *history* sends old). Nothing is sent while a client has
  # acknowledged the current state. With `SnapshotEncoding::Json` each delta
  # is against the last snapshot sent, on the reliable `CHANNEL_REL`.
  #
  # *observer* gives a peer's `InterestObserver` for spatial interest
  # filtering; without it every client gets every entity.
  class ServerReplication
    include Garnet::Plugin

    getter registry : ReplicationRegistry
    getter send_interval : Int32
    getter encoding : SnapshotEncoding
    # Sent snapshots kept per client as possible baselines.
    getter history : Int32
    # Fixed ticks run so far; snapshots carry it.
    getter tick : UInt32 = 0_u32
    getter deltas_sent : Int64 = 0_i64
    # Deltas sent without a baseline.
    getter full_sent : Int64 = 0_i64
    getter bytes_sent : Int64 = 0_i64
    @baselines = {} of PeerId => WorldSnapshot
    @sent = {} of PeerId => Deque(WorldSnapshot)
    @acked = {} of PeerId => UInt32
    @observer : Proc(Garnet::World, PeerId, InterestObserver?)?
    @binary_replicator : BinaryReplicator

    def initialize(@registry : ReplicationRegistry, *, @send_interval : Int32 = 1,
                   @encoding : SnapshotEncoding = SnapshotEncoding::Compact, @history : Int32 = 64,
                   @observer : Proc(Garnet::World, PeerId, InterestObserver?)? = nil)
      raise ArgumentError.new("send_interval must be positive") if @send_interval < 1
      raise ArgumentError.new("history must be positive") if @history < 1
      @binary_replicator = BinaryReplicator.new(@registry)
    end

    def build(world : Garnet::World) : Nil
      world.plugin(EndpointPlugin)
      world.schedule.add(:fixed_update, order: Int32::MAX - 1000, name: "net.server_replication") { |current, _| replicate(current) }
    end

    # Forgets what *peer* has, so its next delta is a full snapshot.
    def forget(peer : PeerId) : Nil
      @baselines.delete(peer)
      @sent.delete(peer)
      @acked.delete(peer)
      @binary_replicator.forget_peer(peer)
    end

    # The snapshot the next delta to *peer* is encoded against: the newest
    # one it acknowledged (compact) or the last one sent (JSON).
    def baseline(peer : PeerId) : WorldSnapshot?
      if @encoding.json?
        @baselines[peer]?
      else
        tick = @acked[peer]? || return
        @sent[peer]?.try(&.find(&.tick.==(tick)))
      end
    end

    # The newest snapshot tick *peer* acknowledged (compact only).
    def acked(peer : PeerId) : UInt32?
      @acked[peer]?
    end

    private def replicate(world : Garnet::World) : Nil
      @tick &+= 1_u32
      endpoint = world.resource(Endpoint)
      receive_acks(endpoint)
      return unless @tick % @send_interval == 0
      shared = nil.as(WorldSnapshot?)
      endpoint.connected_peers.each do |peer|
        if @encoding.reflect_binary?
          send_reflect_binary(world, endpoint, peer)
          next
        end
        snapshot = if observer = @observer.try(&.call(world, peer))
                     @registry.capture(world, @tick, observer)
                   else
                     shared ||= @registry.capture(world, @tick)
                   end
        if @encoding.json?
          send_json(endpoint, peer, snapshot)
        else
          send_compact(endpoint, peer, snapshot)
        end
      end
    end

    private def send_reflect_binary(world : Garnet::World, endpoint : Endpoint, peer : PeerId) : Nil
      observer = @observer.try(&.call(world, peer))
      acked_tick = @acked[peer]? || 0_u32
      bytes, full, empty = @binary_replicator.capture_delta_for_peer(
        world, peer, @tick, acked_tick, history: @history, observer: observer
      )
      return if empty
      endpoint.send(peer, bytes, channel: CHANNEL_SNAPSHOT)
      count(bytes, full)
    end

    private def receive_acks(endpoint : Endpoint) : Nil
      endpoint.drain(CHANNEL_SNAPSHOT_ACK) do |packet|
        next unless packet.payload.size == 4
        tick = IO::ByteFormat::LittleEndian.decode(UInt32, packet.payload)
        @acked[packet.peer] = tick if tick > (@acked[packet.peer]? || 0_u32)
      end
    end

    private def send_json(endpoint : Endpoint, peer : PeerId, snapshot : WorldSnapshot) : Nil
      baseline = @baselines[peer]?
      delta = snapshot.diff(baseline)
      return if baseline && delta.empty?
      bytes = delta.to_bytes
      endpoint.send(peer, bytes, channel: CHANNEL_REL, reliable: true)
      @baselines[peer] = snapshot
      count(bytes, baseline.nil?)
    end

    private def send_compact(endpoint : Endpoint, peer : PeerId, snapshot : WorldSnapshot) : Nil
      baseline = baseline(peer)
      delta = snapshot.diff(baseline)
      return if baseline && delta.empty?
      bytes = CompactSnapshot.encode(@registry, delta, baseline)
      endpoint.send(peer, bytes, channel: CHANNEL_SNAPSHOT)
      sent = (@sent[peer] ||= Deque(WorldSnapshot).new)
      sent.shift if sent.size >= @history
      sent << snapshot
      count(bytes, baseline.nil?)
    end

    private def count(bytes : Bytes, full : Bool) : Nil
      @deltas_sent += 1
      @full_sent += 1 if full
      @bytes_sent += bytes.size
    end
  end

  # Client half of snapshot replication: applies the server's snapshots at
  # the start of each fixed tick. Needs `EndpointPlugin`.
  #
  # Reads both encodings. Compact snapshots (`CHANNEL_SNAPSHOT`) are
  # sequenced: one older than the newest applied, or a duplicate, is
  # dropped. Each is decoded against the applied snapshot it names as its
  # baseline (the newest *history* are kept); the client then applies the
  # difference between that result and what it has, and acknowledges the
  # newest snapshot it applied on `CHANNEL_SNAPSHOT_ACK`. JSON deltas
  # (`CHANNEL_REL`) are applied as they come.
  #
  # Don't change replicated components of entities the server owns on the
  # client: the client applies only what changed between snapshots, so a
  # local change stays until the server changes that field. Write
  # presentation state (see `ClientPrediction`) to other components.
  #
  # *on_spawn* creates the local entity for a newly replicated one (for
  # example to add rendering components); by default a bare entity.
  class ClientReplication
    include Garnet::Plugin

    getter registry : ReplicationRegistry
    getter history : Int32
    # Server tick of the newest applied snapshot.
    getter server_tick : UInt32 = 0_u32
    getter deltas_applied : Int64 = 0_i64
    # Compact snapshots dropped because a newer one was already applied.
    getter stale_dropped : Int64 = 0_i64
    # Compact snapshots dropped because their baseline was no longer kept.
    getter baseline_missing : Int64 = 0_i64
    @applied = Deque(WorldSnapshot).new
    @on_spawn : Proc(Garnet::World, EntitySnapshot, Garnet::Entity)?
    @binary_replicator : BinaryReplicator

    def initialize(@registry : ReplicationRegistry, *, @history : Int32 = 64,
                   @on_spawn : Proc(Garnet::World, EntitySnapshot, Garnet::Entity)? = nil)
      raise ArgumentError.new("history must be positive") if @history < 1
      @binary_replicator = BinaryReplicator.new(@registry)
    end

    def build(world : Garnet::World) : Nil
      world.plugin(EndpointPlugin)
      world.schedule.add(:fixed_update, order: Int32::MIN + 1000, name: "net.client_replication") { |current, _| apply(current) }
    end

    # The newest applied compact snapshot.
    def snapshot : WorldSnapshot?
      @applied.last?
    end

    private def apply(world : Garnet::World) : Nil
      spawn = @on_spawn.try { |hook| ->(snapshot : EntitySnapshot) { hook.call(world, snapshot) } }
      endpoint = world.resource(Endpoint)
      endpoint.drain(CHANNEL_REL) do |packet|
        delta = SnapshotDelta.from_bytes(packet.payload)
        @registry.apply_delta(world, delta, sender: packet.peer, on_spawn: spawn)
        @server_tick = delta.tick if delta.tick > @server_tick
        @deltas_applied += 1
      end
      received = nil.as(PeerId?)
      endpoint.drain(CHANNEL_SNAPSHOT) do |packet|
        received = packet.peer
        if BinaryReplicator.binary_snapshot?(packet.payload)
          apply_reflect_binary(world, packet)
        else
          apply_compact(world, packet, spawn)
        end
      end
      ack_tick = @applied.last?.try(&.tick) || @server_tick
      if (peer = received) && ack_tick > 0_u32
        ack = Bytes.new(4)
        IO::ByteFormat::LittleEndian.encode(ack_tick, ack)
        endpoint.send(peer, ack, channel: CHANNEL_SNAPSHOT_ACK)
      end
    end

    private def apply_reflect_binary(world : Garnet::World, packet : Packet) : Nil
      tick = BinaryReplicator.peek_tick(packet.payload) || return
      if tick <= @server_tick
        @stale_dropped += 1
        return
      end
      @binary_replicator.apply_delta(world, packet.payload, sender: packet.peer)
      @server_tick = tick
      @deltas_applied += 1
    end

    private def apply_compact(world : Garnet::World, packet : Packet, spawn : Proc(EntitySnapshot, Garnet::Entity)?) : Nil
      tick = CompactSnapshot.peek_tick(packet.payload) || return
      base_tick = CompactSnapshot.peek_base_tick(packet.payload) || return
      current = @applied.last?
      if current && tick <= current.tick
        @stale_dropped += 1
        return
      end
      baseline = nil.as(WorldSnapshot?)
      if base_tick != 0
        baseline = @applied.find(&.tick.==(base_tick))
        unless baseline
          @baseline_missing += 1
          return
        end
      end
      delta = CompactSnapshot.decode(@registry, packet.payload, baseline)
      full = (baseline || WorldSnapshot.new(0_u32)).apply(delta)
      @registry.apply_delta(world, full.diff(current), sender: packet.peer, on_spawn: spawn)
      @applied.shift if @applied.size >= @history
      @applied << full
      @server_tick = tick if tick > @server_tick
      @deltas_applied += 1
    end
  end
end

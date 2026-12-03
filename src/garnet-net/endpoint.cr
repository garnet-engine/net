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

  # Server half of snapshot replication: every *send_interval* fixed ticks,
  # captures the replicated entities and sends each connected client a
  # `SnapshotDelta` against the last snapshot sent to it, on the reliable
  # ordered `CHANNEL_REL`. Needs `EndpointPlugin`.
  #
  # *observer* gives a peer's `InterestObserver` for spatial interest
  # filtering; without it every client gets every entity.
  class ServerReplication
    include Garnet::Plugin

    getter registry : ReplicationRegistry
    getter send_interval : Int32
    # Fixed ticks run so far; snapshots carry it.
    getter tick : UInt32 = 0_u32
    getter deltas_sent : Int64 = 0_i64
    getter bytes_sent : Int64 = 0_i64
    @baselines = {} of PeerId => WorldSnapshot
    @observer : Proc(Garnet::World, PeerId, InterestObserver?)?

    def initialize(@registry : ReplicationRegistry, *, @send_interval : Int32 = 1,
                   @observer : Proc(Garnet::World, PeerId, InterestObserver?)? = nil)
      raise ArgumentError.new("send_interval must be positive") if @send_interval < 1
    end

    def build(world : Garnet::World) : Nil
      world.plugin(EndpointPlugin)
      world.schedule.add(:fixed_update, order: Int32::MAX - 1000, name: "net.server_replication") { |current, _| replicate(current) }
    end

    # Forgets what *peer* has, so its next delta is a full snapshot.
    def forget(peer : PeerId) : Nil
      @baselines.delete(peer)
    end

    # The last snapshot sent to *peer*.
    def baseline(peer : PeerId) : WorldSnapshot?
      @baselines[peer]?
    end

    private def replicate(world : Garnet::World) : Nil
      @tick &+= 1_u32
      return unless @tick % @send_interval == 0
      endpoint = world.resource(Endpoint)
      shared = nil.as(WorldSnapshot?)
      endpoint.connected_peers.each do |peer|
        snapshot = if observer = @observer.try(&.call(world, peer))
                     @registry.capture(world, @tick, observer)
                   else
                     shared ||= @registry.capture(world, @tick)
                   end
        baseline = @baselines[peer]?
        delta = snapshot.diff(baseline)
        next if baseline && delta.empty?
        bytes = delta.to_bytes
        endpoint.send(peer, bytes, channel: CHANNEL_REL, reliable: true)
        @baselines[peer] = snapshot
        @deltas_sent += 1
        @bytes_sent += bytes.size
      end
    end
  end

  # Client half of snapshot replication: applies the server's deltas from
  # `CHANNEL_REL` at the start of each fixed tick. Needs `EndpointPlugin`.
  #
  # *on_spawn* creates the local entity for a newly replicated one (for
  # example to add rendering components); by default a bare entity.
  class ClientReplication
    include Garnet::Plugin

    getter registry : ReplicationRegistry
    # Server tick of the newest applied delta.
    getter server_tick : UInt32 = 0_u32
    getter deltas_applied : Int64 = 0_i64
    @on_spawn : Proc(Garnet::World, EntitySnapshot, Garnet::Entity)?

    def initialize(@registry : ReplicationRegistry, *,
                   @on_spawn : Proc(Garnet::World, EntitySnapshot, Garnet::Entity)? = nil)
    end

    def build(world : Garnet::World) : Nil
      world.plugin(EndpointPlugin)
      world.schedule.add(:fixed_update, order: Int32::MIN + 1000, name: "net.client_replication") { |current, _| apply(current) }
    end

    private def apply(world : Garnet::World) : Nil
      spawn = @on_spawn.try { |hook| ->(snapshot : EntitySnapshot) { hook.call(world, snapshot) } }
      world.resource(Endpoint).drain(CHANNEL_REL) do |packet|
        delta = SnapshotDelta.from_bytes(packet.payload)
        @registry.apply_delta(world, delta, sender: packet.peer, on_spawn: spawn)
        @server_tick = delta.tick if delta.tick > @server_tick
        @deltas_applied += 1
      end
    end
  end
end

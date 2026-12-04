module Garnet::Net
  # One simulated peer of a `PeerSession`: a headless World with its own
  # resources, joined to the session's `SimulatedNetwork`.
  #
  # The World runs one fixed tick per frame, every `#tick_seconds` of
  # session time divided by `#time_scale` (so a scale above 1 runs fast, as
  # a drifting clock would). It has an `Endpoint` resource (installed by
  # `EndpointPlugin`) whose transport is `#transport`: a
  # `ReliableTransport` over the peer's `SimTransport` (`#wire`).
  class Peer
    getter id : PeerId
    getter role : Role
    getter world : Garnet::World
    getter wire : SimTransport
    getter transport : ReliableTransport
    getter endpoint : Endpoint
    getter tick_seconds : Float64
    # Ticks run so far.
    getter tick : UInt32 = 0_u32
    # Session time of the last tick.
    getter clock : Float64 = 0.0
    property time_scale : Float64 = 1.0
    # A paused peer runs no ticks (as a hung process would); its packets
    # wait in the inbox.
    property? paused = false
    @before_tick = [] of Proc(Peer, Nil)
    @tape : Garnet::Input::Tape? = nil

    # :nodoc:
    def initialize(@id : PeerId, @role : Role, @wire : SimTransport, @tick_seconds : Float64,
                   rto : Float64, adaptive_rto : Bool, ping_interval : Float64? = nil)
      @world = Garnet::World.new(fixed_seconds: @tick_seconds.to_f32)
      @transport = ReliableTransport.new(@wire, rto, adaptive_rto: adaptive_rto)
      @endpoint = Endpoint.new(@id, @role, @transport)
      @world.add_plugin(EndpointPlugin.new(@endpoint))
      ping_interval.try { |interval| @world.add_plugin(Ping.new(interval: interval)) }
    end

    # This peer's `Ping`, when the session pings.
    def ping : Ping?
      @world.resource?(Ping)
    end

    def server? : Bool
      @role.server?
    end

    def client? : Bool
      @role.client?
    end

    # Runs *block* before each of this peer's ticks, for input injection
    # and scripted gameplay.
    def before_tick(&block : Peer -> Nil) : Nil
      @before_tick << block
    end

    # Replays *tape* on this peer's `Garnet::Input::Devices`, one tape tick
    # per peer tick, starting with the next tick. The World needs
    # `Garnet::Input::Plugin`.
    def play(tape : Garnet::Input::Tape) : Nil
      devices = @world.resource?(Garnet::Input::Devices) ||
                raise ArgumentError.new("Peer #{@id} has no Garnet::Input::Devices; add Garnet::Input::Plugin first")
      devices.replay(tape)
      @tape = tape
    end

    # Whether a tape given to `#play` is still playing.
    def playing? : Bool
      @world.resource?(Garnet::Input::Devices).try(&.replaying?) || false
    end

    # Session time at which the next tick runs.
    def next_tick_at : Float64
      (@tick + 1).to_f64 * @tick_seconds / @time_scale
    end

    # Live replicated entities (those with a `NetId`).
    def replicated_entities : Int32
      count = 0
      @world.query(NetId) { |entity, _| count += 1 unless entity.dead? }
      count
    end

    # :nodoc:
    # Runs every tick due by session time *time*.
    def run_until(time : Float64) : Nil
      return if @paused
      while (at = next_tick_at) <= time + 1e-9
        run_tick(at)
      end
    end

    private def run_tick(at : Float64) : Nil
      @tick += 1
      @clock = at
      @wire.clock = at
      @endpoint.drive(at)
      @before_tick.each &.call(self)
      @world.frame(@world.schedule.fixed_seconds)
      @world.frame_boundary
    end
  end

  # Runs a server and several clients as headless Worlds in one process,
  # joined by a deterministic `SimulatedNetwork`.
  #
  # ```
  # session = Garnet::Net::PeerSession.new(seed: 7_u64)
  # session.add_server { |peer| peer.world.add_plugin(MyGame::Server.new) }
  # client = session.add_client(conditions: Garnet::Net::NetworkConditions.new(latency_ms: 80.0, loss_rate: 0.05)) do |peer|
  #   peer.world.add_plugin(MyGame::Client.new)
  # end
  # session.network.outage(client.id, at: 2.0, duration: 1.0)
  # session.run(5.0)
  # session.stats.each { |stats| puts stats.to_json }
  # ```
  #
  # `#step` advances session time by one tick (or any duration): scripted
  # network events due by then run, every peer runs the ticks due by then,
  # and the packets they sent go onto the network. A packet is visible to
  # its receiver at the next step at the earliest. Peers with the same tick
  # rate run in lockstep; others run at their own rate on the shared clock.
  #
  # Every peer gets a `Ping` (clients ping every *ping_interval* seconds;
  # `nil` turns it off), so stats have RTT and jitter. `#record_stats` keeps
  # a `StatsTimeline` of every peer's stats for timeline scrubbing.
  #
  # With `#jobs` set, peers step at once on the pool's workers. Each World
  # and transport is touched by one thread at a time, and the network is
  # only touched between steps, so the results match a serial run.
  # `#before_tick` hooks then run on worker threads too.
  class PeerSession
    getter network : SimulatedNetwork
    getter tick_seconds : Float64
    getter peers = [] of Peer
    # Session time.
    getter time : Float64 = 0.0
    # Steps run so far.
    getter steps : Int64 = 0_i64
    property jobs : Garnet::Jobs? = nil
    getter rto : Float64
    getter? adaptive_rto : Bool
    getter ping_interval : Float64?
    # The stats ring buffer, once `#record_stats` started one.
    getter timeline : StatsTimeline? = nil

    def initialize(*, seed : UInt64 = 1_u64, @tick_seconds : Float64 = 1.0 / 60.0,
                   @rto : Float64 = 0.1, @adaptive_rto : Bool = true,
                   default_conditions : NetworkConditions = NetworkConditions.new,
                   @ping_interval : Float64? = 0.25)
      raise ArgumentError.new("tick_seconds must be positive") unless @tick_seconds > 0.0
      @ping_interval.try { |interval| raise ArgumentError.new("ping_interval must be positive") unless interval > 0.0 }
      @network = SimulatedNetwork.new(seed, default_conditions)
    end

    # Adds the server, always peer `SERVER_PEER`. *setup* installs the
    # game into the peer's World.
    def add_server(*, tick_seconds : Float64 = @tick_seconds, & : Peer ->) : Peer
      raise ArgumentError.new("The session already has a server") if peer?(SERVER_PEER)
      peer = add_peer(SERVER_PEER, Role::Server, tick_seconds)
      yield peer
      peer
    end

    # Adds a client with the next free id. *conditions* sets its links to
    # and from every other peer (*up* and *down* set each direction).
    def add_client(*, conditions : NetworkConditions? = nil, up : NetworkConditions? = nil,
                   down : NetworkConditions? = nil, tick_seconds : Float64 = @tick_seconds, & : Peer ->) : Peer
      id = (@peers.max_of?(&.id) || SERVER_PEER) + 1
      id = 1_u32 if id == SERVER_PEER
      peer = add_peer(id, Role::Client, tick_seconds)
      up_link = up || conditions
      down_link = down || conditions
      if up_link || down_link
        @network.set_conditions(id, up: up_link || @network.default_conditions,
          down: down_link || @network.default_conditions)
      end
      yield peer
      peer
    end

    def peer?(id : PeerId) : Peer?
      @peers.find { |peer| peer.id == id }
    end

    def peer(id : PeerId) : Peer
      peer?(id) || raise KeyError.new("No peer #{id}")
    end

    def server : Peer
      peer(SERVER_PEER)
    end

    def clients : Array(Peer)
      @peers.select(&.client?)
    end

    # Advances session time by *seconds* (one tick by default).
    def step(seconds : Float64 = @tick_seconds) : Nil
      target = @time + seconds
      @network.advance(target)
      if pool = @jobs
        peers = @peers
        pool.parallel_for(peers.size, chunk_size: 1) do |range, _|
          range.each { |index| peers[index].run_until(target) }
        end
      else
        @peers.each(&.run_until(target))
      end
      @network.collect
      @time = target
      @steps += 1
      if (timeline = @timeline) && timeline.due?(@time)
        timeline.record(@time, @steps, stats)
      end
    end

    # Starts keeping every peer's stats in a ring buffer: *rate* samples
    # per second for the last *seconds*. The first sample is taken after
    # the next step. Replaces an earlier timeline.
    def record_stats(*, rate : Float64 = 10.0, seconds : Float64 = 30.0) : StatsTimeline
      @timeline = StatsTimeline.new(rate: rate, seconds: seconds)
    end

    # Stops sampling stats and drops the timeline.
    def stop_recording : Nil
      @timeline = nil
    end

    # Steps until session time has advanced by *seconds*.
    def run(seconds : Float64) : Nil
      ticks = (seconds / @tick_seconds).round.to_i
      run_ticks(ticks)
    end

    # Runs *count* steps of one tick each.
    def run_ticks(count : Int32) : Nil
      count.times { step }
    end

    # Steps until *condition* holds, at most *max_seconds* of session time.
    # Returns whether it held.
    def run_until(max_seconds : Float64, & : -> Bool) : Bool
      deadline = @time + max_seconds
      until yield
        return false if @time >= deadline - 1e-9
        step
      end
      true
    end

    # Per-peer statistics, in peer id order.
    def stats : Array(PeerStats)
      @peers.map { |peer| PeerStats.of(peer, @network) }
    end

    def stats(peer : Peer) : PeerStats
      PeerStats.of(peer, @network)
    end

    # Compares an entity's replicated components between the server and
    # *client*. See `EntityDiff`.
    def diff(registry : ReplicationRegistry, net_id : UInt32, client : Peer, *, tolerance : Float64 = 0.0) : EntityDiff
      EntityDiff.compare(registry, server.world, client.world, net_id, tolerance: tolerance)
    end

    # Diffs of every entity the server replicates, against *client*. Only
    # entities that differ are returned.
    def divergences(registry : ReplicationRegistry, client : Peer, *, tolerance : Float64 = 0.0) : Array(EntityDiff)
      ids = Set(UInt32).new
      [server.world, client.world].each do |world|
        world.query(NetId) { |entity, net_id| ids << net_id.id unless entity.dead? }
      end
      ids.to_a.sort!.compact_map do |id|
        diff = EntityDiff.compare(registry, server.world, client.world, id, tolerance: tolerance)
        diff unless diff.same?
      end
    end

    # Closes every peer's World and transport.
    def close : Nil
      @peers.each do |peer|
        peer.world.close
        peer.transport.close
      end
    end

    private def add_peer(id : PeerId, role : Role, tick_seconds : Float64) : Peer
      raise ArgumentError.new("tick_seconds must be positive") unless tick_seconds > 0.0
      peer = Peer.new(id, role, @network.attach(id), tick_seconds, @rto, @adaptive_rto, @ping_interval)
      @peers << peer
      @peers.sort_by!(&.id)
      peer
    end
  end
end

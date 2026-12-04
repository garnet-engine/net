require "../../src/garnet-net"

# A headless arena on `Garnet::Net::PeerSession`: a server and clients as
# headless Worlds in one process, over a lossy simulated network.
#
# Server-driven bots circle the arena; each client drives a player from an
# input tape, predicts it with `ClientPrediction` (smoothing corrections),
# and the server applies the inputs with `ServerInputs`. Snapshots are
# compact (positions quantized to 1 cm) unless *encoding* says JSON.
module MultiplayerArena
  TICK  = 1.0 / 60.0
  SPEED =  6.0
  BOUND = 20.0
  # Position quantum, shared by the simulation and the snapshot fields so
  # predicted and replicated positions agree exactly.
  STEP = 0.01

  struct Position < Garnet::Component
    getter x : Float64
    getter y : Float64

    def initialize(@x : Float64 = 0.0, @y : Float64 = 0.0)
    end
  end

  # What a client renders for its own player: the smoothed prediction.
  # Not replicated.
  struct Shown < Garnet::Component
    getter x : Float64
    getter y : Float64

    def initialize(@x : Float64 = 0.0, @y : Float64 = 0.0)
    end
  end

  struct Bot < Garnet::Component
    getter phase : Float64

    def initialize(@phase : Float64 = 0.0)
    end
  end

  struct Score < Garnet::Component
    getter points : Int32

    def initialize(@points : Int32 = 0)
    end
  end

  # One tick of stick input, -1..1 per axis, sent as one signed byte each.
  record Move, x : Int8, y : Int8 do
    def self.from_axes(x : Float32, y : Float32) : self
      new((x.clamp(-1_f32, 1_f32) * 127).round.to_i8, (y.clamp(-1_f32, 1_f32) * 127).round.to_i8)
    end
  end

  alias State = Tuple(Float64, Float64)

  INPUTS = Garnet::Net::InputCodec(Move).new(
    ->(move : Move, io : IO) { io.write_bytes(move.x); io.write_bytes(move.y); nil },
    ->(io : IO) { Move.new(io.read_bytes(Int8), io.read_bytes(Int8)) })

  def self.registry(*, quantize : Bool = true) : Garnet::Net::ReplicationRegistry
    registry = Garnet::Net::ReplicationRegistry.new
    position_fields = quantize ? [Garnet::Net::Field.quantized("x", STEP), Garnet::Net::Field.quantized("y", STEP)] : nil
    registry.register("position", Position,
      encode: ->(pos : Position) { {"x" => JSON::Any.new(pos.x), "y" => JSON::Any.new(pos.y)} },
      decode: ->(prev : Position?, patch : Hash(String, JSON::Any)) do
        Position.new(patch["x"]?.try(&.as_f) || prev.try(&.x) || 0.0, patch["y"]?.try(&.as_f) || prev.try(&.y) || 0.0)
      end,
      fields: position_fields)
    registry.register("score", Score,
      encode: ->(score : Score) { {"points" => JSON::Any.new(score.points.to_i64)} },
      decode: ->(prev : Score?, patch : Hash(String, JSON::Any)) do
        Score.new(patch["points"]?.try(&.as_i) || prev.try(&.points) || 0)
      end,
      fields: quantize ? [Garnet::Net::Field.int("points")] : nil)
    registry
  end

  def self.player_id(client : Garnet::Net::PeerId) : UInt32
    1000_u32 + client
  end

  def self.spawn_point(client : Garnet::Net::PeerId) : State
    {client * 3.0, client * -2.0}
  end

  def self.snap(value : Float64) : Float64
    (value / STEP).round.to_i64.to_f64 * STEP
  end

  # The deterministic movement the server simulates and clients predict.
  def self.step(state : State, move : Move) : State
    x = (state[0] + move.x / 127.0 * SPEED * TICK).clamp(-BOUND, BOUND)
    y = (state[1] + move.y / 127.0 * SPEED * TICK).clamp(-BOUND, BOUND)
    {snap(x), snap(y)}
  end

  def self.distance(a : State, b : State) : Float64
    Math.hypot(a[0] - b[0], a[1] - b[1])
  end

  def self.lerp(a : State, b : State, t : Float64) : State
    {a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t}
  end

  # The authoritative game.
  class Server
    include Garnet::Plugin

    getter tick = 0_u32

    # Bots freeze and scoring stops after *round_ticks*, so clients can
    # catch up with a still world.
    def initialize(@clients : Array(Garnet::Net::PeerId), @bots : Int32 = 6, @round_ticks : UInt32 = 360_u32)
    end

    def build(world : Garnet::World) : Nil
      @bots.times do |index|
        world.spawn(Garnet::Net::NetId.new((index + 1).to_u32), Bot.new(index * 0.9), Position.new)
      end
      @clients.each do |client|
        x, y = MultiplayerArena.spawn_point(client)
        world.spawn(Garnet::Net::NetId.new(MultiplayerArena.player_id(client), client),
          Position.new(x, y), Score.new, Garnet::Net::InputAck.new)
      end
      world.add_plugin(Garnet::Net::ServerInputs(Move).new(INPUTS,
        ->(current : Garnet::World, client : Garnet::Net::PeerId, move : Move) do
          entity = Garnet::Net::ReplicationRegistry.find(current, MultiplayerArena.player_id(client)) || return
          x, y = MultiplayerArena.step({entity[Position].x, entity[Position].y}, move)
          current.set(entity, Position.new(x, y))
          nil
        end))
      world.schedule.add(:fixed_update, order: 10, name: "arena.bots") { |current, _| bots(current) }
    end

    private def bots(world : Garnet::World) : Nil
      @tick += 1
      return if @tick > @round_ticks
      world.query(Bot) do |entity, bot|
        angle = bot.phase + @tick * 0.03
        world.set(entity, Position.new(12.0 * Math.cos(angle), 12.0 * Math.sin(angle)))
      end
      # A player scores while inside the centre circle.
      world.query(Garnet::Net::NetId, Position, Score) do |entity, _, pos, score|
        world.set(entity, Score.new(score.points + 1)) if pos.x * pos.x + pos.y * pos.y < 4.0 && @tick % 30 == 0
      end
    end
  end

  # One client's side: input, prediction and replication.
  def self.client_plugins(peer : Garnet::Net::Peer, registry : Garnet::Net::ReplicationRegistry) : Garnet::Net::ClientPrediction(Move, State)
    world = peer.world
    world.add_plugin(Garnet::Input::Plugin.new)
    world.add_plugin(Garnet::Net::ClientReplication.new(registry))
    world.add_plugin(Garnet::Net::ClientPrediction(Move, State).new(spawn_point(peer.id),
      codec: INPUTS,
      step: ->(state : State, move : Move) { step(state, move) },
      error: ->(a : State, b : State) { distance(a, b) },
      sample: ->(current : Garnet::World) do
        actions = current.resource(Garnet::Input::Actions)
        Move.from_axes(actions.axis(:move_x), actions.axis(:move_y))
      end,
      read_state: ->(_current : Garnet::World, entity : Garnet::Entity) { {entity[Position].x, entity[Position].y} },
      write_display: ->(current : Garnet::World, shown : State) do
        if entity = ReplicationRegistryHelper.player(current, peer.id)
          current.set(entity, Shown.new(*shown))
        end
        nil
      end,
      blend: ->(from : State, to : State, t : Float64) { lerp(from, to, t) },
      # Players act only while their tape plays, so the arena goes still.
      active: ->(current : Garnet::World) { current.resource(Garnet::Input::Devices).replaying? },
      smoothing_ticks: 8, history_limit: 600, tolerance: 1e-9))
  end

  # :nodoc:
  module ReplicationRegistryHelper
    def self.player(world : Garnet::World, client : Garnet::Net::PeerId) : Garnet::Entity?
      Garnet::Net::ReplicationRegistry.find(world, MultiplayerArena.player_id(client))
    end
  end

  def self.tape(index : Int32) : Garnet::Input::Tape
    Garnet::Input::Tape.build do |builder|
      keys = [Garnet::Input::Key::D, Garnet::Input::Key::S, Garnet::Input::Key::A, Garnet::Input::Key::W]
      8.times do |leg|
        key = keys[(leg + index) % 4]
        builder.press(key).wait(40 + 15 * ((leg + index) % 3)).release(key).wait(10)
      end
    end
  end

  # What a run produced.
  record Result,
    session : Garnet::Net::PeerSession,
    registry : Garnet::Net::ReplicationRegistry,
    server : Server,
    predictions : Hash(Garnet::Net::PeerId, Garnet::Net::ClientPrediction(Move, State)),
    converged : Bool do
    def predicted(client : Garnet::Net::PeerId) : State
      predictions[client].state
    end

    def authoritative(client : Garnet::Net::PeerId) : State
      entity = ReplicationRegistryHelper.player(session.server.world, client) || raise "No player #{client}"
      {entity[Position].x, entity[Position].y}
    end
  end

  # Builds a session: a server, *clients* clients on lossy links, a short
  # outage for the last client and a latency spike for everyone.
  def self.session(*, seed : UInt64 = 42_u64, clients : Int32 = 2, bots : Int32 = 6,
                   encoding : Garnet::Net::SnapshotEncoding = :compact, quantize : Bool = true,
                   send_interval : Int32 = 2) : Tuple(Garnet::Net::PeerSession, Garnet::Net::ReplicationRegistry, Server, Hash(Garnet::Net::PeerId, Garnet::Net::ClientPrediction(Move, State)))
    registry = registry(quantize: quantize)
    session = Garnet::Net::PeerSession.new(seed: seed, tick_seconds: TICK)
    ids = (1..clients).map(&.to_u32)
    server = Server.new(ids, bots)
    session.add_server do |peer|
      peer.world.add_plugin(server)
      peer.world.add_plugin(Garnet::Net::ServerReplication.new(registry, send_interval: send_interval, encoding: encoding))
    end
    link = Garnet::Net::NetworkConditions.new(latency_ms: 25.0, jitter_ms: 8.0, loss_rate: 0.1, reorder_rate: 0.05)
    predictions = {} of Garnet::Net::PeerId => Garnet::Net::ClientPrediction(Move, State)
    ids.each_with_index do |_, index|
      session.add_client(conditions: link) do |peer|
        predictions[peer.id] = client_plugins(peer, registry)
        peer.play(tape(index))
      end
    end
    session.network.outage(ids.last, at: 2.0, duration: 0.5)
    session.network.spike(150.0, at: 3.5, duration: 0.5)
    {session, registry, server, predictions}
  end

  # Runs the arena for *seconds*, then until every client matches the
  # server (at most 5 more seconds), printing a report to *io*.
  def self.run(*, seconds : Float64 = 6.0, seed : UInt64 = 42_u64, clients : Int32 = 2, io : IO? = STDOUT,
               jobs : Garnet::Jobs? = nil) : Result
    session, registry, server, predictions = session(seed: seed, clients: clients)
    session.jobs = jobs
    session.record_stats(rate: 10.0, seconds: 30.0)
    session.run(seconds)
    converged = session.run_until(5.0) do
      session.clients.all? do |client|
        session.divergences(registry, client).empty? &&
          predictions[client.id].state == ReplicationRegistryHelper.player(session.server.world, client.id).try { |entity| {entity[Position].x, entity[Position].y} }
      end
    end
    result = Result.new(session, registry, server, predictions, converged)
    report(result, io) if io
    result
  end

  def self.report(result : Result, io : IO) : Nil
    session = result.session
    io.puts "Arena: #{session.clients.size} clients, #{session.time.round(2)} s, converged: #{result.converged}"
    session.stats.each do |stats|
      out_rate, in_rate = stats.bytes_per_second
      line = "  peer #{stats.peer} (#{stats.role.to_s.downcase}): out #{out_rate.round} B/s, in #{in_rate.round} B/s"
      if ping = stats.ping[Garnet::Net::SERVER_PEER]?
        line += ", rtt #{(ping.rtt * 1000).round(1)} ms ± #{(ping.jitter * 1000).round(1)} ms, #{ping.lost} pings lost"
      end
      if prediction = stats.prediction
        line += ", #{prediction.metrics.rollbacks} rollbacks, #{prediction.smoothed_corrections} smoothed"
      end
      io.puts line
    end
    if timeline = session.timeline
      io.puts "  timeline: #{timeline.size} frames over #{(timeline.last?.try(&.time) || 0.0).round(1)} s"
    end
  end
end

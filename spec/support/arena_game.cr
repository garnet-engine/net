require "../../src/garnet-net"

# A tiny replicated game for `PeerSession` specs: server-driven bots that
# circle, then stop, plus one player per client that the client predicts
# from tape input and the server simulates authoritatively.
module ArenaGame
  TICK          = 1.0 / 60.0
  SPEED         =  6.0
  BOUND         = 20.0
  CHANNEL_INPUT = 3_u8
  # Inputs resent in every input packet, to survive loss.
  REDUNDANCY = 8
  # Bots stop moving after this server tick, so replication goes quiet.
  BOTS_STOP = 420_u32

  struct Pos < Garnet::Component
    getter x : Float64
    getter y : Float64

    def initialize(@x : Float64 = 0.0, @y : Float64 = 0.0)
    end
  end

  # Last client input tick the server applied to this player.
  struct Ack < Garnet::Component
    getter tick : UInt32

    def initialize(@tick : UInt32 = 0_u32)
    end
  end

  struct Bot < Garnet::Component
    getter phase : Float64

    def initialize(@phase : Float64 = 0.0)
    end
  end

  record Move, x : Float32, y : Float32

  alias State = Tuple(Float64, Float64)

  def self.registry : Garnet::Net::ReplicationRegistry
    registry = Garnet::Net::ReplicationRegistry.new
    registry.register("pos", Pos,
      encode: ->(pos : Pos) { {"x" => JSON::Any.new(pos.x), "y" => JSON::Any.new(pos.y)} },
      decode: ->(prev : Pos?, patch : Hash(String, JSON::Any)) do
        Pos.new(patch["x"]?.try(&.as_f) || prev.try(&.x) || 0.0, patch["y"]?.try(&.as_f) || prev.try(&.y) || 0.0)
      end)
    registry.register("ack", Ack,
      encode: ->(ack : Ack) { {"tick" => JSON::Any.new(ack.tick.to_i64)} },
      decode: ->(prev : Ack?, patch : Hash(String, JSON::Any)) do
        Ack.new(patch["tick"]?.try(&.as_i64.to_u32) || prev.try(&.tick) || 0_u32)
      end)
    registry
  end

  def self.player_id(client : Garnet::Net::PeerId) : UInt32
    100_u32 + client
  end

  def self.spawn_point(client : Garnet::Net::PeerId) : State
    {client * 3.0, client * -2.0}
  end

  # The deterministic movement both sides run.
  def self.step(state : State, move : Move) : State
    x = (state[0] + move.x * SPEED * TICK).clamp(-BOUND, BOUND)
    y = (state[1] + move.y * SPEED * TICK).clamp(-BOUND, BOUND)
    {x, y}
  end

  def self.distance(a : State, b : State) : Float64
    Math.hypot(a[0] - b[0], a[1] - b[1])
  end

  def self.encode_inputs(inputs : Enumerable(Garnet::Net::TickInput(Move))) : Bytes
    io = IO::Memory.new
    io.write_bytes(inputs.size.to_u16, IO::ByteFormat::LittleEndian)
    inputs.each do |input|
      io.write_bytes(input.tick, IO::ByteFormat::LittleEndian)
      io.write_bytes(input.input.x, IO::ByteFormat::LittleEndian)
      io.write_bytes(input.input.y, IO::ByteFormat::LittleEndian)
    end
    io.to_slice
  end

  def self.decode_inputs(bytes : Bytes) : Array(Garnet::Net::TickInput(Move))
    io = IO::Memory.new(bytes)
    count = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
    Array(Garnet::Net::TickInput(Move)).new(count) do
      tick = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      x = io.read_bytes(Float32, IO::ByteFormat::LittleEndian)
      y = io.read_bytes(Float32, IO::ByteFormat::LittleEndian)
      Garnet::Net::TickInput(Move).new(tick, Move.new(x, y))
    end
  end

  # Authoritative game: bots, players, and input processing.
  class Server
    include Garnet::Plugin

    getter tick = 0_u32
    # Inputs that never arrived, by client.
    getter skipped = Hash(Garnet::Net::PeerId, Int32).new(0)
    @pending = {} of Garnet::Net::PeerId => Hash(UInt32, Move)
    @last = {} of Garnet::Net::PeerId => UInt32

    def initialize(@clients : Array(Garnet::Net::PeerId))
    end

    def build(world : Garnet::World) : Nil
      4.times do |index|
        world.spawn(Garnet::Net::NetId.new((index + 1).to_u32), Bot.new(index * 1.5), Pos.new)
      end
      @clients.each do |client|
        x, y = ArenaGame.spawn_point(client)
        world.spawn(Garnet::Net::NetId.new(ArenaGame.player_id(client), client), Pos.new(x, y), Ack.new)
      end
      world.schedule.add(:fixed_update, order: 0, name: "arena.inputs") { |current, _| inputs(current) }
      world.schedule.add(:fixed_update, order: 10, name: "arena.bots") { |current, _| bots(current) }
    end

    private def inputs(world : Garnet::World) : Nil
      world.resource(Garnet::Net::Endpoint).drain(CHANNEL_INPUT) do |packet|
        last = @last[packet.peer]? || 0_u32
        pending = (@pending[packet.peer] ||= {} of UInt32 => Move)
        ArenaGame.decode_inputs(packet.payload).each do |input|
          pending[input.tick] = input.input if input.tick > last
        end
      end
      @pending.each do |client, pending|
        next if pending.empty?
        entity = Garnet::Net::ReplicationRegistry.find(world, ArenaGame.player_id(client)) || next
        state = {entity[Pos].x, entity[Pos].y}
        last = @last[client]? || 0_u32
        pending.keys.sort!.each do |tick|
          @skipped[client] += (tick - last - 1).to_i
          state = ArenaGame.step(state, pending[tick])
          last = tick
        end
        pending.clear
        @last[client] = last
        world.set(entity, Pos.new(*state))
        world.set(entity, Ack.new(last))
      end
    end

    private def bots(world : Garnet::World) : Nil
      @tick += 1
      if @tick == 150
        Garnet::Net::ReplicationRegistry.find(world, 4_u32).try(&.kill!)
      elsif @tick == 240
        world.spawn(Garnet::Net::NetId.new(5_u32), Bot.new(9.0), Pos.new)
      end
      return if @tick > BOTS_STOP
      world.query(Bot) do |entity, bot|
        angle = bot.phase + @tick * 0.05
        world.set(entity, Pos.new(10.0 * Math.cos(angle), 10.0 * Math.sin(angle)))
      end
    end
  end

  # Client game: reads tape input through `Garnet::Input::Actions`, predicts
  # its player, sends inputs, and reconciles against server acks.
  class Client
    include Garnet::Plugin

    getter predictor : Garnet::Net::ClientPredictor(Move, State)
    @sent = Deque(Garnet::Net::TickInput(Move)).new
    @last_ack = 0_u32

    def initialize(@peer : Garnet::Net::PeerId)
      @predictor = Garnet::Net::ClientPredictor(Move, State).new(ArenaGame.spawn_point(@peer),
        ->(state : State, move : Move) { ArenaGame.step(state, move) },
        ->(a : State, b : State) { ArenaGame.distance(a, b) }, tolerance: 1e-9, history_limit: 600)
    end

    def build(world : Garnet::World) : Nil
      world.schedule.add(:fixed_update, order: 10, name: "arena.reconcile") { |current, _| reconcile(current) }
      world.schedule.add(:fixed_update, order: 20, name: "arena.predict") { |current, _| predict(current) }
    end

    private def reconcile(world : Garnet::World) : Nil
      entity = Garnet::Net::ReplicationRegistry.find(world, ArenaGame.player_id(@peer)) || return
      ack = entity[Ack]?.try(&.tick) || return
      return unless ack > @last_ack
      @last_ack = ack
      @predictor.reconcile(ack, {entity[Pos].x, entity[Pos].y})
    end

    # While the tape plays, predicts a tick and sends the last few inputs.
    # Once the player is idle, only resends inputs the server hasn't acked.
    private def predict(world : Garnet::World) : Nil
      if world.resource(Garnet::Input::Devices).replaying?
        actions = world.resource(Garnet::Input::Actions)
        move = Move.new(actions.axis(:move_x), actions.axis(:move_y))
        tick, _ = @predictor.predict(move)
        @sent << Garnet::Net::TickInput(Move).new(tick, move)
        @sent.shift if @sent.size > REDUNDANCY
      end
      unacked = @sent.select { |input| input.tick > @last_ack }
      return if unacked.empty?
      endpoint = world.resource(Garnet::Net::Endpoint)
      endpoint.send(Garnet::Net::SERVER_PEER, ArenaGame.encode_inputs(unacked), channel: CHANNEL_INPUT)
    end
  end
end

require "./spec_helper"

# A one-dimensional runner: each tick's input moves the player by dx. The
# server knocks every player back at tick 150, which no client predicts.
private module Runner
  struct X < Garnet::Component
    getter value : Float64

    def initialize(@value : Float64 = 0.0)
    end
  end

  struct Shown < Garnet::Component
    getter value : Float64

    def initialize(@value : Float64 = 0.0)
    end
  end

  CODEC = Net::InputCodec(Float64).new(
    ->(dx : Float64, io : IO) { io.write_bytes(dx, IO::ByteFormat::LittleEndian); nil },
    ->(io : IO) { io.read_bytes(Float64, IO::ByteFormat::LittleEndian) })

  KNOCKBACK_TICK = 150
  KNOCKBACK      = 5.0
  SPEED          = 0.1

  def self.registry : Net::ReplicationRegistry
    registry = Net::ReplicationRegistry.new
    registry.register("x", X,
      encode: ->(x : X) { {"value" => JSON::Any.new(x.value)} },
      decode: ->(prev : X?, patch : Hash(String, JSON::Any)) { X.new(patch["value"]?.try(&.as_f) || prev.try(&.value) || 0.0) },
      fields: [Net::Field.f64("value")])
    registry
  end

  def self.player(world : Garnet::World, client : Net::PeerId) : Garnet::Entity?
    Net::ReplicationRegistry.find(world, 100_u32 + client)
  end

  def self.server(session : Net::PeerSession, registry : Net::ReplicationRegistry, clients : Array(Net::PeerId)) : Nil
    session.add_server do |peer|
      clients.each { |client| peer.world.spawn(Net::NetId.new(100_u32 + client, client), X.new, Net::InputAck.new) }
      peer.world.add_plugin(Net::ServerInputs(Float64).new(CODEC,
        ->(world : Garnet::World, client : Net::PeerId, dx : Float64) do
          entity = present!(player(world, client))
          world.set(entity, X.new(entity[X].value + dx))
          nil
        end))
      peer.world.add_plugin(Net::ServerReplication.new(registry))
      peer.before_tick do |current|
        next unless current.tick == KNOCKBACK_TICK
        clients.each do |client|
          entity = present!(player(current.world, client))
          current.world.set(entity, X.new(entity[X].value + KNOCKBACK))
        end
      end
    end
  end

  def self.client(peer : Net::Peer, registry : Net::ReplicationRegistry, *, smooth : Bool,
                  until_tick : Int32 = 300) : Net::ClientPrediction(Float64, Float64)
    peer.world.add_plugin(Net::ClientReplication.new(registry))
    peer.world.add_resource(Garnet::Diagnostics.new)
    plugin = Net::ClientPrediction(Float64, Float64).new(0.0,
      codec: CODEC,
      step: ->(x : Float64, dx : Float64) { x + dx },
      error: ->(a : Float64, b : Float64) { (a - b).abs },
      sample: ->(_world : Garnet::World) { SPEED },
      read_state: ->(_world : Garnet::World, entity : Garnet::Entity) { entity[X].value },
      write_display: ->(world : Garnet::World, shown : Float64) do
        player(world, peer.id).try { |entity| world.set(entity, Shown.new(shown)) }
        nil
      end,
      blend: smooth ? ->(a : Float64, b : Float64, t : Float64) { a + (b - a) * t } : nil,
      active: ->(_world : Garnet::World) { peer.tick <= until_tick },
      smoothing_ticks: 10, tolerance: 1e-9, history_limit: 600)
    peer.world.add_plugin(plugin)
  end
end

describe Net::InputCodec do
  it "round-trips a batch of consecutive ticks and rejects junk" do
    bytes = Runner::CODEC.encode_batch(41_u32, [0.5, -1.0, 2.0])
    got = [] of Tuple(UInt32, Float64)
    Runner::CODEC.decode_batch(bytes) { |tick, delta| got << {tick, delta} }
    got.should eq([{41_u32, 0.5}, {42_u32, -1.0}, {43_u32, 2.0}])
    expect_raises(IO::Error) { Runner::CODEC.decode_batch(Bytes[1, 3, 0]) { } }
  end
end

describe Net::ClientPrediction do
  it "predicts, reconciles a server-side correction, and smooths it out under lossy links" do
    registry = Runner.registry
    link = Net::NetworkConditions.new(latency_ms: 60.0, jitter_ms: 15.0, loss_rate: 0.1, reorder_rate: 0.1, duplicate_rate: 0.05)
    session = Net::PeerSession.new(seed: 9_u64, default_conditions: link)
    Runner.server(session, registry, [1_u32, 2_u32])
    smooth = nil.as(Net::ClientPrediction(Float64, Float64)?)
    snap = nil.as(Net::ClientPrediction(Float64, Float64)?)
    session.add_client { |peer| smooth = Runner.client(peer, registry, smooth: true) }
    session.add_client { |peer| snap = Runner.client(peer, registry, smooth: false) }
    smooth = present!(smooth)
    snap = present!(snap)

    # Record how far the shown position moves each tick.
    jumps = {1_u32 => [] of Float64, 2_u32 => [] of Float64}
    last = {1_u32 => 0.0, 2_u32 => 0.0}
    smoothing_seen = false
    400.times do
      session.step
      {1_u32 => smooth, 2_u32 => snap}.each do |id, plugin|
        jumps[id] << (plugin.display - last[id]).abs
        last[id] = plugin.display
      end
      smoothing_seen ||= smooth.smoothing?
    end
    session.run_until(3.0) do
      [1_u32, 2_u32].all? { |id| session.divergences(registry, session.peer(id)).empty? }
    end.should be_true

    [{1_u32, smooth}, {2_u32, snap}].each do |(id, plugin)|
      server_x = present!(Runner.player(session.server.world, id))[Runner::X].value
      # 300 inputs of 0.1 plus the knockback, no matter what was lost.
      server_x.should be_close(300 * Runner::SPEED + Runner::KNOCKBACK, 1e-6)
      plugin.state.should eq(server_x)
      plugin.display.should eq(server_x)
      plugin.last_ack.should eq(300_u32)
      plugin.predictor.metrics.rollbacks.should be >= 1
      plugin.stats.last_correction.should be > 0.0
      peer = session.peer(id)
      peer.world.resource(Garnet::Diagnostics).counters[:net_rollbacks].should eq(plugin.predictor.metrics.rollbacks)
      present!(Runner.player(peer.world, id))[Runner::Shown].value.should eq(server_x)
      present!(session.stats(peer).prediction).metrics.rollbacks.should eq(plugin.predictor.metrics.rollbacks)
    end
    present!(session.stats(session.server).inputs).last.should eq({1_u32 => 300_u32, 2_u32 => 300_u32})

    # The snapping client teleports by the knockback; the smoothing one
    # eases it over 10 ticks.
    jumps[2_u32].max.should be > Runner::KNOCKBACK
    smoothing_seen.should be_true
    smooth.stats.smoothed_corrections.should be >= 1
    snap.stats.smoothed_corrections.should eq(0)
    jumps[1_u32].max.should be < Runner::SPEED + Runner::KNOCKBACK / 10 + 0.05
    session.close
  end

  it "rolls back and replays when inputs are lost to an outage" do
    registry = Runner.registry
    session = Net::PeerSession.new(seed: 4_u64, default_conditions: Net::NetworkConditions.new(latency_ms: 30.0))
    Runner.server(session, registry, [1_u32])
    plugin = nil.as(Net::ClientPrediction(Float64, Float64)?)
    client = session.add_client { |peer| plugin = Runner.client(peer, registry, smooth: true, until_tick: 120) }
    plugin = present!(plugin)
    # A 1 s outage loses more inputs than the 8 resent with each packet.
    session.network.outage(client.id, at: 0.5, duration: 1.0)
    session.run(5.0)
    inputs = session.server.world.plugin(Net::ServerInputs(Float64))
    skipped = inputs.stats.skipped[client.id]
    skipped.should be > 0
    inputs.last(client.id).should eq(120_u32)
    plugin.predictor.metrics.rollbacks.should be >= 1
    plugin.predictor.metrics.replayed_ticks.should be > 0
    # The server never saw the lost inputs, and the client agrees.
    server_x = present!(Runner.player(session.server.world, client.id))[Runner::X].value
    server_x.should be_close((120 - skipped) * Runner::SPEED + Runner::KNOCKBACK, 1e-6)
    plugin.state.should eq(server_x)
    plugin.display.should eq(server_x)
    session.close
  end

  it "drops stale and duplicate inputs on the server and finds avatars by a custom finder" do
    session = Net::PeerSession.new(ping_interval: nil)
    applied = [] of Float64
    target = nil.as(Garnet::Entity?)
    session.add_server do |peer|
      target = peer.world.spawn(Net::NetId.new(7_u32, 9_u32), Net::InputAck.new)
      peer.world.add_plugin(Net::ServerInputs(Float64).new(Runner::CODEC,
        ->(_world : Garnet::World, _client : Net::PeerId, dx : Float64) { applied << dx; nil },
        avatar: ->(_world : Garnet::World, _client : Net::PeerId) { target }))
    end
    client = session.add_client { }
    client.endpoint.send(0_u32, Runner::CODEC.encode_batch(1_u32, [1.0, 2.0]), channel: Net::CHANNEL_INPUT)
    client.endpoint.send(0_u32, Runner::CODEC.encode_batch(1_u32, [1.0, 2.0]), channel: Net::CHANNEL_INPUT)
    session.step
    session.step
    client.endpoint.send(0_u32, Runner::CODEC.encode_batch(2_u32, [2.0, 3.0, 4.0]), channel: Net::CHANNEL_INPUT)
    client.endpoint.send(0_u32, Runner::CODEC.encode_batch(7_u32, [7.0]), channel: Net::CHANNEL_INPUT)
    client.endpoint.send(0_u32, Bytes[0xff, 0xff], channel: Net::CHANNEL_INPUT)
    session.step
    session.step
    applied.should eq([1.0, 2.0, 3.0, 4.0, 7.0])
    inputs = session.server.world.plugin(Net::ServerInputs(Float64))
    inputs.stats.skipped[client.id].should eq(2)
    inputs.stats.applied[client.id].should eq(5)
    present!(target)[Net::InputAck].tick.should eq(7_u32)
    JSON.parse(inputs.stats.to_json)["last"]["1"].as_i.should eq(7)
    session.close
  end

  it "validates its settings" do
    expect_raises(ArgumentError, /redundancy/) do
      Net::ClientPrediction(Float64, Float64).new(0.0, codec: Runner::CODEC,
        step: ->(x : Float64, dx : Float64) { x + dx }, error: ->(a : Float64, b : Float64) { (a - b).abs },
        sample: ->(_world : Garnet::World) { 0.0 },
        read_state: ->(_world : Garnet::World, _entity : Garnet::Entity) { 0.0 }, redundancy: 0)
    end
  end
end

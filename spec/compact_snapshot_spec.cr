require "./spec_helper"
require "./support/arena_game"

private struct Body < Garnet::Component
  getter x : Float64
  getter y : Float64
  getter hp : Int64
  getter name : String
  getter? alive : Bool
  getter spin : Float64

  def initialize(@x = 0.0, @y = 0.0, @hp = 100_i64, @name = "", @alive = true, @spin = 0.0)
  end
end

private def decode_body(prev : Body, patch : Hash(String, JSON::Any)) : Body
  Body.new(patch["x"]?.try(&.as_f) || prev.x, patch["y"]?.try(&.as_f) || prev.y,
    patch["hp"]?.try(&.as_i64) || prev.hp, patch["name"]?.try(&.as_s) || prev.name,
    patch["alive"]?.try(&.as_bool) || (!patch.has_key?("alive") && prev.alive?),
    patch["spin"]?.try(&.as_f) || prev.spin)
end

private def body_registry : Net::ReplicationRegistry
  registry = Net::ReplicationRegistry.new
  registry.register("body", Body,
    encode: ->(body : Body) do
      {"x" => JSON::Any.new(body.x), "y" => JSON::Any.new(body.y), "hp" => JSON::Any.new(body.hp),
       "name" => JSON::Any.new(body.name), "alive" => JSON::Any.new(body.alive?), "spin" => JSON::Any.new(body.spin)}
    end,
    decode: ->(prev : Body?, patch : Hash(String, JSON::Any)) { decode_body(prev || Body.new, patch) },
    fields: [Net::Field.quantized("x", 0.01), Net::Field.quantized("y", 0.01), Net::Field.int("hp"),
             Net::Field.string("name"), Net::Field.bool("alive"), Net::Field.f32("spin")])
  registry.register("pos", ArenaGame::Pos,
    encode: ->(pos : ArenaGame::Pos) { {"x" => JSON::Any.new(pos.x), "y" => JSON::Any.new(pos.y)} },
    decode: ->(prev : ArenaGame::Pos?, patch : Hash(String, JSON::Any)) do
      ArenaGame::Pos.new(patch["x"]?.try(&.as_f) || prev.try(&.x) || 0.0, patch["y"]?.try(&.as_f) || prev.try(&.y) || 0.0)
    end)
  registry
end

describe Net::Wire do
  it "round-trips varints, zigzag varints and strings" do
    io = IO::Memory.new
    [0_u64, 1_u64, 127_u64, 128_u64, 300_u64, UInt64::MAX].each { |value| Net::Wire.write_uvarint(io, value) }
    [0_i64, -1_i64, 1_i64, -64_i64, 64_i64, Int64::MIN, Int64::MAX].each { |value| Net::Wire.write_varint(io, value) }
    Net::Wire.write_string(io, "héllo")
    io.rewind
    Array.new(6) { Net::Wire.read_uvarint(io) }.should eq([0_u64, 1_u64, 127_u64, 128_u64, 300_u64, UInt64::MAX])
    Array.new(7) { Net::Wire.read_varint(io) }.should eq([0_i64, -1_i64, 1_i64, -64_i64, 64_i64, Int64::MIN, Int64::MAX])
    Net::Wire.read_string(io).should eq("héllo")
    expect_raises(IO::EOFError) { Net::Wire.read_uvarint(io) }

    small = IO::Memory.new
    Net::Wire.write_varint(small, -3_i64)
    small.size.should eq(1)
  end
end

describe Net::Field do
  it "normalizes values the way clients will see them" do
    Net::Field.quantized("x", 0.01).normalize(JSON::Any.new(1.23456)).as_f.should eq(123.0 * 0.01)
    Net::Field.quantized("x", 0.5).normalize(JSON::Any.new(2_i64)).as_f.should eq(2.0)
    Net::Field.f32("s").normalize(JSON::Any.new(0.1)).as_f.should eq(0.1_f32.to_f64)
    Net::Field.int("n").normalize(JSON::Any.new(7_i64)).as_i64.should eq(7)
    expect_raises(ArgumentError, /integer/) { Net::Field.int("n").normalize(JSON::Any.new(1.5)) }
    expect_raises(ArgumentError, /Bool/) { Net::Field.bool("b").normalize(JSON::Any.new(1_i64)) }
    expect_raises(ArgumentError, /String/) { Net::Field.string("s").normalize(JSON::Any.new(1_i64)) }
    expect_raises(ArgumentError, /step/) { Net::Field.quantized("x", 0.0) }
  end
end

describe Net::ReplicationRegistry do
  it "quantizes captures by the codec's fields and rejects undeclared ones" do
    registry = body_registry
    registry.codec_names.should eq(["net.input_ack", "body", "pos"])
    world = Garnet::World.new
    world.spawn(Net::NetId.new(1_u32), Body.new(1.23456, -0.004, name: "a", spin: 0.1))
    fields = registry.capture(world, 1_u32).entities[1_u32].components["body"]
    fields["x"].as_f.should eq(123.0 * 0.01)
    fields["y"].as_f.should eq(-0.0)
    fields["spin"].as_f.should eq(0.1_f32.to_f64)

    expect_raises(ArgumentError, /already registered/) do
      registry.register("pos", ArenaGame::Pos, encode: ->(_pos : ArenaGame::Pos) { {} of String => JSON::Any },
        decode: ->(_prev : ArenaGame::Pos?, _patch : Hash(String, JSON::Any)) { ArenaGame::Pos.new })
    end
    sloppy = Net::ReplicationRegistry.new
    sloppy.register("pos", ArenaGame::Pos,
      encode: ->(pos : ArenaGame::Pos) { {"x" => JSON::Any.new(pos.x), "z" => JSON::Any.new(1.0)} },
      decode: ->(_prev : ArenaGame::Pos?, _patch : Hash(String, JSON::Any)) { ArenaGame::Pos.new },
      fields: [Net::Field.f64("x")])
    other = Garnet::World.new
    other.spawn(Net::NetId.new(1_u32), ArenaGame::Pos.new)
    expect_raises(ArgumentError, /"z"/) { sloppy.capture(other, 1_u32) }
  end
end

describe Net::CompactSnapshot do
  it "round-trips spawns, changes and despawns against a baseline, smaller than JSON" do
    registry = body_registry
    world = Garnet::World.new
    a = world.spawn(Net::NetId.new(3_u32, 1_u32, Net::Authority::Client), Body.new(5.0, 5.0, name: "hero"), ArenaGame::Pos.new(1.5, 2.5))
    b = world.spawn(Net::NetId.new(9_u32), Body.new(-3.0, 0.0, hp: 40_i64))
    world.spawn(Net::NetId.new(12_u32), ArenaGame::Pos.new(7.0, 7.0))
    first = registry.capture(world, 10_u32)

    full = first.diff(nil)
    bytes = Net::CompactSnapshot.encode(registry, full, nil)
    Net::CompactSnapshot.peek_tick(bytes).should eq(10_u32)
    Net::CompactSnapshot.peek_base_tick(bytes).should eq(0_u32)
    decoded = Net::CompactSnapshot.decode(registry, bytes, nil)
    rebuilt = Net::WorldSnapshot.new(0_u32).apply(decoded)
    rebuilt.tick.should eq(10_u32)
    rebuilt.entities.should eq(first.entities)
    rebuilt.entities[3_u32].authority.should eq(Net::Authority::Client)
    rebuilt.entities[3_u32].owner.should eq(1_u32)

    world.set(a, Body.new(5.04, 4.98, name: "hero", alive: false))
    world.set(b, Body.new(-3.0, 0.0, hp: 35_i64))
    world.spawn(Net::NetId.new(20_u32), Body.new(1.0, 1.0))
    present!(Net::ReplicationRegistry.find(world, 12_u32)).kill!
    second = registry.capture(world, 12_u32)
    delta = second.diff(first)
    compact = Net::CompactSnapshot.encode(registry, delta, first)
    compact.size.should be < delta.to_bytes.size // 4

    expect_raises(ArgumentError, /baseline 10/) { Net::CompactSnapshot.decode(registry, compact, nil) }
    decoded = Net::CompactSnapshot.decode(registry, compact, rebuilt)
    decoded.base_tick.should eq(10_u32)
    decoded.despawned.should eq([12_u32])
    decoded.spawned.map(&.net_id).should eq([20_u32])
    decoded.changed[3_u32]["body"].keys.sort!.should eq(["alive", "x", "y"])
    decoded.changed[9_u32]["body"]["hp"].as_i64.should eq(35)
    rebuilt.apply(decoded).entities.should eq(second.entities)
  end

  it "costs about a byte per small quantized change" do
    registry = body_registry
    world = Garnet::World.new
    entity = world.spawn(Net::NetId.new(1_u32), Body.new(100.0, 100.0))
    before = registry.capture(world, 1_u32)
    world.set(entity, Body.new(100.05, 99.97))
    after = registry.capture(world, 2_u32)
    # format, tick, base, 0 despawned, 0 spawned, 1 changed, id gap,
    # 1 component, codec index, field mask, x, y.
    Net::CompactSnapshot.encode(registry, after.diff(before), before).size.should eq(12)
  end

  it "rejects bytes that aren't a compact snapshot" do
    Net::CompactSnapshot.peek_tick(Bytes[1, 2]).should be_nil
    Net::CompactSnapshot.peek_tick(Bytes.empty).should be_nil
    Net::CompactSnapshot.peek_tick(Bytes[Net::CompactSnapshot::FORMAT]).should be_nil
    expect_raises(ArgumentError) { Net::CompactSnapshot.decode(body_registry, "{}".to_slice, nil) }
  end
end

describe "compact replication" do
  it "acknowledges snapshots, deltas against the acked baseline and goes quiet when nothing changes" do
    registry = ArenaGame.registry
    session = Net::PeerSession.new(default_conditions: Net::NetworkConditions.new(latency_ms: 20.0), ping_interval: nil)
    replication = Net::ServerReplication.new(registry)
    mover = nil.as(Garnet::Entity?)
    session.add_server do |peer|
      mover = peer.world.spawn(Net::NetId.new(1_u32), ArenaGame::Pos.new)
      peer.world.spawn(Net::NetId.new(2_u32), ArenaGame::Pos.new(5.0, 5.0))
      peer.world.add_plugin(replication)
    end
    client = session.add_client(&.world.add_plugin(Net::ClientReplication.new(registry)))
    receiver = client.world.plugin(Net::ClientReplication)

    session.run_ticks(4)
    # Before the first ack comes back (20 ms each way, plus a step), every
    # send is a full snapshot.
    replication.full_sent.should eq(replication.deltas_sent)
    replication.full_sent.should be > 1
    session.run_ticks(6)
    replication.acked(client.id).should_not be_nil
    present!(replication.baseline(client.id)).tick.should eq(replication.acked(client.id))
    full = replication.full_sent

    # Idle: once the client acked the current state, nothing is sent.
    sent = replication.deltas_sent
    session.run_ticks(10)
    replication.deltas_sent.should eq(sent)

    10.times do |index|
      session.server.world.set(present!(mover), ArenaGame::Pos.new(index * 0.5, 1.0))
      session.step
    end
    session.run_ticks(10)
    replication.full_sent.should eq(full)
    present!(receiver.snapshot).entities.size.should eq(2)
    session.divergences(registry, client).should be_empty
    receiver.stale_dropped.should eq(0)

    # A forgotten client gets a full snapshot again.
    replication.forget(client.id)
    session.server.world.set(present!(mover), ArenaGame::Pos.new(-1.0, -1.0))
    session.run_ticks(10)
    replication.full_sent.should be > full
    session.divergences(registry, client).should be_empty
    session.close
  end

  it "converges over loss, duplication and reordering, spawning and despawning, with quantized fields" do
    registry = body_registry
    conditions = Net::NetworkConditions.new(latency_ms: 40.0, jitter_ms: 25.0, loss_rate: 0.3,
      reorder_rate: 0.3, duplicate_rate: 0.2)
    session = Net::PeerSession.new(seed: 5_u64, default_conditions: conditions)
    entities = [] of Garnet::Entity
    session.add_server do |peer|
      peer.world.add_plugin(Net::ServerReplication.new(registry, history: 8))
      peer.before_tick do |current|
        world = current.world
        tick = current.tick
        if tick < 200
          entities << world.spawn(Net::NetId.new(tick), Body.new(tick * 0.137, tick * -0.071, hp: tick.to_i64)) if tick % 10 == 1
          entities.each_with_index do |entity, index|
            next if entity.dead?
            if (index + tick) % 37 == 0
              entity.kill!
            else
              world.set(entity, Body.new(Math.sin(tick * 0.1 + index) * 10.0, Math.cos(tick * 0.07) * 10.0,
                hp: (100 - tick % 50).to_i64, name: "e#{index}", alive: tick.even?, spin: index * 0.3))
            end
          end
        end
      end
    end
    clients = Array.new(2) { session.add_client(&.world.add_plugin(Net::ClientReplication.new(registry, history: 8))) }
    session.run_ticks(220)
    session.run_until(5.0) { clients.all? { |client| session.divergences(registry, client).empty? } }.should be_true
    clients.each do |client|
      receiver = client.world.plugin(Net::ClientReplication)
      receiver.stale_dropped.should be > 0
      client.replicated_entities.should eq(session.server.replicated_entities)
    end
    session.close
  end

  it "recovers when the baseline the server picked is no longer kept by the client" do
    registry = ArenaGame.registry
    session = Net::PeerSession.new(ping_interval: nil)
    mover = nil.as(Garnet::Entity?)
    session.add_server do |peer|
      mover = peer.world.spawn(Net::NetId.new(1_u32), ArenaGame::Pos.new)
      peer.world.add_plugin(Net::ServerReplication.new(registry))
    end
    client = session.add_client(&.world.add_plugin(Net::ClientReplication.new(registry, history: 1)))
    receiver = client.world.plugin(Net::ClientReplication)
    # The client keeps only its newest snapshot, while the server still
    # encodes against an older acked one: those are dropped, the client
    # re-acks its newest, and the server catches up.
    30.times do |index|
      session.server.world.set(present!(mover), ArenaGame::Pos.new(index.to_f64, 0.0))
      session.step
    end
    session.run_ticks(5)
    receiver.baseline_missing.should be > 0
    session.divergences(registry, client).should be_empty
    session.close
  end
end

require "spec"
require "../src/garnet-net"

private struct NetPos < Garnet::Component
  getter x : Float64
  getter y : Float64

  def initialize(@x : Float64 = 0.0, @y : Float64 = 0.0)
  end
end

private struct NetScore < Garnet::Component
  getter points : Int32

  def initialize(@points : Int32 = 0)
  end
end

private def build_test_registry : Garnet::Net::ReplicationRegistry
  registry = Garnet::Net::ReplicationRegistry.new
  registry.register(
    "pos",
    NetPos,
    encode: ->(comp : NetPos) { {"x" => JSON::Any.new(comp.x), "y" => JSON::Any.new(comp.y)} },
    decode: ->(prev : NetPos?, patch : Hash(String, JSON::Any)) do
      x = patch["x"]?.try(&.as_f?) || prev.try(&.x) || 0.0
      y = patch["y"]?.try(&.as_f?) || prev.try(&.y) || 0.0
      NetPos.new(x, y)
    end
  )
  registry.register(
    "score",
    NetScore,
    encode: ->(comp : NetScore) { {"points" => JSON::Any.new(comp.points.to_i64)} },
    decode: ->(prev : NetScore?, patch : Hash(String, JSON::Any)) do
      pts = patch["points"]?.try(&.as_i?) || prev.try(&.points) || 0
      NetScore.new(pts)
    end
  )
  registry
end

private def find_by_net_id(world : Garnet::World, id : UInt32) : Garnet::Entity?
  found = nil.as(Garnet::Entity?)
  world.query(Garnet::Net::NetId) do |entity, net_id|
    found = entity if !entity.dead? && net_id.id == id
  end
  found
end

describe Garnet::Net do
  it "syncs two clients and an authoritative server over simulated-loss loopback with delta snapshots, RPCs, and zero desync" do
    registry = build_test_registry
    bus = Garnet::Net::LoopbackBus.new(Garnet::Net::NetworkConditions.new(
      latency_ms: 35.0, jitter_ms: 10.0, loss_rate: 0.15, reorder_rate: 0.10, seed: 1337_u64
    ))

    server_net = Garnet::Net::ReliableTransport.new(bus.attach(Garnet::Net::SERVER_PEER), rto: 0.05)
    c1_net = Garnet::Net::ReliableTransport.new(bus.attach(1_u32), rto: 0.05)
    c2_net = Garnet::Net::ReliableTransport.new(bus.attach(2_u32), rto: 0.05)

    server_world = Garnet::World.new
    c1_world = Garnet::World.new
    c2_world = Garnet::World.new

    e1 = server_world.spawn(Garnet::Net::NetId.new(10_u32, 1_u32), NetPos.new(0.0, 0.0), NetScore.new(0))
    e2 = server_world.spawn(Garnet::Net::NetId.new(20_u32, 2_u32), NetPos.new(5.0, 0.0), NetScore.new(0))

    server_rpcs = Garnet::Net::RpcRegistry.new
    c1_rpcs = Garnet::Net::RpcRegistry.new
    c2_rpcs = Garnet::Net::RpcRegistry.new
    c1_notices = [] of String
    c2_notices = [] of String

    server_rpcs.register("award_points") do |sender, args|
      pts = args["points"].as_i
      target = sender == 1_u32 ? e1 : e2
      server_world.set(target, NetScore.new(target[NetScore].points + pts))
      [1_u32, 2_u32].each do |peer|
        server_rpcs.call(server_net, peer, "score_notice", JSON.parse(%({"peer":#{sender},"points":#{pts}})))
      end
    end
    c1_rpcs.register("score_notice", server_only: true) { |_, args| c1_notices << "#{args["peer"]}:#{args["points"]}" }
    c2_rpcs.register("score_notice", server_only: true) { |_, args| c2_notices << "#{args["peer"]}:#{args["points"]}" }

    # Send reliable RPCs from both clients through lossy/reordered loopback
    c1_rpcs.call(c1_net, Garnet::Net::SERVER_PEER, "award_points", JSON.parse(%({"points":10})))
    c2_rpcs.call(c2_net, Garnet::Net::SERVER_PEER, "award_points", JSON.parse(%({"points":25})))

    baselines = {} of UInt32 => Garnet::Net::WorldSnapshot
    full_sizes = [] of Int32
    delta_sizes = [] of Int32

    40.times do |step|
      now = step * 0.05
      if step < 20
        server_world.set(e1, NetPos.new((step + 1) * 1.5, 0.0))
        server_world.set(e2, NetPos.new(5.0, (step + 1) * 0.5))
      end

      snap = registry.capture(server_world, step.to_u32)
      [1_u32, 2_u32].each do |peer|
        delta = snap.diff(baselines[peer]?)
        bytes = delta.to_bytes
        if baselines.has_key?(peer)
          delta_sizes << bytes.size unless delta.empty?
        else
          full_sizes << bytes.size
        end
        unless delta.empty?
          server_net.send(peer, bytes, channel: Garnet::Net::CHANNEL_REL, reliable: true)
          baselines[peer] = snap
        end
      end

      server_net.poll(now) do |pkt|
        server_rpcs.dispatch(pkt.peer, pkt.payload) if pkt.channel == Garnet::Net::CHANNEL_RPC
      end
      [{c1_net, c1_world, c1_rpcs}, {c2_net, c2_world, c2_rpcs}].each do |(net, world, rpcs)|
        net.poll(now) do |pkt|
          if pkt.channel == Garnet::Net::CHANNEL_RPC
            rpcs.dispatch(pkt.peer, pkt.payload)
          else
            delta = Garnet::Net::SnapshotDelta.from_bytes(pkt.payload)
            registry.apply_delta(world, delta)
          end
        end
      end
    end

    # Confirm loss actually occurred and reliable layer recovered cleanly
    bus.dropped_packets.should be > 0
    full_sizes.first.should be > delta_sizes.first

    # Zero desync between server and both clients on both entities and scores
    [c1_world, c2_world].each do |client_world|
      ce1 = find_by_net_id(client_world, 10_u32)
      ce2 = find_by_net_id(client_world, 20_u32)
      ce1.should_not be_nil
      ce2.should_not be_nil
      if ent1 = ce1
        ent1[NetPos].x.should be_close(30.0, 1e-6)
        ent1[NetScore].points.should eq(10)
      end
      if ent2 = ce2
        ent2[NetPos].y.should be_close(10.0, 1e-6)
        ent2[NetScore].points.should eq(25)
      end
    end

    c1_notices.sort!.should eq(["1:10", "2:25"])
    c2_notices.sort!.should eq(["1:10", "2:25"])
  end

  it "enforces spatial interest filtering and authority checks" do
    registry = build_test_registry
    world = Garnet::World.new
    near = world.spawn(
      Garnet::Net::NetId.new(1_u32, Garnet::Net::SERVER_PEER, Garnet::Net::Authority::Server),
      Garnet::Net::SpatialInterest.new(10_f32, 0_f32, 0_f32, 20_f32),
      NetPos.new(10.0, 0.0)
    )
    far = world.spawn(
      Garnet::Net::NetId.new(2_u32, Garnet::Net::SERVER_PEER, Garnet::Net::Authority::Server),
      Garnet::Net::SpatialInterest.new(500_f32, 0_f32, 0_f32, 20_f32),
      NetPos.new(500.0, 0.0)
    )
    near.should_not be_nil
    far.should_not be_nil

    observer = Garnet::Net::InterestObserver.new(1_u32, 0_f32, 0_f32, 0_f32, 50_f32)
    snap = registry.capture(world, 1_u32, observer)
    snap.entities.has_key?(1_u32).should be_true
    snap.entities.has_key?(2_u32).should be_false

    # Unauthorized client attempting to mutate server-owned entity is ignored
    tamper = Garnet::Net::SnapshotDelta.new(
      0_u32, 2_u32,
      changed: {1_u32 => {"pos" => {"x" => JSON::Any.new(999.0)}}}
    )
    registry.apply_delta(world, tamper, sender: 1_u32).should eq(0)
    near[NetPos].x.should eq(10.0)
  end

  it "reconciles client-side prediction via rollback and deterministic replay with Diagnostics metrics" do
    step = ->(pos : Float64, move_x : Float64) { pos + move_x * 0.5 }
    err_fn = ->(predicted : Float64, authoritative : Float64) { (predicted - authoritative).abs }
    predictor = Garnet::Net::ClientPredictor(Float64, Float64).new(0.0, step, err_fn, tolerance: 1e-4)

    # Client predicts 10 ticks moving right (+2.0 per tick -> +1.0 unit per tick)
    10.times { predictor.predict(2.0) }
    predictor.state.should be_close(10.0, 1e-6)

    # Server confirms tick 5 matches prediction -> no rollback
    predictor.reconcile(5_u32, 5.0).should be_false
    predictor.metrics.rollbacks.should eq(0)
    predictor.pending_inputs.should eq(5)

    # Server applies knockback at tick 7 (authoritative = 4.0 instead of predicted 7.0)
    # Predictor must roll back to 4.0 at tick 7 and replay ticks 8, 9, 10 (+3.0) -> 7.0!
    predictor.reconcile(7_u32, 4.0).should be_true
    predictor.state.should be_close(7.0, 1e-6)
    predictor.metrics.rollbacks.should eq(1)
    predictor.metrics.replayed_ticks.should eq(3)
    predictor.metrics.max_error.should be_close(3.0, 1e-6)

    diagnostics = Garnet::Diagnostics.new
    predictor.metrics.publish(diagnostics)
    diagnostics.counters[:net_rollbacks].should eq(1_i64)
    diagnostics.counters[:net_replayed_ticks].should eq(3_i64)
  end

  it "exchanges packets over real UdpTransport sockets and WebSocketTransport adapters" do
    a = Garnet::Net::UdpTransport.new(1_u32)
    b = Garnet::Net::UdpTransport.new(2_u32)
    begin
      a.register_peer(2_u32, "127.0.0.1", b.port)
      b.register_peer(1_u32, "127.0.0.1", a.port)
      a.send(2_u32, "ping".to_slice, channel: Garnet::Net::CHANNEL_REL)

      received = ""
      deadline = Time.instant + 2.seconds
      while received.empty? && Time.instant < deadline
        b.poll(0.0) { |pkt| received = String.new(pkt.payload) }
        sleep 1.millisecond if received.empty?
      end
      received.should eq("ping")
    ensure
      a.close
      b.close
    end

    sent = [] of String
    ws = Garnet::Net::WebSocketTransport.new(3_u32) { |peer, _ch, bytes, _rel| sent << "#{peer}:#{String.new(bytes)}"; nil }
    ws.send(0_u32, "hello-ws".to_slice)
    sent.should eq(["0:hello-ws"])
    ws.push_incoming(0_u32, "reply-ws".to_slice)
    got = [] of String
    ws.poll(0.0) { |pkt| got << String.new(pkt.payload) }
    got.should eq(["reply-ws"])
    ws.close
  end
end

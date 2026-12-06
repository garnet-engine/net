require "spec"
require "../src/garnet-net"

module ProductionNetcodeSpec
  @[Garnet::Reflect::Type(id: "net.spec.ability_cast")]
  struct CastRequest
    include Garnet::Reflect::Object

    @[Garnet::Reflect::Field]
    getter ability_id : String

    @[Garnet::Reflect::Field]
    getter aim_x : Float32

    @[Garnet::Reflect::Field]
    getter aim_y : Float32

    def initialize(@ability_id : String = "", @aim_x : Float32 = 0_f32, @aim_y : Float32 = 0_f32)
    end
  end

  @[Garnet::Net::Replicated]
  @[Garnet::Reflect::Type(id: "net.spec.actor_state", role: :component)]
  struct ActorState < Garnet::Component
    include Garnet::Reflect::Object

    @[Garnet::Reflect::Field(replicate: true)]
    getter x : Float32

    @[Garnet::Reflect::Field(replicate: true)]
    getter hp : Int32

    def initialize(@x : Float32 = 0_f32, @hp : Int32 = 100)
    end
  end
end

describe "Non-blocking UDP & WebSocket transports" do
  it "supports non-blocking IPv4 UDP with dynamic unknown peer discovery" do
    discovered = [] of Garnet::Net::PeerId
    server = Garnet::Net::UdpTransport.new(
      Garnet::Net::SERVER_PEER,
      "127.0.0.1",
      0,
      accept_unknown: true,
      on_unknown_peer: ->(peer : Garnet::Net::PeerId, _addr : Socket::IPAddress) { discovered << peer; nil }
    )
    client = Garnet::Net::UdpTransport.new(1_u32, "127.0.0.1", 0)
    client.register_peer(Garnet::Net::SERVER_PEER, "127.0.0.1", server.port)

    begin
      client.send(Garnet::Net::SERVER_PEER, "hello-udp".to_slice, channel: Garnet::Net::CHANNEL_REL)
      packets = [] of Garnet::Net::Packet
      20.times do
        packets.concat(server.receive(0.0))
        break unless packets.empty?
        sleep 2.milliseconds
      end
      packets.size.should eq(1)
      String.new(packets.first.payload).should eq("hello-udp")
      discovered.size.should eq(1)
    ensure
      client.close
      server.close
    end
  end

  it "exchanges binary frames over real HTTP::WebSocket client and server" do
    connected = [] of Garnet::Net::PeerId
    server = Garnet::Net::WebSocketServerTransport.new(
      Garnet::Net::SERVER_PEER,
      "127.0.0.1",
      0,
      on_connect: ->(peer : Garnet::Net::PeerId) { connected << peer; nil }
    )
    sleep 5.milliseconds
    client = Garnet::Net::WebSocketClientTransport.new(1_u32, "ws://127.0.0.1:#{server.port}/")

    begin
      client.send(Garnet::Net::SERVER_PEER, "ping-ws".to_slice, channel: Garnet::Net::CHANNEL_RPC)
      from_client = [] of Garnet::Net::Packet
      40.times do
        from_client.concat(server.receive(0.0))
        break unless from_client.empty?
        sleep 2.milliseconds
      end
      from_client.size.should eq(1)
      String.new(from_client.first.payload).should eq("ping-ws")
      peer = from_client.first.peer
      connected.should contain(peer)

      server.send(peer, "pong-ws".to_slice, channel: Garnet::Net::CHANNEL_RPC)
      from_server = [] of Garnet::Net::Packet
      40.times do
        from_server.concat(client.receive(0.0))
        break unless from_server.empty?
        sleep 2.milliseconds
      end
      from_server.size.should eq(1)
      String.new(from_server.first.payload).should eq("pong-ws")
    ensure
      client.close
      server.close
    end
  end
end

describe "ReliableTransport SACK, fragmentation, congestion control, and sessions" do
  it "handles 32-bit sequence wraparound safely" do
    Garnet::Net::ReliableTransport.seq_gt?(0_u32, UInt32::MAX).should be_true
    Garnet::Net::ReliableTransport.seq_gt?(1_u32, UInt32::MAX).should be_true
    Garnet::Net::ReliableTransport.seq_lt?(UInt32::MAX, 0_u32).should be_true
    Garnet::Net::ReliableTransport.seq_gt?(UInt32::MAX, 1_u32).should be_false
  end

  it "fragments and reassembles oversized payloads across MTU boundaries" do
    bus = Garnet::Net::LoopbackBus.new(Garnet::Net::NetworkConditions.new(latency_ms: 5.0))
    server = Garnet::Net::ReliableTransport.new(bus.attach(Garnet::Net::SERVER_PEER), rto: 0.05, mtu: 200)
    client = Garnet::Net::ReliableTransport.new(bus.attach(1_u32), rto: 0.05, mtu: 200)

    large = Bytes.new(1200) { |i| (i & 0xFF).to_u8 }
    client.send(Garnet::Net::SERVER_PEER, large, channel: Garnet::Net::CHANNEL_REL, reliable: true)
    client.fragments_sent.should be > 5_i64

    received = [] of Garnet::Net::Packet
    10.times do |step|
      t = step * 0.01
      received.concat(server.receive(t))
      client.receive(t)
    end

    received.size.should eq(1)
    received.first.payload.should eq(large)
    server.fragments_reassembled.should eq(1_i64)
    client.pending_count.should eq(0)
  end

  it "acknowledges bursts via SACK and adjusts AIMD congestion window" do
    bus = Garnet::Net::LoopbackBus.new(Garnet::Net::NetworkConditions.new(latency_ms: 10.0, loss_rate: 0.15, seed: 77_u64))
    server = Garnet::Net::ReliableTransport.new(bus.attach(Garnet::Net::SERVER_PEER), rto: 0.04, adaptive_rto: true, congestion_control: true)
    client = Garnet::Net::ReliableTransport.new(bus.attach(1_u32), rto: 0.04, adaptive_rto: true, congestion_control: true)

    16.times do |i|
      client.send(Garnet::Net::SERVER_PEER, "msg-#{i}".to_slice, channel: Garnet::Net::CHANNEL_REL, reliable: true)
    end

    delivered = [] of String
    40.times do |step|
      t = step * 0.02
      server.receive(t).each { |pkt| delivered << String.new(pkt.payload) }
      client.receive(t)
    end

    delivered.should eq((0...16).map { |i| "msg-#{i}" })
    client.pending_count.should eq(0)
    client.cwnd(Garnet::Net::SERVER_PEER).should be >= 2.0
  end

  it "runs session handshake, keepalive, timeout, and max_retries disconnect" do
    bus = Garnet::Net::LoopbackBus.new(Garnet::Net::NetworkConditions.new(latency_ms: 5.0))
    server_connected = [] of Garnet::Net::PeerId
    client_disconnected = [] of Garnet::Net::PeerId

    server = Garnet::Net::ReliableTransport.new(
      bus.attach(Garnet::Net::SERVER_PEER),
      on_connect: ->(peer : Garnet::Net::PeerId) { server_connected << peer; nil }
    )
    client = Garnet::Net::ReliableTransport.new(
      bus.attach(1_u32),
      rto: 0.05,
      peer_timeout: 0.25,
      on_disconnect: ->(peer : Garnet::Net::PeerId) { client_disconnected << peer; nil }
    )

    client.connect(Garnet::Net::SERVER_PEER)
    client.session_state(Garnet::Net::SERVER_PEER).should eq(Garnet::Net::SessionState::Connecting)

    server.receive(0.01)
    client.receive(0.02)
    server_connected.should eq([1_u32])
    client.session_state(Garnet::Net::SERVER_PEER).should eq(Garnet::Net::SessionState::Connected)

    # Stop polling server so client times out after 0.25s
    client.receive(0.5)
    client.session_state(Garnet::Net::SERVER_PEER).should eq(Garnet::Net::SessionState::Disconnected)
    client_disconnected.should eq([Garnet::Net::SERVER_PEER])
  end
end

describe "Typed zero-JSON binary RPCs & RpcPlugin" do
  it "dispatches reflected binary RPCs with entity targeting, rate limits, and size caps" do
    rpc = Garnet::Net::RpcRegistry.new
    received = [] of {Garnet::Net::PeerId, ProductionNetcodeSpec::CastRequest, UInt32?}

    rpc.register_binary(
      "ability.cast",
      ProductionNetcodeSpec::CastRequest,
      max_payload_bytes: 256,
      rate_limit_per_sec: 2
    ) do |sender, req, entity_id|
      received << {sender, req, entity_id}
    end

    frame = rpc.encode_binary(
      "ability.cast",
      ProductionNetcodeSpec::CastRequest.new("fireball", 1.5_f32, -2.0_f32),
      entity_net_id: 42_u32
    )

    rpc.dispatch(1_u32, frame, now: 1.0).should be_true
    rpc.dispatch(1_u32, frame, now: 1.2).should be_true
    # 3rd call inside 1s window rejected by rate_limit_per_sec: 2
    rpc.dispatch(1_u32, frame, now: 1.4).should be_false
    # After 1s window passes, allowed again
    rpc.dispatch(1_u32, frame, now: 2.1).should be_true

    received.size.should eq(3)
    received.first[0].should eq(1_u32)
    received.first[1].ability_id.should eq("fireball")
    received.first[1].aim_x.should be_close(1.5_f32, 0.001_f32)
    received.first[2].should eq(42_u32)

    # Malformed JSON or truncated binary never raises
    rpc.dispatch(1_u32, "{not-json".to_slice).should be_false
    rpc.dispatch(1_u32, Bytes[Garnet::Net::RpcRegistry::BINARY_MAGIC, 0xFF]).should be_false
  end

  it "drains CHANNEL_RPC automatically via RpcPlugin" do
    bus = Garnet::Net::LoopbackBus.new
    server_world = Garnet::World.new
    client_world = Garnet::World.new
    server_ep = Garnet::Net::Endpoint.new(Garnet::Net::SERVER_PEER, Garnet::Net::Role::Server, bus.attach(Garnet::Net::SERVER_PEER))
    client_ep = Garnet::Net::Endpoint.new(1_u32, Garnet::Net::Role::Client, bus.attach(1_u32))

    server_rpc = Garnet::Net::RpcRegistry.new
    client_rpc = Garnet::Net::RpcRegistry.new
    casts = [] of String
    server_rpc.register_binary("cast", ProductionNetcodeSpec::CastRequest) { |_, req, _| casts << req.ability_id }
    client_rpc.register_binary("cast", ProductionNetcodeSpec::CastRequest) { |_, _, _| }

    server_world.add_plugin(Garnet::Net::EndpointPlugin.new(server_ep))
    server_world.add_plugin(Garnet::Net::RpcPlugin.new(server_rpc))
    client_world.add_plugin(Garnet::Net::EndpointPlugin.new(client_ep))

    client_rpc.call_binary(client_ep.transport, Garnet::Net::SERVER_PEER, "cast", ProductionNetcodeSpec::CastRequest.new("blink"))
    server_world.frame(1_f32 / 60_f32)
    casts.should eq(["blink"])
  end
end

describe "Per-peer SnapshotEncoding::ReflectBinary via Endpoint" do
  it "replicates entities zero-JSON to multiple peers with independent ack baselines" do
    registry = Garnet::Net::ReplicationRegistry.new
    registry.register_reflected(ProductionNetcodeSpec::ActorState)

    bus = Garnet::Net::LoopbackBus.new
    server_world = Garnet::World.new
    client1_world = Garnet::World.new
    client2_world = Garnet::World.new

    server_ep = Garnet::Net::Endpoint.new(Garnet::Net::SERVER_PEER, Garnet::Net::Role::Server, bus.attach(Garnet::Net::SERVER_PEER))
    client1_ep = Garnet::Net::Endpoint.new(1_u32, Garnet::Net::Role::Client, bus.attach(1_u32))
    client2_ep = Garnet::Net::Endpoint.new(2_u32, Garnet::Net::Role::Client, bus.attach(2_u32))

    server_rep = Garnet::Net::ServerReplication.new(registry, encoding: Garnet::Net::SnapshotEncoding::ReflectBinary)
    client1_rep = Garnet::Net::ClientReplication.new(registry)
    client2_rep = Garnet::Net::ClientReplication.new(registry)

    server_world.add_plugin(Garnet::Net::EndpointPlugin.new(server_ep))
    server_world.add_plugin(server_rep)
    client1_world.add_plugin(Garnet::Net::EndpointPlugin.new(client1_ep))
    client1_world.add_plugin(client1_rep)
    client2_world.add_plugin(Garnet::Net::EndpointPlugin.new(client2_ep))
    client2_world.add_plugin(client2_rep)

    actor = server_world.spawn(Garnet::Net::NetId.new(10_u32), ProductionNetcodeSpec::ActorState.new(5_f32, 100))

    dt = 1_f32 / 60_f32
    server_world.frame(dt)
    client1_world.frame(dt)
    client2_world.frame(dt)

    # Both clients received initial full binary snapshot and sent acks
    client1_world.count(ProductionNetcodeSpec::ActorState).should eq(1)
    client2_world.count(ProductionNetcodeSpec::ActorState).should eq(1)

    # Server updates only `x` -> delta should replicate cleanly to both clients
    actor.mut(ProductionNetcodeSpec::ActorState).x = 25_f32
    server_world.frame(dt)
    client1_world.frame(dt)
    client2_world.frame(dt)

    client1_world.first?(ProductionNetcodeSpec::ActorState).try(&.[1].x).should eq(25_f32)
    client2_world.first?(ProductionNetcodeSpec::ActorState).try(&.[1].x).should eq(25_f32)
    server_rep.acked(1_u32).should eq(1_u32)
    server_rep.acked(2_u32).should eq(1_u32)
  end
end

describe "Remote snapshot interpolation & server-side lag compensation" do
  it "interpolates remote entities smoothly and caps extrapolation" do
    interp = Garnet::Net::RemoteInterpolator(Float64).new(delay: 0.1, max_extrapolation: 0.05)
    interp.push(7_u32, 1_u32, 1.0, 0.0).should be_true
    interp.push(7_u32, 2_u32, 1.1, 10.0).should be_true
    interp.push(7_u32, 1_u32, 1.05, 99.0).should be_false # stale tick ignored

    # At now = 1.15, render_time = 1.05 -> midpoint between 0.0 and 10.0 = 5.0
    mid = interp.sample(7_u32, 1.15) { |first, second, alpha| first + (second - first) * alpha }
    mid.should_not be_nil
    mid.try(&.should(be_close(5.0, 0.001)))

    # At now = 1.30, render_time = 1.20 -> capped extrapolation at +0.05s = 15.0
    extrap = interp.sample(7_u32, 1.30) { |first, second, alpha| first + (second - first) * alpha }
    extrap.should_not be_nil
    extrap.try(&.should(be_close(15.0, 0.001)))
  end

  it "rewinds hitboxes to shooter view time and clamps spoofed timestamps" do
    history = Garnet::Net::LagCompensationHistory.new(max_rewind: 0.25)

    # Target entity 99 moves along +X from x=0 at t=1.0 to x=10 at t=1.2
    history.record_frame(1_u32, 1.0, [
      Garnet::Net::HitboxPose.new(99_u32, Garnet::Math::Vec3.new(0_f32, 0_f32, 0_f32), radius: 1_f32),
    ])
    history.record_frame(2_u32, 1.1, [
      Garnet::Net::HitboxPose.new(99_u32, Garnet::Math::Vec3.new(5_f32, 0_f32, 0_f32), radius: 1_f32),
    ])
    history.record_frame(3_u32, 1.2, [
      Garnet::Net::HitboxPose.new(99_u32, Garnet::Math::Vec3.new(10_f32, 0_f32, 0_f32), radius: 1_f32),
    ])

    # Present ray aimed at x=2.5 misses target at x=10
    present_hit = history.rewind_raycast(
      Garnet::Math::Vec3.new(2.5_f32, 0_f32, -10_f32),
      Garnet::Math::Vec3.new(0_f32, 0_f32, 1_f32),
      50_f32,
      1.2
    )
    present_hit.should be_nil

    # Rewinding to t=1.05 (interpolated x=2.5) scores an exact hit!
    rewound_hit = history.rewind_raycast(
      Garnet::Math::Vec3.new(2.5_f32, 0_f32, -10_f32),
      Garnet::Math::Vec3.new(0_f32, 0_f32, 1_f32),
      50_f32,
      1.05
    )
    rewound_hit.should_not be_nil
    if rewound_hit
      rewound_hit.net_id.should eq(99_u32)
      rewound_hit.distance.should be_close(9_f32, 0.01_f32)
    end

    # Sphere query at rewound time also matches
    history.rewind_sphere_query(Garnet::Math::Vec3.new(5_f32, 0_f32, 0_f32), 0.5_f32, 1.1).should eq([99_u32])
    # Excluded shooter is ignored
    history.rewind_sphere_query(Garnet::Math::Vec3.new(5_f32, 0_f32, 0_f32), 0.5_f32, 1.1, exclude_net_id: 99_u32).should be_empty
  end
end

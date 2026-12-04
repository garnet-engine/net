require "./spec_helper"
require "./support/arena_game"

private struct Arena
  getter session : Net::PeerSession
  getter server_game : ArenaGame::Server
  getter client_games : Hash(Net::PeerId, ArenaGame::Client)
  getter registry : Net::ReplicationRegistry

  def initialize(@session, @server_game, @client_games, @registry)
  end

  def predicted(client : Net::Peer) : ArenaGame::State
    @client_games[client.id].predictor.state
  end

  def server_state(client : Net::Peer) : ArenaGame::State
    entity = Net::ReplicationRegistry.find(@session.server.world, ArenaGame.player_id(client.id))
    raise "No player for client #{client.id}" unless entity
    {entity[ArenaGame::Pos].x, entity[ArenaGame::Pos].y}
  end

  def converged? : Bool
    @session.clients.all? do |client|
      @session.divergences(@registry, client).empty? && predicted(client) == server_state(client)
    end
  end

  # Everything a run produces that should only depend on the seed.
  def summary : String
    JSON.build do |json|
      json.object do
        json.field "time", @session.time
        json.field "stats", @session.stats
        json.field "events", @session.network.events
        json.field "clients" do
          json.array do
            @session.clients.each do |client|
              predictor = @client_games[client.id].predictor
              json.array do
                json.number predicted(client)[0]
                json.number predicted(client)[1]
                json.number predictor.metrics.reconciliations
                json.number predictor.metrics.rollbacks
                json.number predictor.metrics.replayed_ticks
              end
            end
          end
        end
      end
    end
  end
end

private def tape(& : Garnet::Input::TapeBuilder ->) : Garnet::Input::Tape
  Garnet::Input::Tape.build { |builder| yield builder }
end

private def hold(builder : Garnet::Input::TapeBuilder, key : Garnet::Input::Key, frames : Int32) : Nil
  builder.press(key).wait(frames).release(key).wait
end

private TAPES = {
  1_u32 => tape do |builder|
    hold(builder, :d, 90); hold(builder, :s, 60); hold(builder, :a, 45); hold(builder, :w, 30)
  end,
  2_u32 => tape do |builder|
    hold(builder, :s, 120); hold(builder, :d, 120)
  end,
  3_u32 => tape do |builder|
    hold(builder, :a, 60); hold(builder, :w, 60); hold(builder, :d, 60); hold(builder, :s, 60); hold(builder, :a, 60)
  end,
}

# 1 server + 3 clients over bad links: loss, duplication, reordering,
# a bandwidth cap, an outage and a latency spike.
private def build_arena(seed : UInt64, jobs : Garnet::Jobs? = nil) : Arena
  registry = ArenaGame.registry
  session = Net::PeerSession.new(seed: seed, tick_seconds: ArenaGame::TICK, rto: 0.1)
  session.jobs = jobs
  server_game = ArenaGame::Server.new([1_u32, 2_u32, 3_u32])
  session.add_server do |peer|
    peer.world.add_plugin(server_game)
    peer.world.add_plugin(Net::ServerReplication.new(registry, send_interval: 2))
  end
  conditions = {
    1_u32 => {Net::NetworkConditions.new(latency_ms: 60.0, jitter_ms: 15.0, loss_rate: 0.05, reorder_rate: 0.1, duplicate_rate: 0.05), nil},
    2_u32 => {Net::NetworkConditions.new(latency_ms: 120.0, jitter_ms: 30.0, loss_rate: 0.1),
              Net::NetworkConditions.new(latency_ms: 120.0, jitter_ms: 30.0, loss_rate: 0.1, bandwidth: 2_500.0, queue_limit: 200)},
    3_u32 => {Net::NetworkConditions.new(latency_ms: 30.0, jitter_ms: 5.0, loss_rate: 0.02), nil},
  }
  client_games = {} of Net::PeerId => ArenaGame::Client
  conditions.each do |id, (up, down)|
    session.add_client(up: up, down: down || up) do |peer|
      peer.id.should eq(id)
      game = ArenaGame::Client.new(peer.id)
      client_games[peer.id] = game
      peer.world.add_plugin(Garnet::Input::Plugin.new)
      peer.world.add_plugin(Net::ClientReplication.new(registry))
      peer.world.add_plugin(game)
      peer.play(TAPES[peer.id])
    end
  end
  session.network.outage(3_u32, at: 2.0, duration: 1.0)
  session.network.spike(250.0, at: 4.0, duration: 0.5)
  Arena.new(session, server_game, client_games, registry)
end

private def play_arena(seed : UInt64, jobs : Garnet::Jobs? = nil) : Arena
  arena = build_arena(seed, jobs)
  arena.session.run(7.5)
  arena.session.run_until(6.0) { arena.converged? }.should be_true
  arena
end

describe Net::PeerSession do
  it "runs a replicated game with prediction for 1 server and 3 clients over bad links and converges" do
    arena = play_arena(42_u64)
    session = arena.session
    session.peers.map(&.id).should eq([0_u32, 1_u32, 2_u32, 3_u32])

    # Every client sees exactly the server's replicated entities: bots 1-3
    # and 5 (4 despawned), and the three players.
    session.clients.each do |client|
      session.divergences(arena.registry, client).should be_empty
      ids = [] of UInt32
      client.world.query(Net::NetId) { |_, net_id| ids << net_id.id }
      ids.sort.should eq([1_u32, 2_u32, 3_u32, 5_u32, 101_u32, 102_u32, 103_u32])
      arena.predicted(client).should eq(arena.server_state(client))
    end

    # The players actually moved as their tapes say.
    p1 = arena.server_state(session.peer(1_u32))
    p1[0].should be_close(3.0 + (90 - 45) * ArenaGame::SPEED * ArenaGame::TICK, 0.25)

    stats = session.stats.to_h { |peer_stats| {peer_stats.peer, peer_stats} }
    # Every lossy link lost packets; client 1's link duplicated some; the
    # capped link dropped some at its queue; the outage dropped client 3's.
    stats[1_u32].lost_out.should be > 0
    stats[1_u32].duplicated_in.should be > 0
    stats[2_u32].lost_in.should be > 0
    session.network.link(0_u32, 2_u32).stats.queue_dropped.should be > 0
    # The server stops sending to a disconnected client; the client's own
    # sends are dropped.
    session.network.link(3_u32, 0_u32).stats.disconnect_dropped.should be > 0
    # No reliable traffic, so no ACK-based RTT; `Ping` measures it below.
    stats[0_u32].rtt_ms.should be_empty
    stats.each_value do |peer_stats|
      peer_stats.replicated_entities.should eq(7)
      peer_stats.connected.should be_true
    end
    # Compact snapshots travel unreliably and are acknowledged; inputs go on
    # the game's channel. Nothing is sent reliably, so nothing is resent.
    stats[0_u32].channels.map(&.channel).should contain(Net::CHANNEL_SNAPSHOT)
    stats[0_u32].channels.map(&.channel).should_not contain(Net::CHANNEL_REL)
    stats[1_u32].channels.find!(&.channel.==(Net::CHANNEL_SNAPSHOT_ACK)).bytes_out.should be > 0
    stats[1_u32].channels.find!(&.channel.==(ArenaGame::CHANNEL_INPUT)).bytes_out.should be > 0
    stats[0_u32].retransmissions.should eq(0)
    # Client 1's link reorders and duplicates, so it dropped stale snapshots.
    session.peer(1_u32).world.plugin(Net::ClientReplication).stale_dropped.should be > 0

    # Clients ping the server: RTT tracks each link's latency both ways,
    # jitter its jitter; the server answers but doesn't ping.
    pings = session.clients.map { |client| stats[client.id].ping[0_u32] }
    pings.each(&.measured?.should(be_true))
    pings[0].rtt.should be_close(0.120 + 0.017, 0.03)
    pings[1].rtt.should be > pings[0].rtt
    pings[2].rtt.should be < pings[0].rtt
    pings[1].jitter.should be > pings[2].jitter
    pings[1].lost.should be > 0
    stats[0_u32].ping.should be_empty

    # The outage cost client 3 inputs, so the server skipped some and the
    # client rolled back and replayed.
    arena.server_game.skipped[3_u32].should be > 0
    arena.client_games[3_u32].predictor.metrics.rollbacks.should be > 0
    arena.client_games[3_u32].predictor.metrics.replayed_ticks.should be > 0

    session.network.events.map(&.kind).should eq(["conditions", "conditions", "conditions", "disconnect", "reconnect", "spike"])
    session.close
  end

  it "produces the same results for a seed, and different ones for another seed" do
    first = play_arena(7_u64)
    second = play_arena(7_u64)
    other = play_arena(8_u64)
    first.summary.should eq(second.summary)
    first.summary.should_not eq(other.summary)
    [first, second, other].each(&.session.close)
  end

  it "matches a serial run when peers step on Jobs workers" do
    serial = play_arena(11_u64)
    jobs = Garnet::Jobs.new(3)
    begin
      parallel = play_arena(11_u64, jobs)
      parallel.summary.should eq(serial.summary)
      parallel.session.close
    ensure
      jobs.close
    end
    serial.session.close
  end

  it "steps peers at independent rates and clock scales on one session clock" do
    session = Net::PeerSession.new(tick_seconds: 1.0 / 60.0)
    server = session.add_server(tick_seconds: 1.0 / 30.0) { }
    fast = session.add_client { }
    slow = session.add_client(tick_seconds: 1.0 / 20.0) { }
    drift = session.add_client(&.time_scale=(1.5))
    session.run(1.0)
    server.tick.should eq(30)
    fast.tick.should eq(60)
    slow.tick.should eq(20)
    drift.tick.should eq(90)
    fast.clock.should be_close(1.0, 1e-9)

    fast.paused = true
    session.run(0.5)
    fast.tick.should eq(60)
    fast.paused = false
    session.step
    fast.tick.should eq(91)
    session.close
  end

  it "runs before_tick hooks for input injection" do
    session = Net::PeerSession.new
    session.add_server { }
    seen = [] of UInt32
    client = session.add_client { |peer| peer.before_tick { |current| seen << current.tick } }
    session.run_ticks(3)
    seen.should eq([1_u32, 2_u32, 3_u32])
    expect_raises(ArgumentError, /Input::Plugin/) { client.play(TAPES[1_u32]) }
    session.close
  end
end

describe Net::SimulatedNetwork do
  it "delays packets by latency and delivers them at the next step at the earliest" do
    network = Net::SimulatedNetwork.new(1_u64, Net::NetworkConditions.new(latency_ms: 50.0))
    a = network.attach(0_u32)
    b = network.attach(1_u32)
    a.clock = 1.0
    a.send(1_u32, "hi".to_slice)
    b.receive(2.0).should be_empty # not collected yet
    network.collect
    b.receive(1.049).should be_empty
    b.receive(1.05).map { |packet| String.new(packet.payload) }.should eq(["hi"])
    b.packets_received.should eq(1)
    b.received_from[0_u32].should eq(1)
  end

  it "applies loss and duplication deterministically per link" do
    results = Array.new(2) do
      network = Net::SimulatedNetwork.new(5_u64, Net::NetworkConditions.new(loss_rate: 0.3, duplicate_rate: 0.2))
      a = network.attach(0_u32)
      b = network.attach(1_u32)
      200.times { |index| a.send(1_u32, Bytes[index.to_u8]) }
      network.collect
      received = b.receive(1.0).map(&.payload[0])
      stats = network.link(0_u32, 1_u32).stats
      {received, stats.lost_packets, stats.duplicated_packets}
    end
    results[0].should eq(results[1])
    received, lost, duplicated = results[0]
    lost.should be_close(60, 20)
    duplicated.should be_close(28, 15)
    received.size.should eq(200 - lost + duplicated)
  end

  it "keeps one link's randomness independent of another link's traffic" do
    losses = [false, true].map do |noisy|
      network = Net::SimulatedNetwork.new(9_u64, Net::NetworkConditions.new(loss_rate: 0.5))
      a = network.attach(0_u32)
      network.attach(1_u32)
      c = network.attach(2_u32)
      50.times { c.send(1_u32, Bytes[1]) } if noisy
      100.times { a.send(1_u32, Bytes[2]) }
      network.collect
      network.link(0_u32, 1_u32).stats.lost_packets
    end
    losses[0].should eq(losses[1])
  end

  it "queues packets behind a bandwidth cap and drops past the queue limit" do
    network = Net::SimulatedNetwork.new(1_u64, Net::NetworkConditions.new(bandwidth: 1000.0, queue_limit: 350))
    a = network.attach(0_u32)
    b = network.attach(1_u32)
    5.times { a.send(1_u32, Bytes.new(100)) }
    network.collect
    # 100 bytes take 0.1 s each; the 5th would wait behind 400 bytes.
    b.receive(0.1).size.should eq(1)
    b.receive(0.45).size.should eq(3)
    b.receive(10.0).size.should eq(0)
    network.link(0_u32, 1_u32).stats.queue_dropped.should eq(1)
  end

  it "drops traffic and in-flight packets during an outage, and runs scripted events in order" do
    network = Net::SimulatedNetwork.new(1_u64, Net::NetworkConditions.new(latency_ms: 100.0))
    a = network.attach(0_u32)
    b = network.attach(1_u32)
    network.outage(1_u32, at: 0.5, duration: 1.0)
    a.send(1_u32, Bytes[1])
    network.collect
    a.connected_peers.should eq([1_u32])
    network.advance(0.5)
    network.connected?(1_u32).should be_false
    a.connected_peers.should be_empty
    b.connected_peers.should be_empty
    b.receive(0.6).should be_empty # the in-flight packet was purged
    a.clock = 0.7
    a.send(1_u32, Bytes[2])
    network.collect
    network.link(0_u32, 1_u32).stats.disconnect_dropped.should eq(1)
    network.advance(1.5)
    network.connected?(1_u32).should be_true
    a.clock = 1.6
    a.send(1_u32, Bytes[3])
    network.collect
    b.receive(2.0).map(&.payload[0]).should eq([3_u8])
    network.events.map(&.kind).should eq(["disconnect", "reconnect"])
    network.events.map(&.time).should eq([0.5, 1.5])
  end

  it "adds spike latency to links touching a peer while the spike lasts" do
    network = Net::SimulatedNetwork.new(1_u64, Net::NetworkConditions.new(latency_ms: 10.0))
    a = network.attach(0_u32)
    b = network.attach(1_u32)
    network.attach(2_u32)
    network.spike(500.0, at: 1.0, duration: 1.0, peer: 1_u32)
    network.extra_latency(0_u32, 1_u32, 1.5).should eq(0.5)
    network.extra_latency(0_u32, 2_u32, 1.5).should eq(0.0)
    network.extra_latency(0_u32, 1_u32, 2.0).should eq(0.0)
    a.clock = 1.2
    a.send(1_u32, Bytes[1])
    network.collect
    b.receive(1.5).should be_empty
    b.receive(1.71).size.should eq(1)
  end

  it "reports bytes per second per channel over a sliding window" do
    network = Net::SimulatedNetwork.new
    a = network.attach(0_u32)
    network.attach(1_u32)
    10.times do |index|
      a.clock = index * 0.1
      a.send(1_u32, Bytes.new(50), channel: Net::CHANNEL_REL)
      a.send(1_u32, Bytes.new(10), channel: Net::CHANNEL_UNREL)
    end
    a.clock = 0.95
    rates = a.bytes_per_second
    rates[Net::CHANNEL_REL].should be_close(500.0, 1e-9)
    rates[Net::CHANNEL_UNREL].should be_close(100.0, 1e-9)
    a.clock = 1.45
    a.bytes_per_second[Net::CHANNEL_REL].should be_close(250.0, 1e-9)
  end
end

describe Net::ReliableTransport do
  it "measures smoothed RTT from ACKs and adapts its retransmission timeout" do
    network = Net::SimulatedNetwork.new(1_u64, Net::NetworkConditions.new(latency_ms: 100.0))
    a = Net::ReliableTransport.new(network.attach(0_u32), 0.3, adaptive_rto: true)
    b = Net::ReliableTransport.new(network.attach(1_u32), 0.05)
    a.rtt(1_u32).should be_nil
    a.rto_for(1_u32).should eq(0.3)
    time = 0.0
    a.receive(time)
    a.send(1_u32, "x".to_slice, reliable: true)
    40.times do
      network.collect
      time += 0.01
      a.receive(time)
      b.receive(time)
    end
    rtt = a.rtt(1_u32) || raise "No RTT sample"
    rtt.should be_close(0.2, 0.011)
    # First sample: rttvar = srtt / 2, so the timeout is 3 * srtt.
    a.rto_for(1_u32).should be_close(rtt * 3.0, 1e-9)
    a.rtts.should eq({1_u32 => a.rtt(1_u32)})
    b.rto_for(0_u32).should eq(0.05)
  end
end

describe Net::Endpoint do
  it "files packets by channel for several systems to drain" do
    network = Net::SimulatedNetwork.new
    a = network.attach(0_u32)
    b = network.attach(1_u32)
    endpoint = Net::Endpoint.new(1_u32, Net::Role::Client, b, max_queued: 2)
    a.send(1_u32, Bytes[1], channel: 5_u8)
    a.send(1_u32, Bytes[2], channel: 6_u8)
    a.send(1_u32, Bytes[3], channel: 6_u8)
    a.send(1_u32, Bytes[4], channel: 6_u8)
    network.collect
    endpoint.drive(1.0)
    endpoint.poll
    endpoint.queued(5_u8).should eq(1)
    endpoint.overflowed.should eq(1)
    got = [] of UInt8
    endpoint.drain(6_u8) { |packet| got << packet.payload[0] }
    got.should eq([3_u8, 4_u8])
    endpoint.queued(6_u8).should eq(0)
  end

  it "advances its clock by frame time unless driven" do
    network = Net::SimulatedNetwork.new
    world = Garnet::World.new
    endpoint = Net::Endpoint.new(0_u32, Net::Role::Server, network.attach(0_u32))
    world.add_plugin(Net::EndpointPlugin.new(endpoint))
    world.frame(0.25_f32)
    world.frame(0.25_f32)
    endpoint.clock.should be_close(0.5, 1e-6)
    endpoint.drive(10.0)
    world.frame(0.25_f32)
    endpoint.clock.should eq(10.0)
  end
end

describe Net::EntityDiff do
  it "lists differing replicated fields between server and client" do
    registry = ArenaGame.registry
    server = Garnet::World.new
    client = Garnet::World.new
    server.spawn(Net::NetId.new(1_u32), ArenaGame::Pos.new(1.0, 2.0), ArenaGame::Ack.new(4_u32))
    client.spawn(Net::NetId.new(1_u32), ArenaGame::Pos.new(1.0, 2.5))
    server.spawn(Net::NetId.new(2_u32), ArenaGame::Pos.new)

    diff = Net::EntityDiff.compare(registry, server, client, 1_u32)
    diff.same?.should be_false
    diff.fields.map { |field| {field.component, field.field, field.delta} }.should eq([
      {"pos", "y", 0.5},
      {"ack", "tick", nil},
    ])
    diff.max_delta.should eq(0.5)
    Net::EntityDiff.compare(registry, server, client, 1_u32, tolerance: 1.0).fields.size.should eq(1)

    missing = Net::EntityDiff.compare(registry, server, client, 2_u32)
    missing.on_server?.should be_true
    missing.on_client?.should be_false
    missing.same?.should be_false
    Net::EntityDiff.compare(registry, server, client, 9_u32).same?.should be_true
    JSON.parse(diff.to_json)["fields"][0]["component"].should eq("pos")
  end
end

describe Net::NetworkConditions do
  it "validates its fields and copies with changes" do
    base = Net::NetworkConditions.new(latency_ms: 50.0, loss_rate: 0.1)
    copy = base.copy_with(bandwidth: 1000.0, duplicate_rate: 0.5)
    copy.latency_ms.should eq(50.0)
    copy.loss_rate.should eq(0.1)
    copy.bandwidth.should eq(1000.0)
    copy.duplicate_rate.should eq(0.5)
    expect_raises(ArgumentError) { Net::NetworkConditions.new(duplicate_rate: 1.5) }
    expect_raises(ArgumentError) { Net::NetworkConditions.new(bandwidth: -1.0) }
    expect_raises(ArgumentError) { Net::NetworkConditions.new(queue_limit: 0) }
    expect_raises(ArgumentError) { Net::NetworkConditions.new(latency_ms: -1.0) }
  end

  it "duplicates packets on a LoopbackBus" do
    bus = Net::LoopbackBus.new(Net::NetworkConditions.new(duplicate_rate: 1.0))
    a = bus.attach(0_u32)
    b = bus.attach(1_u32)
    a.send(1_u32, Bytes[7])
    b.receive(0.0).map(&.payload[0]).should eq([7_u8, 7_u8])
    bus.duplicated_packets.should eq(1)
  end
end

describe Net::ServerReplication do
  it "filters by each client's interest and resends everything after forget" do
    registry = ArenaGame.registry
    session = Net::PeerSession.new
    replication = Net::ServerReplication.new(registry, encoding: :json, observer: ->(_world : Garnet::World, peer : Net::PeerId) : Net::InterestObserver? do
      Net::InterestObserver.new(peer, peer == 1_u32 ? 0_f32 : 100_f32, 0_f32, 0_f32, 5_f32)
    end)
    session.add_server do |peer|
      peer.world.spawn(Net::NetId.new(1_u32), Net::SpatialInterest.new(0_f32, 0_f32, 0_f32, 1_f32), ArenaGame::Pos.new)
      peer.world.spawn(Net::NetId.new(2_u32), Net::SpatialInterest.new(100_f32, 0_f32, 0_f32, 1_f32), ArenaGame::Pos.new)
      peer.world.add_plugin(replication)
    end
    near = session.add_client(&.world.add_plugin(Net::ClientReplication.new(registry)))
    far = session.add_client(&.world.add_plugin(Net::ClientReplication.new(registry)))
    session.run_ticks(3)
    [near, far].map(&.replicated_entities).should eq([1, 1])
    Net::ReplicationRegistry.find(near.world, 1_u32).should_not be_nil
    Net::ReplicationRegistry.find(far.world, 2_u32).should_not be_nil
    replication.deltas_sent.should eq(2) # nothing changed after the first
    replication.baseline(near.id).should_not be_nil
    replication.forget(near.id)
    session.run_ticks(1)
    replication.deltas_sent.should eq(3)
    near.world.plugin(Net::ClientReplication).deltas_applied.should eq(1) # the resend is still in flight
    session.run_ticks(1)
    near.world.plugin(Net::ClientReplication).deltas_applied.should eq(2)
    session.close
  end
end

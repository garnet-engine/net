require "./spec_helper"

describe Net::Ping do
  it "measures RTT and jitter per link, answers pings, and counts lost ones" do
    session = Net::PeerSession.new(seed: 3_u64, tick_seconds: 1.0 / 100.0, ping_interval: 0.1)
    session.add_server { }
    steady = session.add_client(conditions: Net::NetworkConditions.new(latency_ms: 50.0)) { }
    shaky = session.add_client(conditions: Net::NetworkConditions.new(latency_ms: 30.0, jitter_ms: 20.0, loss_rate: 0.2)) { }
    session.run(10.0)

    steady_ping = present!(present!(steady.ping).stats(0_u32))
    # 50 ms each way, plus up to a tick on each side before a packet is
    # read: 100 to 120 ms.
    steady_ping.rtt.should be_close(0.11, 0.011)
    steady_ping.min.should be >= 0.1 - 1e-9
    # Only tick rounding (at most 10 ms) varies a steady link's RTT.
    steady_ping.jitter.should be < 0.008
    steady_ping.sent.should be_close(100, 1)
    steady_ping.lost.should eq(0)
    present!(steady.ping).rtt(0_u32).should eq(steady_ping.rtt)

    shaky_ping = present!(present!(shaky.ping).stats(0_u32))
    shaky_ping.rtt.should be_close(0.07, 0.02)
    shaky_ping.jitter.should be > steady_ping.jitter * 1.5
    shaky_ping.max.should be > shaky_ping.min + 0.02
    # About 1 - 0.8² of round trips fail.
    shaky_ping.loss_ratio.should be_close(0.36, 0.12)
    (shaky_ping.received + shaky_ping.lost).should be <= shaky_ping.sent

    # Clients ping only the server, which answers but doesn't ping.
    steady.ping.try(&.all.keys).should eq([0_u32])
    present!(session.server.ping).active?.should be_false
    present!(session.server.ping).all.should be_empty
    json = JSON.parse(session.stats(steady).to_json)
    json["ping"]["0"]["rtt_ms"].as_f.should be_close(110.0, 11.0)
    json["ping"]["0"]["lost"].as_i.should eq(0)
    session.close
  end

  it "times out pings across an outage" do
    session = Net::PeerSession.new(ping_interval: 0.1)
    session.add_server { }
    client = session.add_client(conditions: Net::NetworkConditions.new(latency_ms: 20.0)) { }
    session.network.outage(client.id, at: 1.0, duration: 1.0)
    session.run(5.0)
    stats = present!(present!(client.ping).stats(0_u32))
    stats.lost.should be >= 1
    # 20 ms each way, each read at the next 60 Hz tick: 4 ticks.
    stats.rtt.should be_close(4.0 / 60.0, 1e-6)
    session.close
  end

  it "can ping from any peer and be turned off" do
    world = Garnet::World.new
    network = Net::SimulatedNetwork.new
    world.add_plugin(Net::EndpointPlugin.new(Net::Endpoint.new(0_u32, Net::Role::Server, network.attach(0_u32))))
    world.add_plugin(Net::Ping.new(active: true)).active?.should be_true
    active = Net::PeerSession.new(ping_interval: nil)
    server = active.add_server(&.world.add_plugin(Net::Ping.new(interval: 0.1, active: true)))
    active.add_client(&.world.add_plugin(Net::Ping.new(active: false)))
    active.add_client(&.world.add_plugin(Net::Ping.new(active: false)))
    active.run(1.0)
    present!(server.ping).all.keys.sort!.should eq([1_u32, 2_u32])
    active.clients.each { |client| present!(client.ping).all.should be_empty }
    active.close
    expect_raises(ArgumentError) { Net::Ping.new(interval: 0.0) }
    expect_raises(ArgumentError) { Net::PeerSession.new(ping_interval: -1.0) }
    quiet = Net::PeerSession.new(ping_interval: nil)
    quiet.add_server { }.ping.should be_nil
  end
end

describe Net::StatsTimeline do
  it "keeps a fixed number of frames, dropping the oldest" do
    timeline = Net::StatsTimeline.new(rate: 2.0, seconds: 2.0)
    timeline.capacity.should eq(4)
    timeline.interval.should eq(0.5)
    timeline.at(1.0).should be_nil
    6.times { |index| timeline.record(index * 0.5, index.to_i64, [] of Net::PeerStats) }
    timeline.size.should eq(4)
    timeline.frames.map(&.time).should eq([1.0, 1.5, 2.0, 2.5])
    present!(timeline.first?).step.should eq(2)
    timeline.at(0.5).should be_nil
    present!(timeline.at(1.7)).time.should eq(1.5)
    present!(timeline.at(9.0)).time.should eq(2.5)
    timeline.between(1.5, 2.0).map(&.step).should eq([3_i64, 4_i64])
    timeline.due?(2.9).should be_false
    timeline.due?(3.0).should be_true
    timeline.record(3.2, 6_i64, [] of Net::PeerStats)
    timeline.due?(3.4).should be_false
    timeline.due?(3.5).should be_true
    expect_raises(IndexError) { timeline[4] }
    timeline.clear
    timeline.empty?.should be_true
    timeline.due?(0.0).should be_true
    expect_raises(ArgumentError) { Net::StatsTimeline.new(rate: 0.0) }
  end

  it "samples every peer's stats from a session at its rate, for scrubbing" do
    session = Net::PeerSession.new(ping_interval: 0.1)
    session.add_server { }
    client = session.add_client(conditions: Net::NetworkConditions.new(latency_ms: 40.0)) { }
    timeline = session.record_stats(rate: 20.0, seconds: 1.0)
    session.timeline.should be(timeline)
    session.run(3.0)
    timeline.size.should eq(20)
    times = timeline.frames.map(&.time)
    times.last.should be_close(3.0, 1e-9)
    times.first.should be_close(2.05, 1e-9)
    times.each_cons(2) { |(a, b)| (b - a).should be_close(0.05, 1e-9) }

    frame = present!(timeline.at(2.5))
    frame.peers.map(&.peer).should eq([0_u32, 1_u32])
    present!(frame.peer?(client.id)).clock.should be_close(frame.time, 1e-9)
    # Frames are frozen: later pings don't change earlier frames.
    rtts = timeline.series(client.id) { |stats| stats.ping[0_u32]?.try(&.received) || 0_i64 }
    rtts.map(&.[1]).should eq(rtts.map(&.[1]).sort!)
    rtts.first[1].should be < rtts.last[1]
    JSON.parse(timeline.to_json)["frames"].as_a.size.should eq(20)

    session.stop_recording
    session.timeline.should be_nil
    session.close
  end
end

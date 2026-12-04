require "./spec_helper"
require "../examples/multiplayer_arena/arena"

private def snapshot_bytes(encoding : Net::SnapshotEncoding, quantize : Bool) : Int64
  session, _, _, _ = MultiplayerArena.session(seed: 3_u64, clients: 4, bots: 32, encoding: encoding, quantize: quantize)
  session.run(3.0)
  channel = encoding.json? ? Net::CHANNEL_REL : Net::CHANNEL_SNAPSHOT
  ack_channel = encoding.json? ? Net::CHANNEL_REL : Net::CHANNEL_SNAPSHOT_ACK
  bytes = (session.server.wire.bytes_sent[channel]? || 0_i64) +
          session.clients.sum { |client| client.wire.bytes_sent[ack_channel]? || 0_i64 }
  session.close
  bytes
end

describe MultiplayerArena do
  it "runs the example: predicted clients over a lossy network converge with the server" do
    io = IO::Memory.new
    result = MultiplayerArena.run(io: io)
    result.converged.should be_true
    session = result.session
    session.clients.each do |client|
      result.predicted(client.id).should eq(result.authoritative(client.id))
      session.divergences(result.registry, client).should be_empty
      stats = session.stats(client)
      stats.ping[Net::SERVER_PEER].measured?.should be_true
      present!(stats.prediction).last_ack.should be > 0
      # Each player actually moved from its spawn point.
      result.authoritative(client.id).should_not eq(MultiplayerArena.spawn_point(client.id))
    end
    present!(session.timeline).size.should be > 50
    io.to_s.should contain("converged: true")
    io.to_s.should contain("rtt")
    session.close
  end

  it "sends far fewer snapshot bytes compact and quantized than as reliable JSON" do
    json = snapshot_bytes(:json, false)
    lossless = snapshot_bytes(:compact, false)
    quantized = snapshot_bytes(:compact, true)
    lossless.should be < json // 3
    quantized.should be < json // 8
    quantized.should be < lossless // 2
  end

  it "produces the same run for a seed, serially or on Jobs workers" do
    jobs = Garnet::Jobs.new(3)
    begin
      runs = [nil, nil, jobs].map do |pool|
        result = MultiplayerArena.run(seed: 5_u64, io: nil, jobs: pool)
        summary = result.session.stats.to_json
        result.session.close
        summary
      end
      runs[0].should eq(runs[1])
      runs[2].should eq(runs[0])
    ensure
      jobs.close
    end
  end
end

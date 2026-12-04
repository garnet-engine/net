require "../examples/multiplayer_arena/arena"

# Snapshot bandwidth before (JSON on the reliable channel) and after
# (compact, delta-compressed against acknowledged baselines, unreliable),
# on the multiplayer arena: 4 clients, 32 circling bots, snapshots every
# 2 ticks at 60 Hz, 10% loss. Counts wire bytes (with framing) of snapshot
# traffic in both directions: deltas, and reliable ACKs or snapshot acks.
#
#     crystal run --release bench/snapshot_bandwidth.cr
module SnapshotBandwidth
  record Measure, label : String, down : Int64, up : Int64, seconds : Float64, deltas : Int64, full : Int64 do
    def per_client_per_second(clients : Int32) : Float64
      (down + up) / seconds / clients
    end
  end

  def self.measure(label : String, encoding : Garnet::Net::SnapshotEncoding, quantize : Bool,
                   *, clients : Int32 = 4, bots : Int32 = 32, seconds : Float64 = 6.0) : Measure
    session, _, _, _ = MultiplayerArena.session(seed: 3_u64, clients: clients, bots: bots,
      encoding: encoding, quantize: quantize)
    session.run(seconds)
    channel = encoding.json? ? Garnet::Net::CHANNEL_REL : Garnet::Net::CHANNEL_SNAPSHOT
    ack_channel = encoding.json? ? Garnet::Net::CHANNEL_REL : Garnet::Net::CHANNEL_SNAPSHOT_ACK
    down = session.server.wire.bytes_sent[channel]? || 0_i64
    up = session.clients.sum { |client| client.wire.bytes_sent[ack_channel]? || 0_i64 }
    replication = session.server.world.plugin(Garnet::Net::ServerReplication)
    measure = Measure.new(label, down, up, seconds, replication.deltas_sent, replication.full_sent)
    session.close
    measure
  end

  def self.run(io : IO = STDOUT) : Array(Measure)
    results = [
      measure("json, reliable", :json, false),
      measure("compact, lossless", :compact, false),
      measure("compact, 1 cm", :compact, true),
    ]
    io.puts "Snapshot traffic, 4 clients, 32 bots, 30 Hz snapshots, 6 s:"
    results.each do |result|
      io.printf("  %-18s %8.0f B/s per client (down %d B, up %d B, %d deltas, %d full)\n",
        result.label, result.per_client_per_second(4), result.down, result.up, result.deltas, result.full)
    end
    results
  end
end

SnapshotBandwidth.run

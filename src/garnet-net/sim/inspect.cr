module Garnet::Net
  # Wire traffic of one channel of one peer.
  record ChannelStats,
    channel : Channel,
    bytes_out : Int64,
    bytes_in : Int64,
    out_per_second : Float64,
    in_per_second : Float64 do
    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "channel", channel
        json.field "bytes_out", bytes_out
        json.field "bytes_in", bytes_in
        json.field "out_per_second", out_per_second
        json.field "in_per_second", in_per_second
      end
    end
  end

  # A snapshot of one simulated peer's network health.
  #
  # Byte counts are wire bytes (with `ReliableTransport` framing). *lost_out*
  # counts packets this peer sent that never arrived (loss, full queues,
  # disconnection); *lost_in* the same for packets sent to it. *rtt_ms* is
  # the smoothed round-trip time to each peer it has heard reliable ACKs
  # from; *ping* has `Ping`'s measurements (RTT, jitter, lost pings) per
  # peer. *prediction* and *inputs* are the World's `PredictionStats` and
  # `InputStats`, when it has them. The stats are copies, frozen at the
  # time they were taken.
  record PeerStats,
    peer : PeerId,
    role : Role,
    tick : UInt32,
    clock : Float64,
    connected : Bool,
    rtt_ms : Hash(PeerId, Float64),
    packets_sent : Int64,
    packets_received : Int64,
    lost_out : Int64,
    lost_in : Int64,
    duplicated_in : Int64,
    retransmissions : Int64,
    channels : Array(ChannelStats),
    replicated_entities : Int32,
    ping : Hash(PeerId, PingStats),
    prediction : PredictionStats?,
    inputs : InputStats? do
    # Builds the stats of *peer* on *network*.
    def self.of(peer : Peer, network : SimulatedNetwork) : self
      wire = peer.wire
      lost_out = 0_i64
      lost_in = 0_i64
      dup_in = 0_i64
      sent_out = 0_i64
      sent_in = 0_i64
      network.links.each do |link|
        if link.from == peer.id
          lost_out += link.stats.dropped_packets
          sent_out += link.stats.sent_packets
        elsif link.to == peer.id
          lost_in += link.stats.dropped_packets
          dup_in += link.stats.duplicated_packets
          sent_in += link.stats.sent_packets
        end
      end
      out_rates = wire.bytes_per_second
      in_rates = wire.bytes_per_second(incoming: true)
      channel_ids = (wire.bytes_sent.keys + wire.bytes_received.keys).uniq.sort!
      channels = channel_ids.map do |channel|
        ChannelStats.new(channel, wire.bytes_sent[channel]? || 0_i64, wire.bytes_received[channel]? || 0_i64,
          out_rates[channel]? || 0.0, in_rates[channel]? || 0.0)
      end
      rtts = {} of PeerId => Float64
      peer.transport.rtts.to_a.sort_by!(&.[0]).each { |(id, seconds)| rtts[id] = seconds * 1000.0 }
      ping = {} of PeerId => PingStats
      peer.world.resource?(Ping).try { |pinger| pinger.all.to_a.sort_by!(&.[0]).each { |(id, stats)| ping[id] = stats.dup } }
      new(peer.id, peer.role, peer.tick, peer.clock, network.connected?(peer.id), rtts,
        wire.packets_sent, wire.packets_received, lost_out, lost_in, dup_in,
        peer.transport.retransmissions, channels, peer.replicated_entities, ping,
        peer.world.resource?(PredictionStats).try(&.dup), peer.world.resource?(InputStats).try(&.dup))
    end

    # Fraction of this peer's outgoing packets that never arrived.
    def loss_out_ratio(network : SimulatedNetwork) : Float64
      sent = network.links.select { |link| link.from == peer }.sum(&.stats.sent_packets)
      sent == 0 ? 0.0 : lost_out / sent
    end

    # Total wire bytes per second sent and received, over the window.
    def bytes_per_second : Tuple(Float64, Float64)
      {channels.sum(&.out_per_second), channels.sum(&.in_per_second)}
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "peer", peer
        json.field "role", role.to_s.downcase
        json.field "tick", tick
        json.field "clock", clock
        json.field "connected", connected
        json.field "rtt_ms" do
          json.object { rtt_ms.each { |id, millis| json.field id.to_s, millis } }
        end
        json.field "packets_sent", packets_sent
        json.field "packets_received", packets_received
        json.field "lost_out", lost_out
        json.field "lost_in", lost_in
        json.field "duplicated_in", duplicated_in
        json.field "retransmissions", retransmissions
        json.field "channels", channels
        json.field "replicated_entities", replicated_entities
        json.field "ping" do
          json.object { ping.each { |id, stats| json.field id.to_s, stats } }
        end
        json.field "prediction", prediction
        json.field "inputs", inputs
      end
    end
  end

  # One replicated field that differs between the server and a client.
  #
  # *delta* is `client - server` for numbers, otherwise `nil`. A missing
  # value (component absent on one side) is `nil`.
  record FieldDiff,
    component : String,
    field : String,
    server : JSON::Any?,
    client : JSON::Any?,
    delta : Float64? do
    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "component", component
        json.field "field", field
        json.field "server", server
        json.field "client", client
        json.field "delta", delta
      end
    end
  end

  # How one replicated entity differs between the server's World and a
  # client's, compared through a `ReplicationRegistry`'s codecs.
  #
  # Numbers within *tolerance* (for example the quantization step) count as
  # equal. `#same?` is true when both sides have the entity and nothing
  # differs, or neither has it.
  class EntityDiff
    getter net_id : UInt32
    getter? on_server : Bool
    getter? on_client : Bool
    getter fields : Array(FieldDiff)

    def initialize(@net_id : UInt32, @on_server : Bool, @on_client : Bool, @fields : Array(FieldDiff))
    end

    def self.compare(registry : ReplicationRegistry, server : Garnet::World, client : Garnet::World,
                     net_id : UInt32, *, tolerance : Float64 = 0.0) : self
      server_snapshot = ReplicationRegistry.find(server, net_id).try { |entity| registry.capture_entity(entity) }
      client_snapshot = ReplicationRegistry.find(client, net_id).try { |entity| registry.capture_entity(entity) }
      fields = [] of FieldDiff
      if server_snapshot && client_snapshot
        names = (server_snapshot.components.keys + client_snapshot.components.keys).uniq
        names.each do |name|
          compare_fields(name, server_snapshot.components[name]?, client_snapshot.components[name]?, tolerance, fields)
        end
      end
      new(net_id, !server_snapshot.nil?, !client_snapshot.nil?, fields)
    end

    def same? : Bool
      @on_server == @on_client && @fields.empty?
    end

    # The largest numeric difference, or 0.
    def max_delta : Float64
      @fields.max_of? { |field| field.delta.try(&.abs) || 0.0 } || 0.0
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "net_id", @net_id
        json.field "on_server", @on_server
        json.field "on_client", @on_client
        json.field "fields", @fields
      end
    end

    private def self.compare_fields(component : String, server : Hash(String, JSON::Any)?,
                                    client : Hash(String, JSON::Any)?, tolerance : Float64,
                                    diffs : Array(FieldDiff)) : Nil
      keys = ((server.try(&.keys) || [] of String) + (client.try(&.keys) || [] of String)).uniq
      keys.each do |key|
        a = server.try(&.[key]?)
        b = client.try(&.[key]?)
        next if a == b
        delta = nil.as(Float64?)
        if a && b && (x = number(a)) && (y = number(b))
          delta = y - x
          next if delta.abs <= tolerance
        end
        diffs << FieldDiff.new(component, key, a, b, delta)
      end
    end

    private def self.number(value : JSON::Any) : Float64?
      value.as_f? || value.as_i64?.try(&.to_f64)
    end
  end
end

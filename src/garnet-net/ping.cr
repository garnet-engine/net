module Garnet::Net
  # Round-trip measurements of one peer, kept by `Ping`.
  #
  # *rtt* is smoothed like TCP's SRTT (each sample weighs 1/8); *jitter* is
  # the mean deviation between consecutive samples, smoothed as in RFC 3550
  # (each sample weighs 1/16). Times are in seconds. *lost* counts pings
  # whose reply never came back within `Ping#timeout`.
  class PingStats
    getter rtt : Float64 = 0.0
    getter jitter : Float64 = 0.0
    getter last : Float64 = 0.0
    getter min : Float64 = Float64::INFINITY
    getter max : Float64 = 0.0
    getter sent : Int64 = 0_i64
    getter received : Int64 = 0_i64
    getter lost : Int64 = 0_i64

    # Whether any reply has arrived.
    def measured? : Bool
      @received > 0
    end

    # Fraction of resolved pings (answered or timed out) that were lost.
    def loss_ratio : Float64
      resolved = @received + @lost
      resolved == 0 ? 0.0 : @lost / resolved
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "rtt_ms", @rtt * 1000.0
        json.field "jitter_ms", @jitter * 1000.0
        json.field "last_ms", @last * 1000.0
        json.field "min_ms", measured? ? @min * 1000.0 : 0.0
        json.field "max_ms", @max * 1000.0
        json.field "sent", @sent
        json.field "received", @received
        json.field "lost", @lost
      end
    end

    protected def sample(seconds : Float64) : Nil
      seconds = {seconds, 0.0}.max
      if measured?
        @jitter += ((seconds - @last).abs - @jitter) / 16.0
        @rtt = 0.875 * @rtt + 0.125 * seconds
      else
        @rtt = seconds
      end
      @last = seconds
      @min = seconds if seconds < @min
      @max = seconds if seconds > @max
      @received += 1
    end

    protected def sent! : Nil
      @sent += 1
    end

    protected def lost! : Nil
      @lost += 1
    end
  end

  # Measures round-trip time and jitter to other peers with small
  # unreliable ping packets on `CHANNEL_PING`, and answers theirs.
  #
  # Every *interval* seconds of endpoint time, a peer that pings (*active*;
  # by default clients) sends a ping carrying a sequence number and its send
  # time: a client to the server, a server to every connected client; the other side echoes it straight back. A ping
  # not answered within *timeout* counts as lost. Every peer answers pings,
  # active or not. Installed as a resource, so `PeerStats` reports it. Needs
  # `EndpointPlugin`.
  class Ping
    include Garnet::Plugin

    PING = 1_u8
    PONG = 2_u8
    SIZE =   13

    getter interval : Float64
    getter timeout : Float64
    @active : Bool?
    @stats = {} of PeerId => PingStats
    @outstanding = {} of PeerId => Hash(UInt32, Float64)
    @next_seq = 0_u32
    @next_at = 0.0

    def initialize(*, @interval : Float64 = 0.25, @timeout : Float64 = 2.0, active : Bool? = nil)
      raise ArgumentError.new("interval must be positive") unless @interval > 0.0
      raise ArgumentError.new("timeout must be positive") unless @timeout > 0.0
      @active = active
    end

    def build(world : Garnet::World) : Nil
      endpoint = world.plugin(EndpointPlugin).endpoint
      @active = endpoint.client? if @active.nil?
      world.add_resource(self)
      world.schedule.add(:input, order: Int32::MIN + 10, name: "net.ping") { |_, _| update(endpoint) }
    end

    def active? : Bool
      @active || false
    end

    # Measurements towards *peer*, or `nil` before the first ping to it.
    def stats(peer : PeerId) : PingStats?
      @stats[peer]?
    end

    # Smoothed round-trip time to *peer* in seconds, or `nil` before a reply.
    def rtt(peer : PeerId) : Float64?
      @stats[peer]?.try { |stats| stats.rtt if stats.measured? }
    end

    def jitter(peer : PeerId) : Float64?
      @stats[peer]?.try { |stats| stats.jitter if stats.measured? }
    end

    # Every measured peer, by id.
    def all : Hash(PeerId, PingStats)
      @stats.dup
    end

    private def update(endpoint : Endpoint) : Nil
      now = endpoint.clock
      endpoint.drain(CHANNEL_PING) { |packet| handle(endpoint, packet, now) }
      expire(now)
      return unless active? && now >= @next_at
      @next_at = now + @interval
      @next_seq &+= 1_u32
      targets(endpoint).each do |peer|
        endpoint.send(peer, frame(PING, @next_seq, now), channel: CHANNEL_PING)
        (@outstanding[peer] ||= {} of UInt32 => Float64)[@next_seq] = now
        (@stats[peer] ||= PingStats.new).sent!
      end
    end

    # A client pings the server; a server (made active) pings every client.
    private def targets(endpoint : Endpoint) : Array(PeerId)
      peers = endpoint.connected_peers
      endpoint.client? ? peers.select(&.==(SERVER_PEER)) : peers
    end

    private def handle(endpoint : Endpoint, packet : Packet, now : Float64) : Nil
      payload = packet.payload
      return unless payload.size == SIZE
      seq = IO::ByteFormat::LittleEndian.decode(UInt32, payload[1, 4])
      case payload[0]
      when PING
        reply = payload.dup
        reply[0] = PONG
        endpoint.send(packet.peer, reply, channel: CHANNEL_PING)
      when PONG
        sent_at = @outstanding[packet.peer]?.try(&.delete(seq)) || return
        (@stats[packet.peer] ||= PingStats.new).sample(now - sent_at)
      end
    end

    private def expire(now : Float64) : Nil
      @outstanding.each do |peer, pending|
        pending.reject! do |_, sent_at|
          expired = now - sent_at > @timeout
          @stats[peer]?.try(&.lost!) if expired
          expired
        end
      end
    end

    private def frame(kind : UInt8, seq : UInt32, now : Float64) : Bytes
      bytes = Bytes.new(SIZE)
      bytes[0] = kind
      IO::ByteFormat::LittleEndian.encode(seq, bytes[1, 4])
      IO::ByteFormat::LittleEndian.encode(now, bytes[5, 8])
      bytes
    end
  end
end

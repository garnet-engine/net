module Garnet::Net
  alias PeerId = UInt32
  alias Channel = UInt8

  SERVER_PEER   = 0_u32
  CHANNEL_UNREL =  0_u8
  CHANNEL_REL   =  1_u8
  CHANNEL_RPC   =  2_u8
  # Channels 16 to 31 are reserved for garnet-net's own traffic.
  # Compact snapshots (`SnapshotEncoding::Compact`), unreliable and sequenced.
  CHANNEL_SNAPSHOT = 16_u8
  # A client's acknowledgement of the newest snapshot it applied.
  CHANNEL_SNAPSHOT_ACK = 17_u8
  # `Ping` requests and replies.
  CHANNEL_PING = 18_u8
  # Client inputs for `ServerInputs`, sent by `ClientPrediction`.
  CHANNEL_INPUT = 19_u8
  HEADER_SIZE   =    11
  PACKET_DATA   =  1_u8
  PACKET_ACK    =  2_u8

  # One received payload delivered by a `Transport`.
  record Packet,
    peer : PeerId,
    channel : Channel,
    payload : Bytes,
    reliable : Bool

  # Deterministic SplitMix64 PRNG for reproducible simulated network conditions.
  struct DeterministicRng
    @state : UInt64

    def initialize(seed : UInt64 = 1_u64)
      @state = seed == 0_u64 ? 0x9e3779b97f4a7c15_u64 : seed
    end

    def next_u64 : UInt64
      @state &+= 0x9e3779b97f4a7c15_u64
      z = @state
      z = (z ^ (z >> 30)) &* 0xbf58476d1ce4e5b9_u64
      z = (z ^ (z >> 27)) &* 0x94d049bb133111eb_u64
      z ^ (z >> 31)
    end

    def next_f64 : Float64
      (next_u64 >> 11).to_f64 / (1_u64 << 53).to_f64
    end
  end

  # Simulated network impairment parameters for `LoopbackBus` and
  # `SimulatedNetwork` links.
  #
  # *latency_ms* is the one-way base delay and *jitter_ms* a uniform ± spread
  # around it. *loss_rate*, *duplicate_rate* and *reorder_rate* are
  # probabilities per packet; a reordered packet is held back an extra 25 to
  # 65 ms. *bandwidth* caps a link in bytes per second (0 means unlimited):
  # packets queue behind each other, and a packet that would wait behind more
  # than *queue_limit* bytes is dropped. `LoopbackBus` applies latency, jitter,
  # loss, duplication and reordering; bandwidth and queueing need a
  # `SimulatedNetwork`.
  struct NetworkConditions
    getter latency_ms : Float64
    getter jitter_ms : Float64
    getter loss_rate : Float64
    getter reorder_rate : Float64
    getter duplicate_rate : Float64
    getter bandwidth : Float64
    getter queue_limit : Int32
    getter seed : UInt64

    def initialize(@latency_ms : Float64 = 0.0, @jitter_ms : Float64 = 0.0,
                   @loss_rate : Float64 = 0.0, @reorder_rate : Float64 = 0.0,
                   @seed : UInt64 = 1_u64, *, @duplicate_rate : Float64 = 0.0,
                   @bandwidth : Float64 = 0.0, @queue_limit : Int32 = 65_536)
      raise ArgumentError.new("Latency must be nonnegative") unless @latency_ms >= 0.0
      raise ArgumentError.new("Jitter must be nonnegative") unless @jitter_ms >= 0.0
      raise ArgumentError.new("Loss rate must be in 0..1") unless 0.0 <= @loss_rate <= 1.0
      raise ArgumentError.new("Reorder rate must be in 0..1") unless 0.0 <= @reorder_rate <= 1.0
      raise ArgumentError.new("Duplicate rate must be in 0..1") unless 0.0 <= @duplicate_rate <= 1.0
      raise ArgumentError.new("Bandwidth must be nonnegative") unless @bandwidth >= 0.0
      raise ArgumentError.new("Queue limit must be positive") unless @queue_limit > 0
    end

    # A perfect link: no delay, loss or cap.
    def self.perfect : self
      new
    end

    # Returns a copy with the given fields changed.
    def copy_with(*, latency_ms : Float64 = @latency_ms, jitter_ms : Float64 = @jitter_ms,
                  loss_rate : Float64 = @loss_rate, reorder_rate : Float64 = @reorder_rate,
                  duplicate_rate : Float64 = @duplicate_rate, bandwidth : Float64 = @bandwidth,
                  queue_limit : Int32 = @queue_limit, seed : UInt64 = @seed) : self
      NetworkConditions.new(latency_ms, jitter_ms, loss_rate, reorder_rate, seed,
        duplicate_rate: duplicate_rate, bandwidth: bandwidth, queue_limit: queue_limit)
    end
  end

  # Abstract raw transport interface.
  abstract class Transport
    abstract def local_peer : PeerId
    abstract def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
    abstract def receive(now : Float64) : Array(Packet)
    abstract def connected_peers : Array(PeerId)
    abstract def close : Nil

    def poll(now : Float64, & : Packet ->) : Nil
      receive(now).each { |packet| yield packet }
    end
  end

  # Shared in-process simulated wire connecting multiple `LoopbackTransport` peers.
  class LoopbackBus
    private record InFlight, from : PeerId, to : PeerId, channel : Channel,
      payload : Bytes, reliable : Bool, deliver_at : Float64

    getter conditions : NetworkConditions
    getter dropped_packets : Int64 = 0_i64
    getter sent_packets : Int64 = 0_i64
    getter duplicated_packets : Int64 = 0_i64
    @rng : DeterministicRng
    @queues = {} of PeerId => Array(InFlight)
    @peers = Set(PeerId).new

    def initialize(@conditions : NetworkConditions = NetworkConditions.new)
      @rng = DeterministicRng.new(@conditions.seed)
    end

    def attach(peer : PeerId) : LoopbackTransport
      @peers << peer
      @queues[peer] ||= [] of InFlight
      LoopbackTransport.new(peer, self)
    end

    def peers_for(peer : PeerId) : Array(PeerId)
      @peers.reject { |id| id == peer }.to_a.sort!
    end

    def transmit(from : PeerId, to : PeerId, channel : Channel, payload : Bytes,
                 reliable : Bool, now : Float64) : Nil
      @sent_packets += 1
      if @conditions.loss_rate > 0.0 && @rng.next_f64 < @conditions.loss_rate
        @dropped_packets += 1
        return
      end
      queue = @queues[to]? || return
      queue << InFlight.new(from, to, channel, payload.dup, reliable, now + compute_delay)
      if @conditions.duplicate_rate > 0.0 && @rng.next_f64 < @conditions.duplicate_rate
        @duplicated_packets += 1
        queue << InFlight.new(from, to, channel, payload.dup, reliable, now + compute_delay)
      end
    end

    def drain(peer : PeerId, now : Float64, & : Packet ->) : Nil
      queue = @queues[peer]? || return
      ready = [] of InFlight
      remaining = [] of InFlight
      queue.each do |item|
        if item.deliver_at <= now
          ready << item
        else
          remaining << item
        end
      end
      @queues[peer] = remaining
      ready.sort_by!(&.deliver_at)
      ready.each do |item|
        yield Packet.new(item.from, item.channel, item.payload, item.reliable)
      end
    end

    private def compute_delay : Float64
      base = @conditions.latency_ms / 1000.0
      jitter = @conditions.jitter_ms > 0.0 ? (@rng.next_f64 * 2.0 - 1.0) * (@conditions.jitter_ms / 1000.0) : 0.0
      extra = (@conditions.reorder_rate > 0.0 && @rng.next_f64 < @conditions.reorder_rate) ? (0.025 + @rng.next_f64 * 0.04) : 0.0
      {base + jitter + extra, 0.0}.max
    end
  end

  # In-process transport backed by `LoopbackBus` with deterministic time advancement.
  class LoopbackTransport < Transport
    getter local_peer : PeerId
    property clock : Float64 = 0.0
    @bus : LoopbackBus
    @closed = false

    def initialize(@local_peer : PeerId, @bus : LoopbackBus)
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed
      @bus.transmit(@local_peer, to, channel, payload, reliable, @clock)
    end

    def receive(now : Float64) : Array(Packet)
      return [] of Packet if @closed
      @clock = now
      received = [] of Packet
      @bus.drain(@local_peer, now) { |packet| received << packet }
      received
    end

    def connected_peers : Array(PeerId)
      @bus.peers_for(@local_peer)
    end

    def close : Nil
      @closed = true
    end
  end

  # Reliability, sequencing, ACK, retransmission, and ordered delivery layer
  # wrapping any unreliable `Transport` (Loopback, UDP, etc.).
  #
  # ACKs of packets that were never retransmitted give round-trip samples
  # (Karn's rule), smoothed per peer as in RFC 6298 (`#rtt`). With
  # *adaptive_rto* the retransmission timeout per peer follows
  # `srtt + 4 * rttvar`, never below *rto*, and each retransmission of a
  # packet doubles its own timeout (up to `MAX_BACKOFF` times). Until a peer
  # has a clean sample, the ACK of a retransmitted packet seeds the estimate
  # with the time since its first send, an upper bound, so a link slower
  # than the initial timeout gets measured instead of flooded. Without
  # *adaptive_rto* the timeout is always *rto*.
  class ReliableTransport < Transport
    private class PendingSend
      getter to : PeerId
      getter channel : Channel
      getter seq : UInt32
      getter frame : Bytes
      getter first_sent : Float64
      property last_sent : Float64
      property retries = 0

      def retransmitted? : Bool
        @retries > 0
      end

      def initialize(@to : PeerId, @channel : Channel, @seq : UInt32, @frame : Bytes, @last_sent : Float64)
        @first_sent = @last_sent
      end
    end

    getter inner : Transport
    getter rto : Float64
    getter? adaptive_rto : Bool
    getter retransmissions : Int64 = 0_i64
    # Reliable packets delivered twice by the wire and discarded.
    getter duplicates_discarded : Int64 = 0_i64
    @srtt = {} of PeerId => Float64
    @rttvar = {} of PeerId => Float64

    # Largest factor a packet's adaptive timeout backs off by.
    MAX_BACKOFF = 4
    @next_seq = {} of Tuple(PeerId, Channel) => UInt32
    @expected_seq = {} of Tuple(PeerId, Channel) => UInt32
    @reorder_buf = {} of Tuple(PeerId, Channel) => Hash(UInt32, Bytes)
    @pending = {} of Tuple(PeerId, Channel, UInt32) => PendingSend
    @last_now : Float64 = 0.0

    def initialize(@inner : Transport, @rto : Float64 = 0.08, *, @adaptive_rto : Bool = false)
    end

    # Smoothed round-trip time to *peer* in seconds, or `nil` before the
    # first sample.
    def rtt(peer : PeerId) : Float64?
      @srtt[peer]?
    end

    # Smoothed round-trip times of every peer with a sample.
    def rtts : Hash(PeerId, Float64)
      @srtt.dup
    end

    # Retransmission timeout currently used for *peer*.
    def rto_for(peer : PeerId) : Float64
      return @rto unless @adaptive_rto
      srtt = @srtt[peer]? || return @rto
      {srtt + 4.0 * (@rttvar[peer]? || 0.0), @rto}.max
    end

    def local_peer : PeerId
      @inner.local_peer
    end

    def connected_peers : Array(PeerId)
      @inner.connected_peers
    end

    def close : Nil
      @pending.clear
      @inner.close
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      unless reliable
        frame = encode_frame(PACKET_DATA, channel, 0_u8, 0_u32, payload)
        @inner.send(to, frame, channel: channel, reliable: false)
        return
      end
      key = {to, channel}
      seq = (@next_seq[key]? || 0_u32) &+ 1_u32
      @next_seq[key] = seq
      frame = encode_frame(PACKET_DATA, channel, 1_u8, seq, payload)
      @pending[{to, channel, seq}] = PendingSend.new(to, channel, seq, frame, @last_now)
      @inner.send(to, frame, channel: channel, reliable: false)
    end

    def receive(now : Float64) : Array(Packet)
      @last_now = now
      resend_expired(now)
      delivered = [] of Packet
      @inner.receive(now).each do |raw|
        handle_wire_packet(raw, delivered)
      end
      delivered
    end

    def pending_count : Int32
      @pending.size
    end

    private def resend_expired(now : Float64) : Nil
      @pending.each_value do |entry|
        timeout = rto_for(entry.to)
        timeout *= {1 << entry.retries, MAX_BACKOFF}.min if @adaptive_rto
        next unless now - entry.last_sent >= timeout
        @inner.send(entry.to, entry.frame, channel: entry.channel, reliable: false)
        entry.last_sent = now
        entry.retries += 1
        @retransmissions += 1
      end
    end

    private def handle_wire_packet(raw : Packet, delivered : Array(Packet)) : Nil
      return if raw.payload.size < HEADER_SIZE
      kind = raw.payload[0]
      channel = raw.payload[1]
      rel_flag = raw.payload[2]
      seq = IO::ByteFormat::BigEndian.decode(UInt32, raw.payload[3, 4])
      len = IO::ByteFormat::BigEndian.decode(UInt32, raw.payload[7, 4]).to_i
      return if HEADER_SIZE + len > raw.payload.size
      body = raw.payload[HEADER_SIZE, len]

      if kind == PACKET_ACK
        if acked = @pending.delete({raw.peer, channel, seq})
          if !acked.retransmitted?
            sample_rtt(raw.peer, @last_now - acked.first_sent)
          elsif !@srtt.has_key?(raw.peer)
            sample_rtt(raw.peer, @last_now - acked.first_sent)
          end
        end
        return
      end
      return unless kind == PACKET_DATA

      if rel_flag == 0_u8
        delivered << Packet.new(raw.peer, channel, body, false)
        return
      end

      send_ack(raw.peer, channel, seq)
      deliver_reliable(raw.peer, channel, seq, body, delivered)
    end

    private def sample_rtt(peer : PeerId, sample : Float64) : Nil
      sample = {sample, 0.0}.max
      if srtt = @srtt[peer]?
        rttvar = @rttvar[peer]? || 0.0
        @rttvar[peer] = 0.75 * rttvar + 0.25 * (srtt - sample).abs
        @srtt[peer] = 0.875 * srtt + 0.125 * sample
      else
        @srtt[peer] = sample
        @rttvar[peer] = sample / 2.0
      end
    end

    private def send_ack(to : PeerId, channel : Channel, seq : UInt32) : Nil
      ack = encode_frame(PACKET_ACK, channel, 0_u8, seq, Bytes.empty)
      @inner.send(to, ack, channel: channel, reliable: false)
    end

    private def deliver_reliable(peer : PeerId, channel : Channel, seq : UInt32,
                                 body : Bytes, delivered : Array(Packet)) : Nil
      key = {peer, channel}
      expected = @expected_seq[key]? || 1_u32
      buf = (@reorder_buf[key] ||= {} of UInt32 => Bytes)
      if seq < expected || buf.has_key?(seq)
        @duplicates_discarded += 1
        return
      end
      buf[seq] = body.dup
      while ready = buf.delete(expected)
        delivered << Packet.new(peer, channel, ready, true)
        expected &+= 1_u32
      end
      @expected_seq[key] = expected
    end

    private def encode_frame(kind : UInt8, channel : Channel, rel : UInt8,
                             seq : UInt32, payload : Bytes) : Bytes
      buf = Bytes.new(HEADER_SIZE + payload.size)
      buf[0] = kind
      buf[1] = channel
      buf[2] = rel
      IO::ByteFormat::BigEndian.encode(seq, buf[3, 4])
      IO::ByteFormat::BigEndian.encode(payload.size.to_u32, buf[7, 4])
      payload.copy_to(buf[HEADER_SIZE, payload.size]) unless payload.empty?
      buf
    end
  end

  # Non-blocking IPv4 UDP transport suitable for LAN/internet multiplayer and
  # wrapped by `ReliableTransport` for reliable sequenced channels.
  class UdpTransport < Transport
    getter local_peer : PeerId
    getter port : Int32
    @socket : UDPSocket
    @peers = {} of PeerId => Socket::IPAddress
    @by_addr = {} of String => PeerId
    @recv_buf = Bytes.new(65_535)
    @closed = false

    def initialize(@local_peer : PeerId, host : String = "127.0.0.1", port : Int32 = 0)
      @socket = UDPSocket.new
      @socket.read_timeout = 1.millisecond
      @socket.bind(host, port)
      @port = @socket.local_address.port
    end

    def register_peer(peer : PeerId, host : String, port : Int32) : Nil
      addr = Socket::IPAddress.new(host, port)
      @peers[peer] = addr
      @by_addr["#{addr.address}:#{addr.port}"] = peer
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed
      addr = @peers[to]? || raise KeyError.new("Unknown UDP peer #{to}")
      frame = Bytes.new(payload.size + 1)
      frame[0] = channel
      payload.copy_to(frame[1, payload.size]) unless payload.empty?
      @socket.send(frame, to: addr)
    end

    def receive(now : Float64) : Array(Packet)
      return [] of Packet if @closed
      received = [] of Packet
      loop do
        bytes_read, addr = receive_nonblock
        break unless bytes_read && addr
        next if bytes_read < 1
        peer = @by_addr["#{addr.address}:#{addr.port}"]? || next
        channel = @recv_buf[0]
        body = @recv_buf[1, bytes_read - 1].dup
        received << Packet.new(peer, channel, body, false)
      end
      received
    end

    def connected_peers : Array(PeerId)
      @peers.keys.sort!
    end

    def close : Nil
      return if @closed
      @closed = true
      @socket.close
    end

    private def receive_nonblock : Tuple(Int32?, Socket::IPAddress?)
      bytes_read, addr = @socket.receive(@recv_buf)
      {bytes_read, addr}
    rescue IO::TimeoutError | IO::Error | Socket::Error
      {nil, nil}
    end
  end

  # Adapter transport surface for WebSocket / WebRTC data-channel hosts.
  class WebSocketTransport < Transport
    getter local_peer : PeerId
    @incoming = Deque(Packet).new
    @peers = Set(PeerId).new
    @on_send : Proc(PeerId, Channel, Bytes, Bool, Nil)?
    @closed = false

    def initialize(@local_peer : PeerId, &on_send : PeerId, Channel, Bytes, Bool -> Nil)
      @on_send = on_send
    end

    def add_peer(peer : PeerId) : Nil
      @peers << peer
    end

    def push_incoming(peer : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_REL, reliable : Bool = true) : Nil
      @peers << peer
      @incoming << Packet.new(peer, channel, payload.dup, reliable)
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed
      @on_send.try(&.call(to, channel, payload, reliable))
    end

    def receive(now : Float64) : Array(Packet)
      return [] of Packet if @closed
      received = [] of Packet
      until @incoming.empty?
        received << @incoming.shift
      end
      received
    end

    def connected_peers : Array(PeerId)
      @peers.to_a.sort!
    end

    def close : Nil
      @closed = true
      @incoming.clear
    end
  end
end

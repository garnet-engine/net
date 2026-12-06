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
  CHANNEL_INPUT     = 19_u8
  HEADER_SIZE       =    11
  FRAG_HEADER_SIZE  =     8
  DEFAULT_MTU       =  1200
  PACKET_DATA       =  1_u8
  PACKET_ACK        =  2_u8
  PACKET_FRAG       =  3_u8
  PACKET_HELLO      =  4_u8
  PACKET_WELCOME    =  5_u8
  PACKET_KEEPALIVE  =  6_u8
  PACKET_DISCONNECT =  7_u8

  # Connection lifecycle state tracked by `ReliableTransport`.
  enum SessionState
    Disconnected
    Connecting
    Connected
  end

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

    private class ReassemblyBuffer
      getter frag_count : Int32
      getter created_at : Float64
      getter parts : Array(Bytes?)
      property received : Int32 = 0

      def initialize(@frag_count : Int32, @created_at : Float64)
        @parts = Array(Bytes?).new(@frag_count, nil)
      end

      def add(index : Int32, data : Bytes) : Bytes?
        return if index < 0 || index >= @frag_count
        if @parts[index].nil?
          @parts[index] = data.dup
          @received += 1
        end
        return unless @received == @frag_count
        total = @parts.sum { |part| part ? part.size : 0 }
        merged = Bytes.new(total)
        offset = 0
        @parts.each do |part|
          next unless part
          part.copy_to(merged[offset, part.size])
          offset += part.size
        end
        merged
      end
    end

    private class PacedItem
      getter to : PeerId
      getter channel : Channel
      getter payload : Bytes
      getter? reliable : Bool

      def initialize(@to : PeerId, @channel : Channel, @payload : Bytes, @reliable : Bool)
      end
    end

    # Wraparound-safe 32-bit sequence number comparisons (RFC 1982).
    def self.seq_gt?(first : UInt32, second : UInt32) : Bool
      diff = first &- second
      diff > 0_u32 && diff < 0x8000_0000_u32
    end

    def self.seq_lt?(first : UInt32, second : UInt32) : Bool
      seq_gt?(second, first)
    end

    getter inner : Transport
    getter rto : Float64
    getter? adaptive_rto : Bool
    getter? congestion_control : Bool
    property mtu : Int32
    property fragment_timeout : Float64
    property max_retries : Int32?
    property keepalive_interval : Float64?
    property peer_timeout : Float64?
    property on_connect : Proc(PeerId, Nil)?
    property on_disconnect : Proc(PeerId, Nil)?
    getter retransmissions : Int64 = 0_i64
    # Reliable packets delivered twice by the wire and discarded.
    getter duplicates_discarded : Int64 = 0_i64
    getter fragments_sent : Int64 = 0_i64
    getter fragments_reassembled : Int64 = 0_i64
    getter sack_acks_processed : Int64 = 0_i64
    @srtt = {} of PeerId => Float64
    @rttvar = {} of PeerId => Float64
    @cwnd = {} of PeerId => Float64
    @ssthresh = {} of PeerId => Float64
    @paced = {} of PeerId => Deque(PacedItem)
    @session_state = {} of PeerId => SessionState
    @last_heard = {} of PeerId => Float64
    @last_keepalive_sent = {} of PeerId => Float64

    # Largest factor a packet's adaptive timeout backs off by.
    MAX_BACKOFF      =     4
    INITIAL_CWND     =  32.0
    MIN_CWND         =   2.0
    MAX_CWND         = 512.0
    INITIAL_SSTHRESH =  64.0

    @next_seq = {} of Tuple(PeerId, Channel) => UInt32
    @expected_seq = {} of Tuple(PeerId, Channel) => UInt32
    @recv_highest = {} of Tuple(PeerId, Channel) => UInt32
    @recv_bits = {} of Tuple(PeerId, Channel) => UInt32
    @reorder_buf = {} of Tuple(PeerId, Channel) => Hash(UInt32, Bytes)
    @pending = {} of Tuple(PeerId, Channel, UInt32) => PendingSend
    @reassembly = {} of Tuple(PeerId, Channel, UInt32) => ReassemblyBuffer
    @next_msg_id : UInt32 = 0_u32
    @last_now : Float64 = 0.0

    def initialize(
      @inner : Transport,
      @rto : Float64 = 0.08,
      *,
      @adaptive_rto : Bool = false,
      @congestion_control : Bool = false,
      @mtu : Int32 = DEFAULT_MTU,
      @fragment_timeout : Float64 = 5.0,
      @max_retries : Int32? = nil,
      @keepalive_interval : Float64? = nil,
      @peer_timeout : Float64? = nil,
      @on_connect : Proc(PeerId, Nil)? = nil,
      @on_disconnect : Proc(PeerId, Nil)? = nil,
    )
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

    # Current AIMD congestion window (in packets) for *peer*.
    def cwnd(peer : PeerId) : Float64
      @cwnd.fetch(peer, INITIAL_CWND)
    end

    # Current session lifecycle state for *peer*.
    def session_state(peer : PeerId) : SessionState
      @session_state.fetch(peer, SessionState::Disconnected)
    end

    # Initiates a session handshake (`PACKET_HELLO`) to *peer*.
    def connect(peer : PeerId) : Nil
      @session_state[peer] = SessionState::Connecting
      @last_heard[peer] = @last_now
      frame = encode_frame(PACKET_HELLO, CHANNEL_REL, 0_u8, 0_u32, Bytes.empty)
      @inner.send(peer, frame, channel: CHANNEL_REL, reliable: false)
    end

    # Sends a graceful `PACKET_DISCONNECT` to *peer* and clears its pending state.
    def disconnect(peer : PeerId) : Nil
      frame = encode_frame(PACKET_DISCONNECT, CHANNEL_REL, 0_u8, 0_u32, Bytes.empty)
      @inner.send(peer, frame, channel: CHANNEL_REL, reliable: false)
      drop_peer(peer)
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
      @reassembly.clear
      @paced.clear
      @inner.close
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      if @mtu > 0 && payload.size > max_unfragmented_payload
        send_fragmented(to, payload, channel, reliable)
        return
      end
      if reliable && @congestion_control && in_flight_for(to) >= cwnd(to).to_i
        queue = (@paced[to] ||= Deque(PacedItem).new)
        queue << PacedItem.new(to, channel, payload.dup, reliable)
        return
      end
      send_single(to, channel, payload, reliable, PACKET_DATA)
    end

    def receive(now : Float64) : Array(Packet)
      @last_now = now
      resend_expired(now)
      prune_stale_fragments(now)
      tick_sessions(now)
      delivered = [] of Packet
      @inner.receive(now).each do |raw|
        @last_heard[raw.peer] = now
        handle_wire_packet(raw, delivered)
      end
      flush_paced if @congestion_control
      delivered
    end

    def pending_count : Int32
      @pending.size
    end

    private def max_unfragmented_payload : Int32
      {@mtu - HEADER_SIZE, 64}.max
    end

    private def max_fragment_chunk : Int32
      {@mtu - HEADER_SIZE - FRAG_HEADER_SIZE, 32}.max
    end

    private def send_fragmented(to : PeerId, payload : Bytes, channel : Channel, reliable : Bool) : Nil
      chunk_max = max_fragment_chunk
      frag_count = (payload.size + chunk_max - 1) // chunk_max
      raise ArgumentError.new("Payload exceeds maximum fragment count (65535)") if frag_count > UInt16::MAX
      @next_msg_id &+= 1_u32
      msg_id = @next_msg_id

      frag_count.times do |idx|
        start = idx * chunk_max
        len = {chunk_max, payload.size - start}.min
        frag_body = Bytes.new(FRAG_HEADER_SIZE + len)
        IO::ByteFormat::BigEndian.encode(msg_id, frag_body[0, 4])
        IO::ByteFormat::BigEndian.encode(idx.to_u16, frag_body[4, 2])
        IO::ByteFormat::BigEndian.encode(frag_count.to_u16, frag_body[6, 2])
        payload[start, len].copy_to(frag_body[FRAG_HEADER_SIZE, len])
        send_single(to, channel, frag_body, reliable, PACKET_FRAG)
        @fragments_sent += 1
      end
    end

    private def send_single(to : PeerId, channel : Channel, payload : Bytes, reliable : Bool, kind : UInt8) : Nil
      unless reliable
        frame = encode_frame(kind, channel, 0_u8, 0_u32, payload)
        @inner.send(to, frame, channel: channel, reliable: false)
        return
      end
      key = {to, channel}
      seq = (@next_seq[key]? || 0_u32) &+ 1_u32
      @next_seq[key] = seq
      frame = encode_frame(kind, channel, 1_u8, seq, payload)
      @pending[{to, channel, seq}] = PendingSend.new(to, channel, seq, frame, @last_now)
      @inner.send(to, frame, channel: channel, reliable: false)
    end

    private def in_flight_for(peer : PeerId) : Int32
      count = 0
      @pending.each_key { |(to, _, _)| count += 1 if to == peer }
      count
    end

    private def flush_paced : Nil
      @paced.each do |peer, queue|
        limit = cwnd(peer).to_i
        in_flight = in_flight_for(peer)
        while !queue.empty? && in_flight < limit
          item = queue.shift
          send_single(item.to, item.channel, item.payload, item.reliable?, PACKET_DATA)
          in_flight += 1 if item.reliable?
        end
      end
    end

    private def on_congestion_ack(peer : PeerId) : Nil
      return unless @congestion_control
      cur = @cwnd.fetch(peer, INITIAL_CWND)
      thresh = @ssthresh.fetch(peer, INITIAL_SSTHRESH)
      next_cwnd = cur < thresh ? cur + 1.0 : cur + (1.0 / cur)
      @cwnd[peer] = {next_cwnd, MAX_CWND}.min
    end

    private def on_congestion_loss(peer : PeerId) : Nil
      return unless @congestion_control
      cur = @cwnd.fetch(peer, INITIAL_CWND)
      halved = {cur * 0.5, MIN_CWND}.max
      @ssthresh[peer] = halved
      @cwnd[peer] = halved
    end

    private def resend_expired(now : Float64) : Nil
      dropped_peers = [] of PeerId
      @pending.each_value do |entry|
        timeout = rto_for(entry.to)
        timeout *= {1 << entry.retries, MAX_BACKOFF}.min if @adaptive_rto
        next unless now - entry.last_sent >= timeout
        if (limit = @max_retries) && entry.retries >= limit
          dropped_peers << entry.to unless dropped_peers.includes?(entry.to)
          next
        end
        @inner.send(entry.to, entry.frame, channel: entry.channel, reliable: false)
        entry.last_sent = now
        entry.retries += 1
        @retransmissions += 1
        on_congestion_loss(entry.to)
      end
      dropped_peers.each { |peer| drop_peer(peer) }
    end

    private def prune_stale_fragments(now : Float64) : Nil
      return if @reassembly.empty?
      @reassembly.reject! { |_, buf| now - buf.created_at >= @fragment_timeout }
    end

    private def tick_sessions(now : Float64) : Nil
      if interval = @keepalive_interval
        @session_state.each do |peer, state|
          next unless state.connected?
          last_sent = @last_keepalive_sent[peer]? || 0.0
          if now - last_sent >= interval
            @last_keepalive_sent[peer] = now
            frame = encode_frame(PACKET_KEEPALIVE, CHANNEL_REL, 0_u8, 0_u32, Bytes.empty)
            @inner.send(peer, frame, channel: CHANNEL_REL, reliable: false)
          end
        end
      end
      if timeout = @peer_timeout
        timed_out = [] of PeerId
        @last_heard.each do |peer, seen_at|
          next unless @session_state[peer]?.try { |state| !state.disconnected? }
          timed_out << peer if now - seen_at >= timeout
        end
        timed_out.each { |peer| drop_peer(peer) }
      end
    end

    private def drop_peer(peer : PeerId) : Nil
      was_active = @session_state[peer]?.try { |state| !state.disconnected? } || false
      @session_state[peer] = SessionState::Disconnected
      @pending.reject! { |(to, _, _), _| to == peer }
      @paced.delete(peer)
      @reassembly.reject! { |(from, _, _), _| from == peer }
      @on_disconnect.try(&.call(peer)) if was_active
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

      case kind
      when PACKET_ACK
        handle_ack(raw.peer, channel, seq, body)
      when PACKET_HELLO
        handle_hello(raw.peer)
      when PACKET_WELCOME
        mark_connected(raw.peer)
      when PACKET_KEEPALIVE
        # `@last_heard` already updated on receive.
      when PACKET_DISCONNECT
        drop_peer(raw.peer)
      when PACKET_DATA, PACKET_FRAG
        handle_data_or_frag(kind, raw.peer, channel, rel_flag, seq, body, delivered)
      end
    end

    private def handle_hello(peer : PeerId) : Nil
      mark_connected(peer)
      welcome = encode_frame(PACKET_WELCOME, CHANNEL_REL, 0_u8, 0_u32, Bytes.empty)
      @inner.send(peer, welcome, channel: CHANNEL_REL, reliable: false)
    end

    private def mark_connected(peer : PeerId) : Nil
      was_connected = @session_state[peer]?.try(&.connected?) || false
      @session_state[peer] = SessionState::Connected
      @last_heard[peer] = @last_now
      @on_connect.try(&.call(peer)) unless was_connected
    end

    private def handle_ack(peer : PeerId, channel : Channel, seq : UInt32, body : Bytes) : Nil
      process_single_ack(peer, channel, seq)
      return unless body.size >= 4
      ack_bits = IO::ByteFormat::BigEndian.decode(UInt32, body[0, 4])
      32.times do |bit|
        next if (ack_bits & (1_u32 << bit)) == 0_u32
        sack_seq = seq &- (bit + 1).to_u32
        if process_single_ack(peer, channel, sack_seq)
          @sack_acks_processed += 1
        end
      end
    end

    private def process_single_ack(peer : PeerId, channel : Channel, seq : UInt32) : Bool
      acked = @pending.delete({peer, channel, seq}) || return false
      if !acked.retransmitted? || !@srtt.has_key?(peer)
        sample_rtt(peer, @last_now - acked.first_sent)
      end
      on_congestion_ack(peer)
      true
    end

    private def handle_data_or_frag(
      kind : UInt8,
      peer : PeerId,
      channel : Channel,
      rel_flag : UInt8,
      seq : UInt32,
      body : Bytes,
      delivered : Array(Packet),
    ) : Nil
      if rel_flag == 0_u8
        deliver_payload(kind, peer, channel, body, false, delivered)
        return
      end

      ack_bits = record_received_seq(peer, channel, seq)
      send_ack(peer, channel, seq, ack_bits)
      deliver_reliable(kind, peer, channel, seq, body, delivered)
    end

    private def record_received_seq(peer : PeerId, channel : Channel, seq : UInt32) : UInt32
      key = {peer, channel}
      highest = @recv_highest[key]?
      bits = @recv_bits[key]? || 0_u32
      if highest.nil?
        @recv_highest[key] = seq
        @recv_bits[key] = 0_u32
        return 0_u32
      end
      if ReliableTransport.seq_gt?(seq, highest)
        shift = seq &- highest
        bits = shift < 32_u32 ? ((bits << shift) | (1_u32 << (shift - 1_u32))) : 0_u32
        @recv_highest[key] = seq
        @recv_bits[key] = bits
      elsif ReliableTransport.seq_lt?(seq, highest)
        diff = highest &- seq
        if diff >= 1_u32 && diff <= 32_u32
          bits |= (1_u32 << (diff - 1_u32))
          @recv_bits[key] = bits
        end
      end
      compute_sack_bits_for(seq, @recv_highest[key], @recv_bits[key])
    end

    private def compute_sack_bits_for(ack_seq : UInt32, highest : UInt32, highest_bits : UInt32) : UInt32
      return highest_bits if ack_seq == highest
      result = 0_u32
      if ReliableTransport.seq_lt?(ack_seq, highest)
        delta = highest &- ack_seq
        if delta < 32_u32
          result = highest_bits >> delta
        end
      end
      result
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

    private def send_ack(to : PeerId, channel : Channel, seq : UInt32, ack_bits : UInt32) : Nil
      sack_body = Bytes.new(4)
      IO::ByteFormat::BigEndian.encode(ack_bits, sack_body)
      ack = encode_frame(PACKET_ACK, channel, 0_u8, seq, sack_body)
      @inner.send(to, ack, channel: channel, reliable: false)
    end

    private def deliver_reliable(kind : UInt8, peer : PeerId, channel : Channel, seq : UInt32,
                                 body : Bytes, delivered : Array(Packet)) : Nil
      key = {peer, channel}
      expected = @expected_seq[key]? || 1_u32
      buf = (@reorder_buf[key] ||= {} of UInt32 => Bytes)
      if ReliableTransport.seq_lt?(seq, expected) || buf.has_key?(seq)
        @duplicates_discarded += 1
        return
      end
      # Tag stored body with 1-byte kind prefix so fragments and data preserve order.
      tagged = Bytes.new(body.size + 1)
      tagged[0] = kind
      body.copy_to(tagged[1, body.size]) unless body.empty?
      buf[seq] = tagged
      while ready = buf.delete(expected)
        deliver_payload(ready[0], peer, channel, ready[1..], true, delivered)
        expected &+= 1_u32
      end
      @expected_seq[key] = expected
    end

    private def deliver_payload(kind : UInt8, peer : PeerId, channel : Channel,
                                body : Bytes, reliable : Bool, delivered : Array(Packet)) : Nil
      if kind == PACKET_DATA
        delivered << Packet.new(peer, channel, body, reliable)
        return
      end
      return if body.size < FRAG_HEADER_SIZE
      msg_id = IO::ByteFormat::BigEndian.decode(UInt32, body[0, 4])
      frag_idx = IO::ByteFormat::BigEndian.decode(UInt16, body[4, 2]).to_i
      frag_count = IO::ByteFormat::BigEndian.decode(UInt16, body[6, 2]).to_i
      return if frag_count <= 0 || frag_idx >= frag_count
      key = {peer, channel, msg_id}
      reasm = (@reassembly[key] ||= ReassemblyBuffer.new(frag_count, @last_now))
      if merged = reasm.add(frag_idx, body[FRAG_HEADER_SIZE..])
        @reassembly.delete(key)
        @fragments_reassembled += 1
        delivered << Packet.new(peer, channel, merged, reliable)
      end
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

  # Non-blocking IPv4/IPv6 UDP transport suitable for LAN/internet multiplayer
  # and wrapped by `ReliableTransport` for reliable sequenced channels.
  #
  # A lightweight reader fiber receives datagrams cooperatively from the OS
  # event loop and pushes them into a lock-free `Garnet::MpscQueue(Packet)`,
  # so `#receive` never blocks the game simulation thread.
  class UdpTransport < Transport
    getter local_peer : PeerId
    getter port : Int32
    getter? ipv6 : Bool
    getter? accept_unknown : Bool
    property on_unknown_peer : Proc(PeerId, Socket::IPAddress, Nil)?
    @socket : UDPSocket
    @peers = {} of PeerId => Socket::IPAddress
    @by_addr = {} of String => PeerId
    @peer_lock = Garnet::FiberRWLock.new
    @incoming = Garnet::MpscQueue(Packet).new
    @next_dynamic_peer : PeerId = 1_u32
    @closed = Atomic(Bool).new(false)

    def initialize(
      @local_peer : PeerId,
      host : String = "127.0.0.1",
      port : Int32 = 0,
      *,
      ipv6 : Bool? = nil,
      @accept_unknown : Bool = false,
      @on_unknown_peer : Proc(PeerId, Socket::IPAddress, Nil)? = nil,
    )
      @ipv6 = ipv6.nil? ? host.includes?(":") : ipv6
      family = @ipv6 ? Socket::Family::INET6 : Socket::Family::INET
      @socket = UDPSocket.new(family)
      @socket.bind(host, port)
      @port = @socket.local_address.port
      start_reader_fiber
    end

    def register_peer(peer : PeerId, host : String, port : Int32) : Nil
      addr = Socket::IPAddress.new(host, port)
      key = addr_key(addr)
      @peer_lock.write do
        @peers[peer] = addr
        @by_addr[key] = peer
        @next_dynamic_peer = peer &+ 1_u32 if peer >= @next_dynamic_peer
      end
    end

    def unregister_peer(peer : PeerId) : Nil
      @peer_lock.write do
        if addr = @peers.delete(peer)
          @by_addr.delete(addr_key(addr))
        end
      end
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed.get(:acquire)
      addr = @peer_lock.read { @peers[to]? } || raise KeyError.new("Unknown UDP peer #{to}")
      frame = Bytes.new(payload.size + 1)
      frame[0] = channel
      payload.copy_to(frame[1, payload.size]) unless payload.empty?
      @socket.send(frame, to: addr)
    end

    def receive(now : Float64) : Array(Packet)
      return [] of Packet if @closed.get(:acquire)
      Fiber.yield
      @incoming.drain_all
    end

    def connected_peers : Array(PeerId)
      @peer_lock.read { @peers.keys.sort! }
    end

    def close : Nil
      _, swapped = @closed.compare_and_set(false, true, :acquire_release, :acquire)
      return unless swapped
      @socket.close
    end

    private def addr_key(addr : Socket::IPAddress) : String
      "[#{addr.address}]:#{addr.port}"
    end

    private def start_reader_fiber : Nil
      spawn(name: "garnet.udp.#{@port}") do
        recv_buf = Bytes.new(65_535)
        until @closed.get(:acquire)
          begin
            bytes_read, addr = @socket.receive(recv_buf)
          rescue IO::Error | Socket::Error
            break if @closed.get(:acquire)
            next
          end
          next if bytes_read < 1
          peer = resolve_sender(addr) || next
          channel = recv_buf[0]
          body = recv_buf[1, bytes_read - 1].dup
          @incoming.push(Packet.new(peer, channel, body, false))
        end
      end
    end

    private def resolve_sender(addr : Socket::IPAddress) : PeerId?
      key = addr_key(addr)
      if known = @peer_lock.read { @by_addr[key]? }
        return known
      end
      return unless @accept_unknown
      assigned = @peer_lock.write do
        if existing = @by_addr[key]?
          existing
        else
          peer_id = @next_dynamic_peer
          @next_dynamic_peer &+= 1_u32
          @peers[peer_id] = addr
          @by_addr[key] = peer_id
          peer_id
        end
      end
      @on_unknown_peer.try(&.call(assigned, addr))
      assigned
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

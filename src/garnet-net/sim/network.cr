module Garnet::Net
  # Counters of one direction of a simulated link.
  class LinkStats
    getter sent_packets : Int64 = 0_i64
    getter sent_bytes : Int64 = 0_i64
    # Packets lost to `NetworkConditions#loss_rate`.
    getter lost_packets : Int64 = 0_i64
    # Packets dropped because the bandwidth queue was full.
    getter queue_dropped : Int64 = 0_i64
    # Packets dropped because either end was disconnected.
    getter disconnect_dropped : Int64 = 0_i64
    # Extra copies created by `NetworkConditions#duplicate_rate`.
    getter duplicated_packets : Int64 = 0_i64
    # Bytes sent per channel.
    getter channel_bytes = {} of Channel => Int64

    # Packets that never arrive, for any reason.
    def dropped_packets : Int64
      @lost_packets + @queue_dropped + @disconnect_dropped
    end

    # Fraction of sent packets that never arrive.
    def loss_ratio : Float64
      @sent_packets == 0 ? 0.0 : dropped_packets / @sent_packets
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "sent_packets", @sent_packets
        json.field "sent_bytes", @sent_bytes
        json.field "lost_packets", @lost_packets
        json.field "queue_dropped", @queue_dropped
        json.field "disconnect_dropped", @disconnect_dropped
        json.field "duplicated_packets", @duplicated_packets
        json.field "channel_bytes" do
          json.object { @channel_bytes.each { |channel, bytes| json.field channel.to_s, bytes } }
        end
      end
    end

    protected def sent(channel : Channel, bytes : Int32) : Nil
      @sent_packets += 1
      @sent_bytes += bytes
      @channel_bytes[channel] = (@channel_bytes[channel]? || 0_i64) + bytes
    end

    protected def lost : Nil
      @lost_packets += 1
    end

    protected def queue_full : Nil
      @queue_dropped += 1
    end

    protected def disconnected : Nil
      @disconnect_dropped += 1
    end

    protected def duplicated : Nil
      @duplicated_packets += 1
    end
  end

  # One direction of a simulated link between two peers.
  #
  # Each link draws from its own `DeterministicRng`, seeded from the network
  # seed and the two peer ids, and draws the same number of values for every
  # packet. So one link's traffic never changes another link's randomness,
  # and changing one condition (say, loss) doesn't reshuffle the others.
  class SimulatedLink
    DRAWS_PER_PACKET = 6

    getter from : PeerId
    getter to : PeerId
    property conditions : NetworkConditions
    getter stats = LinkStats.new
    @rng : DeterministicRng
    @busy_until = 0.0

    def initialize(@from : PeerId, @to : PeerId, @conditions : NetworkConditions, seed : UInt64)
      @rng = DeterministicRng.new(SimulatedLink.mix(seed, @from, @to))
    end

    # :nodoc:
    def self.mix(seed : UInt64, from : PeerId, to : PeerId) : UInt64
      rng = DeterministicRng.new(seed ^ (from.to_u64 << 32 | to.to_u64) &* 0x9e3779b97f4a7c15_u64)
      rng.next_u64
    end

    # Shapes one packet of *size* bytes sent at *sent_at* with
    # *extra_latency* seconds of spikes. Returns the arrival times of the
    # copies that get through: none, one, or two when duplicated.
    protected def shape(size : Int32, sent_at : Float64, extra_latency : Float64) : Array(Float64)
      c = @conditions
      draws = StaticArray(Float64, DRAWS_PER_PACKET).new { @rng.next_f64 }
      arrivals = [] of Float64
      return arrivals.tap { @stats.lost } if draws[0] < c.loss_rate

      depart = sent_at
      if c.bandwidth > 0.0
        start = {sent_at, @busy_until}.max
        if (start - sent_at) * c.bandwidth > c.queue_limit
          @stats.queue_full
          return arrivals
        end
        depart = start + size / c.bandwidth
        @busy_until = depart
      end

      base = depart + c.latency_ms / 1000.0 + extra_latency
      reorder = draws[2] < c.reorder_rate ? 0.025 + draws[3] * 0.04 : 0.0
      arrivals << {base + jitter(draws[1]) + reorder, depart}.max
      if draws[4] < c.duplicate_rate
        @stats.duplicated
        arrivals << {base + jitter(draws[5]), depart}.max
      end
      arrivals
    end

    private def jitter(draw : Float64) : Float64
      (draw * 2.0 - 1.0) * (@conditions.jitter_ms / 1000.0)
    end
  end

  # Something that happened on a `SimulatedNetwork`, for timelines and logs.
  record NetworkEvent, time : Float64, kind : String, peer : PeerId?, detail : String do
    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "time", time
        json.field "kind", kind
        json.field "peer", peer
        json.field "detail", detail
      end
    end
  end

  # A deterministic simulated network joining several in-process peers.
  #
  # Each peer attaches a `SimTransport`. Sends land in the transport's
  # outbox; `#collect` (called by `PeerSession` after every step, on one
  # thread) shapes them in peer id order through the per-direction
  # `SimulatedLink`s, which apply latency, jitter, loss, duplication,
  # reordering and a bandwidth cap, and files each surviving copy in the
  # receiver's inbox with its arrival time. Because peers only touch their
  # own transport while they step, peers can step on different threads and
  # the results stay the same for a seed.
  #
  # Scripted events run at network time in `#advance`: `#at` for any change,
  # `#disconnect`/`#reconnect` (or `#outage`) and `#spike` for added latency.
  class SimulatedNetwork
    private record Scheduled, time : Float64, order : Int64, action : Proc(SimulatedNetwork, Nil)
    private record Spike, peer : PeerId?, from : Float64, until : Float64, extra : Float64

    getter seed : UInt64
    getter default_conditions : NetworkConditions
    # Network time: the end of the last `#advance`.
    getter now : Float64 = 0.0
    getter events = [] of NetworkEvent
    @transports = {} of PeerId => SimTransport
    @links = {} of Tuple(PeerId, PeerId) => SimulatedLink
    @disconnected = Set(PeerId).new
    @scheduled = [] of Scheduled
    @scheduled_order = 0_i64
    @spikes = [] of Spike
    @arrival_order = 0_i64

    def initialize(@seed : UInt64 = 1_u64, @default_conditions : NetworkConditions = NetworkConditions.new)
    end

    # Attaches *peer* and returns its transport.
    def attach(peer : PeerId) : SimTransport
      raise ArgumentError.new("Peer #{peer} is already attached") if @transports.has_key?(peer)
      transport = SimTransport.new(peer, self)
      @transports[peer] = transport
      transport
    end

    def peers : Array(PeerId)
      @transports.keys.sort!
    end

    def transport(peer : PeerId) : SimTransport
      @transports[peer]? || raise KeyError.new("Peer #{peer} is not attached")
    end

    # The link from *from* to *to*, created with the default conditions.
    def link(from : PeerId, to : PeerId) : SimulatedLink
      @links[{from, to}] ||= SimulatedLink.new(from, to, @default_conditions, @seed)
    end

    # Every link that has carried traffic or has conditions, by (from, to).
    def links : Array(SimulatedLink)
      @links.keys.sort!.map { |key| @links[key] }
    end

    # Sets the conditions of the link from *from* to *to* only.
    def set_link(from : PeerId, to : PeerId, conditions : NetworkConditions) : Nil
      link(from, to).conditions = conditions
      log("conditions", from, "to #{to}: #{describe(conditions)}")
    end

    # Sets *peer*'s outgoing links to *up* and incoming links to *down*,
    # towards every other attached peer.
    def set_conditions(peer : PeerId, *, up : NetworkConditions, down : NetworkConditions = up) : Nil
      @transports.each_key do |other|
        next if other == peer
        link(peer, other).conditions = up
        link(other, peer).conditions = down
      end
      log("conditions", peer, "up #{describe(up)}, down #{describe(down)}")
    end

    def connected?(peer : PeerId) : Bool
      @transports.has_key?(peer) && !@disconnected.includes?(peer)
    end

    # Cuts *peer* off: packets to and from it are dropped, including those
    # in flight, until `#reconnect`.
    def disconnect(peer : PeerId) : Nil
      return unless @disconnected.add?(peer)
      @transports.each do |id, transport|
        if id == peer
          transport.purge { |_| true }
        else
          transport.purge { |from| from == peer }
        end
      end
      log("disconnect", peer, "")
    end

    def reconnect(peer : PeerId) : Nil
      return unless @disconnected.delete(peer)
      log("reconnect", peer, "")
    end

    # Runs *action* when network time reaches *time*. Actions due at the
    # same time run in the order they were added.
    def at(time : Float64, &action : SimulatedNetwork -> Nil) : Nil
      @scheduled << Scheduled.new(time, @scheduled_order, action)
      @scheduled_order += 1
      @scheduled.sort_by! { |item| {item.time, item.order} }
    end

    # Disconnects *peer* at *time* and reconnects it *duration* seconds later.
    def outage(peer : PeerId, *, at time : Float64, duration : Float64) : Nil
      at(time, &.disconnect(peer))
      at(time + duration, &.reconnect(peer))
    end

    # Adds *extra_ms* of latency to packets sent between *time* and
    # *time + duration*, on links touching *peer* (every link when `nil`).
    def spike(extra_ms : Float64, *, at time : Float64, duration : Float64, peer : PeerId? = nil) : Nil
      @spikes << Spike.new(peer, time, time + duration, extra_ms / 1000.0)
      at(time) { |net| net.log("spike", peer, "+#{extra_ms} ms for #{duration} s") }
    end

    # Runs the scripted actions due by *time* and moves network time there.
    def advance(time : Float64) : Nil
      while (first = @scheduled.first?) && first.time <= time
        @scheduled.shift
        @now = {first.time, @now}.max
        first.action.call(self)
      end
      @now = {time, @now}.max
    end

    # Moves every transport's outbox onto the links, in peer id order.
    def collect : Nil
      peers.each do |from|
        @transports[from].take_outbox do |message|
          route(from, message)
        end
      end
    end

    # Spike latency in seconds for a packet from *from* to *to* sent at *time*.
    def extra_latency(from : PeerId, to : PeerId, time : Float64) : Float64
      @spikes.sum(0.0) do |spike|
        active = spike.from <= time < spike.until
        touches = spike.peer.nil? || spike.peer == from || spike.peer == to
        active && touches ? spike.extra : 0.0
      end
    end

    # :nodoc:
    def reachable_from(peer : PeerId) : Array(PeerId)
      return [] of PeerId unless connected?(peer)
      peers.select { |other| other != peer && connected?(other) }
    end

    protected def log(kind : String, peer : PeerId?, detail : String) : Nil
      @events << NetworkEvent.new(@now, kind, peer, detail)
    end

    private def route(from : PeerId, message : SimTransport::Outgoing) : Nil
      to = message.to
      link = link(from, to)
      link.stats.sent(message.channel, message.payload.size)
      receiver = @transports[to]?
      if receiver.nil? || !connected?(from) || !connected?(to)
        link.stats.disconnected
        return
      end
      extra = extra_latency(from, to, message.sent_at)
      link.shape(message.payload.size, message.sent_at, extra).each do |arrival|
        receiver.arrive(from, message, arrival, @arrival_order)
        @arrival_order += 1
      end
    end

    private def describe(conditions : NetworkConditions) : String
      String.build do |io|
        io << conditions.latency_ms << "±" << conditions.jitter_ms << " ms"
        io << ", loss " << conditions.loss_rate if conditions.loss_rate > 0.0
        io << ", dup " << conditions.duplicate_rate if conditions.duplicate_rate > 0.0
        io << ", reorder " << conditions.reorder_rate if conditions.reorder_rate > 0.0
        io << ", " << conditions.bandwidth << " B/s" if conditions.bandwidth > 0.0
      end
    end
  end

  # A peer's transport on a `SimulatedNetwork`.
  #
  # Only its own peer touches it while stepping: sends go to a local outbox
  # and receives read a local inbox. It also keeps the peer's wire traffic
  # counters and bytes per second per channel over a sliding *window*.
  class SimTransport < Transport
    # :nodoc:
    record Outgoing, to : PeerId, channel : Channel, payload : Bytes, reliable : Bool, sent_at : Float64
    private record Arrival, from : PeerId, channel : Channel, payload : Bytes, reliable : Bool,
      at : Float64, order : Int64
    private record Sample, time : Float64, channel : Channel, bytes : Int32

    getter local_peer : PeerId
    getter network : SimulatedNetwork
    # Time of the last send or receive.
    property clock : Float64 = 0.0
    # Seconds covered by `#bytes_per_second`.
    property window : Float64 = 1.0
    getter packets_sent : Int64 = 0_i64
    getter packets_received : Int64 = 0_i64
    getter bytes_sent = {} of Channel => Int64
    getter bytes_received = {} of Channel => Int64
    # Packets received from each peer.
    getter received_from = {} of PeerId => Int64
    @outbox = [] of Outgoing
    @inbox = [] of Arrival
    @sent_window = Deque(Sample).new
    @received_window = Deque(Sample).new
    @closed = false

    def initialize(@local_peer : PeerId, @network : SimulatedNetwork)
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed
      @outbox << Outgoing.new(to, channel, payload.dup, reliable, @clock)
      @packets_sent += 1
      @bytes_sent[channel] = (@bytes_sent[channel]? || 0_i64) + payload.size
      @sent_window << Sample.new(@clock, channel, payload.size)
    end

    def receive(now : Float64) : Array(Packet)
      return [] of Packet if @closed
      @clock = now
      ready, @inbox = @inbox.partition { |arrival| arrival.at <= now }
      ready.sort_by! { |arrival| {arrival.at, arrival.order} }
      ready.map do |arrival|
        @packets_received += 1
        @bytes_received[arrival.channel] = (@bytes_received[arrival.channel]? || 0_i64) + arrival.payload.size
        @received_from[arrival.from] = (@received_from[arrival.from]? || 0_i64) + 1
        @received_window << Sample.new(now, arrival.channel, arrival.payload.size)
        Packet.new(arrival.from, arrival.channel, arrival.payload, arrival.reliable)
      end
    end

    def connected_peers : Array(PeerId)
      @network.reachable_from(@local_peer)
    end

    def close : Nil
      @closed = true
      @outbox.clear
      @inbox.clear
    end

    def closed? : Bool
      @closed
    end

    # Packets in flight towards this peer.
    def in_flight : Int32
      @inbox.size
    end

    # Bytes per second sent (*incoming* false) or received (true) on each
    # channel over the last `#window` seconds before `#clock`.
    def bytes_per_second(*, incoming : Bool = false) : Hash(Channel, Float64)
      samples = incoming ? @received_window : @sent_window
      horizon = @clock - @window
      while (first = samples.first?) && first.time <= horizon
        samples.shift
      end
      rates = {} of Channel => Float64
      samples.each { |sample| rates[sample.channel] = (rates[sample.channel]? || 0.0) + sample.bytes / @window }
      rates
    end

    protected def take_outbox(& : Outgoing ->) : Nil
      @outbox.each { |message| yield message }
      @outbox.clear
    end

    protected def arrive(from : PeerId, message : Outgoing, at : Float64, order : Int64) : Nil
      return if @closed
      @inbox << Arrival.new(from, message.channel, message.payload, message.reliable, at, order)
    end

    protected def purge(& : PeerId -> Bool) : Nil
      @inbox.reject! { |arrival| yield arrival.from }
    end
  end
end

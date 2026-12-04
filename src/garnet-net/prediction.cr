module Garnet::Net
  # One fixed-step input frame stamped with its simulation tick.
  record TickInput(TInput), tick : UInt32, input : TInput

  # Metrics exposed for Diagnostics and headless convergence assertions.
  struct ReconciliationMetrics
    getter reconciliations : Int64 = 0_i64
    getter rollbacks : Int64 = 0_i64
    getter replayed_ticks : Int64 = 0_i64
    getter last_error : Float64 = 0.0
    getter max_error : Float64 = 0.0

    def record(error : Float64, rolled_back : Bool, replayed : Int32) : self
      @reconciliations += 1
      @last_error = error
      @max_error = error if error > @max_error
      if rolled_back
        @rollbacks += 1
        @replayed_ticks += replayed.to_i64
      end
      self
    end

    # Adds the counts since *since* (an earlier copy of these metrics) to
    # *diagnostics*' `:net_reconciliations`, `:net_rollbacks` and
    # `:net_replayed_ticks` counters, which add up.
    def publish(diagnostics : Garnet::Diagnostics, since : ReconciliationMetrics = ReconciliationMetrics.new) : Nil
      diagnostics.count(:net_reconciliations, @reconciliations - since.reconciliations)
      diagnostics.count(:net_rollbacks, @rollbacks - since.rollbacks)
      diagnostics.count(:net_replayed_ticks, @replayed_ticks - since.replayed_ticks)
    end
  end

  # Client-side prediction and rollback reconciler over fixed-step inputs and
  # deterministic state stepping (`simulate(state, input) -> next_state`).
  class ClientPredictor(TInput, TState)
    private record PredictedFrame(TInput, TState),
      tick : UInt32, input : TInput, state : TState

    getter current_tick : UInt32 = 0_u32
    getter state : TState
    getter metrics = ReconciliationMetrics.new
    getter history_limit : Int32
    @history = Deque(PredictedFrame(TInput, TState)).new
    @step : Proc(TState, TInput, TState)
    @error_fn : Proc(TState, TState, Float64)
    @tolerance : Float64

    def initialize(initial_state : TState,
                   @step : Proc(TState, TInput, TState),
                   @error_fn : Proc(TState, TState, Float64),
                   *, @tolerance : Float64 = 1e-4, @history_limit : Int32 = 256)
      @state = initial_state
    end

    # Predicts one local simulation tick with *input* and records it in history.
    def predict(input : TInput) : Tuple(UInt32, TState)
      @current_tick &+= 1_u32
      @state = @step.call(@state, input)
      @history.shift if @history.size >= @history_limit
      @history << PredictedFrame(TInput, TState).new(@current_tick, input, @state)
      {@current_tick, @state}
    end

    # Reconciles against an authoritative server state at *server_tick*.
    # If the predicted state at *server_tick* diverges by more than `@tolerance`,
    # rolls back to *authoritative* and deterministically replays every buffered
    # input after *server_tick*. Returns `true` if a rollback occurred.
    def reconcile(server_tick : UInt32, authoritative : TState) : Bool
      recorded = @history.find { |frame| frame.tick == server_tick }
      @history.reject! { |frame| frame.tick <= server_tick }

      if recorded.nil?
        # Nothing predicted for *server_tick* to compare with (it is older
        # than the history, or was reconciled already and the server
        # changed the state since): replay what is left from the server's
        # state, and count a rollback if that moved the prediction.
        @current_tick = server_tick if server_tick > @current_tick
        previous = @state
        replay(authoritative)
        err = @error_fn.call(previous, @state)
        rolled_back = err > @tolerance && !@history.empty?
        @metrics = @metrics.record(err, rolled_back, rolled_back ? @history.size : 0)
        return rolled_back
      end

      err = @error_fn.call(recorded.state, authoritative)
      if err <= @tolerance
        @metrics = @metrics.record(err, false, 0)
        return false
      end

      replay(authoritative)
      @metrics = @metrics.record(err, true, @history.size)
      true
    end

    # Rolls back to *authoritative* and replays every buffered input.
    private def replay(authoritative : TState) : Nil
      replayed_state = authoritative
      rebuilt = Deque(PredictedFrame(TInput, TState)).new(@history.size)
      @history.each do |frame|
        replayed_state = @step.call(replayed_state, frame.input)
        rebuilt << PredictedFrame(TInput, TState).new(frame.tick, frame.input, replayed_state)
      end
      @history = rebuilt
      @state = replayed_state
    end

    def pending_inputs : Int32
      @history.size
    end
  end
end

module Garnet::Net
  # Encodes one input value for `ClientPrediction` and `ServerInputs`.
  struct InputCodec(T)
    def initialize(@encode : Proc(T, IO, Nil), @decode : Proc(IO, T))
    end

    def encode(value : T, io : IO) : Nil
      @encode.call(value, io)
    end

    def decode(io : IO) : T
      @decode.call(io)
    end

    # A packet of inputs for consecutive ticks starting at *first*.
    def encode_batch(first : UInt32, inputs : Array(T)) : Bytes
      io = IO::Memory.new
      Wire.write_uvarint(io, first.to_u64)
      Wire.write_uvarint(io, inputs.size.to_u64)
      inputs.each { |input| encode(input, io) }
      io.to_slice
    end

    # Yields each tick and input of a packet from `#encode_batch`.
    def decode_batch(bytes : Bytes, & : UInt32, T ->) : Nil
      io = IO::Memory.new(bytes)
      tick = Wire.read_uvarint(io).to_u32
      count = Wire.read_uvarint(io)
      raise IO::Error.new("Too many inputs") if count > 1024
      count.times do
        yield tick, decode(io)
        tick &+= 1_u32
      end
    end
  end

  # Prediction counters of a client World, a resource kept by
  # `ClientPrediction` and reported by `PeerStats`.
  class PredictionStats
    getter metrics = ReconciliationMetrics.new
    # Corrections that started visual smoothing.
    getter smoothed_corrections : Int64 = 0_i64
    # Size (by the error function) of the last rollback's correction.
    getter last_correction : Float64 = 0.0
    getter pending_inputs : Int32 = 0
    getter last_ack : UInt32 = 0_u32

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "reconciliations", @metrics.reconciliations
        json.field "rollbacks", @metrics.rollbacks
        json.field "replayed_ticks", @metrics.replayed_ticks
        json.field "max_error", @metrics.max_error
        json.field "smoothed_corrections", @smoothed_corrections
        json.field "last_correction", @last_correction
        json.field "pending_inputs", @pending_inputs
        json.field "last_ack", @last_ack
      end
    end

    protected def update(@metrics : ReconciliationMetrics, @pending_inputs : Int32, @last_ack : UInt32) : Nil
    end

    protected def corrected(size : Float64, smoothed : Bool) : Nil
      @last_correction = size
      @smoothed_corrections += 1 if smoothed
    end
  end

  # Client-side prediction for one locally controlled entity, as a plugin
  # around `ClientPredictor`. The server half is `ServerInputs`.
  #
  # Every fixed tick (at *order*, after `ClientReplication` has applied the
  # newest snapshot):
  #
  # 1. **Reconcile.** When the avatar's replicated `InputAck` moved on, or
  #    the authoritative state read from the avatar with *read_state*
  #    changed without it (the server moved the avatar itself),
  #    `ClientPredictor#reconcile` rolls back and replays the inputs the
  #    server hadn't applied yet.
  # 2. **Predict.** *sample* reads this tick's input; *step* advances the
  #    predicted state, and the input joins the buffer.
  # 3. **Smooth.** A rollback moves the predicted state at once, but with
  #    *blend* the shown state (`#display`) eases over *smoothing_ticks*
  #    from where the player was heading (the old prediction, still
  #    stepped with new inputs) to the corrected prediction, so a
  #    correction never teleports. Without *blend* the display snaps.
  #    *write_display* puts the shown state into the World, into a
  #    component that isn't replicated (say, the transform you render).
  # 4. **Send.** The inputs the server hasn't acknowledged, at most the last
  #    *redundancy*, go to the server on the unreliable `CHANNEL_INPUT`, so
  #    a lost packet is covered by the next.
  #
  # The avatar is the first entity this client owns (`NetId#owner`) that
  # has an `InputAck`, unless *avatar* finds it. *active* can pause
  # prediction (no input is sampled or sent while it returns false).
  # `PredictionStats` is installed as a resource, and with a
  # `Garnet::Diagnostics` resource the `:net_reconciliations`,
  # `:net_rollbacks` and `:net_replayed_ticks` counters grow.
  class ClientPrediction(TInput, TState)
    include Garnet::Plugin

    getter predictor : ClientPredictor(TInput, TState)
    getter stats = PredictionStats.new
    getter smoothing_ticks : Int32
    getter redundancy : Int32
    getter order : Int32
    @display : TState
    @ghost : TState? = nil
    @blend_tick = 0
    @last_ack = 0_u32
    @inputs = Deque(TickInput(TInput)).new
    @published = ReconciliationMetrics.new
    @last_authoritative : TState? = nil

    def initialize(initial : TState, *, @codec : InputCodec(TInput),
                   @step : Proc(TState, TInput, TState),
                   error : Proc(TState, TState, Float64),
                   @sample : Proc(Garnet::World, TInput),
                   @read_state : Proc(Garnet::World, Garnet::Entity, TState),
                   @write_display : Proc(Garnet::World, TState, Nil)? = nil,
                   @blend : Proc(TState, TState, Float64, TState)? = nil,
                   @avatar : Proc(Garnet::World, Garnet::Entity?)? = nil,
                   @active : Proc(Garnet::World, Bool)? = nil,
                   @smoothing_ticks : Int32 = 6, @redundancy : Int32 = 8,
                   tolerance : Float64 = 1e-4, history_limit : Int32 = 256, @order : Int32 = 0)
      raise ArgumentError.new("redundancy must be positive") if @redundancy < 1
      raise ArgumentError.new("smoothing_ticks must be positive") if @smoothing_ticks < 1
      @predictor = ClientPredictor(TInput, TState).new(initial, @step, error,
        tolerance: tolerance, history_limit: history_limit)
      @display = initial
    end

    def build(world : Garnet::World) : Nil
      endpoint = world.plugin(EndpointPlugin).endpoint
      world.add_resource(@stats)
      world.schedule.add(:fixed_update, order: @order, name: "net.client_prediction") do |current, _|
        update(current, endpoint)
      end
    end

    # The predicted state (ahead of the server by the unacknowledged inputs).
    def state : TState
      @predictor.state
    end

    # The state to show: `#state`, or on its way there after a correction.
    def display : TState
      @display
    end

    # Whether a correction is still being eased out.
    def smoothing? : Bool
      !@ghost.nil?
    end

    # The newest input tick the server acknowledged.
    def last_ack : UInt32
      @last_ack
    end

    private def update(world : Garnet::World, endpoint : Endpoint) : Nil
      avatar = find_avatar(world, endpoint.peer)
      reconcile(world, avatar) if avatar
      if @active.nil? || @active.try(&.call(world))
        input = @sample.call(world)
        tick, _ = @predictor.predict(input)
        @inputs << TickInput(TInput).new(tick, input)
        @inputs.shift if @inputs.size > @redundancy
        # The old path keeps following the player's input while it fades.
        @ghost = @ghost.try { |ghost| @step.call(ghost, input) }
        send_inputs(endpoint)
      end
      smooth
      @write_display.try(&.call(world, @display))
      @stats.update(@predictor.metrics, @predictor.pending_inputs, @last_ack)
      world.resource?(Garnet::Diagnostics).try { |diagnostics| publish(diagnostics) }
    end

    # Diagnostics counters add up, so only this tick's increments go in.
    private def publish(diagnostics : Garnet::Diagnostics) : Nil
      metrics = @predictor.metrics
      metrics.publish(diagnostics, since: @published)
      @published = metrics
    end

    private def find_avatar(world : Garnet::World, peer : PeerId) : Garnet::Entity?
      if finder = @avatar
        return finder.call(world)
      end
      found = nil.as(Garnet::Entity?)
      world.query(NetId, InputAck) do |entity, net_id, _|
        found ||= entity if net_id.owner == peer && !entity.dead?
      end
      found
    end

    private def reconcile(world : Garnet::World, avatar : Garnet::Entity) : Nil
      ack = avatar[InputAck]?.try(&.tick) || return
      authoritative = @read_state.call(world, avatar)
      # A new ack, or the server changed the avatar on its own (a knockback
      # while the player stands still) since the last one.
      return unless ack > @last_ack || authoritative != @last_authoritative
      @last_ack = ack if ack > @last_ack
      @last_authoritative = authoritative
      @inputs.reject! { |input| input.tick <= ack }
      before = @predictor.state
      if @predictor.reconcile(@last_ack, authoritative)
        size = @predictor.metrics.last_error
        if @blend
          @ghost = @display
          @blend_tick = 0
        end
        @stats.corrected(size, !@blend.nil?)
      elsif @predictor.state != before
        # No prediction to compare (an ack before or beyond the history):
        # the state snapped to the server's.
        @ghost = @display if @blend
        @blend_tick = 0
      end
      @display = @predictor.state if @ghost.nil?
    end

    # Moves the shown state one tick further from the old path (the ghost)
    # to the prediction.
    private def smooth : Nil
      state = @predictor.state
      if (stepped = @ghost) && (blend = @blend)
        @blend_tick += 1
        if @blend_tick >= @smoothing_ticks
          @ghost = nil
          @display = state
        else
          @display = blend.call(stepped, state, @blend_tick / @smoothing_ticks)
        end
      else
        @display = state
      end
    end

    private def send_inputs(endpoint : Endpoint) : Nil
      return if @inputs.empty?
      first = @inputs.first
      # Inputs are buffered for consecutive ticks; a reconcile that jumped
      # the tick forward leaves a gap, so only send the run ending now.
      run = [] of TInput
      tick = first.tick
      @inputs.each do |input|
        if input.tick != tick
          run.clear
          first = input
          tick = input.tick
        end
        run << input.input
        tick &+= 1_u32
      end
      endpoint.send(SERVER_PEER, @codec.encode_batch(first.tick, run), channel: CHANNEL_INPUT)
    end
  end

  # Input counters of a server World, a resource kept by `ServerInputs`.
  class InputStats
    # Inputs applied per client.
    getter applied = Hash(PeerId, Int64).new(0_i64)
    # Input ticks that never arrived before a later one was applied.
    getter skipped = Hash(PeerId, Int64).new(0_i64)
    # The newest input tick applied per client.
    getter last = {} of PeerId => UInt32

    # A copy that doesn't change as the original does.
    def dup : InputStats
      copy = InputStats.new
      copy.applied.merge!(@applied)
      copy.skipped.merge!(@skipped)
      copy.last.merge!(@last)
      copy
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "applied" { json.object { @applied.each { |peer, count| json.field peer.to_s, count } } }
        json.field "skipped" { json.object { @skipped.each { |peer, count| json.field peer.to_s, count } } }
        json.field "last" { json.object { @last.each { |peer, tick| json.field peer.to_s, tick } } }
      end
    end
  end

  # Server half of `ClientPrediction`: collects client inputs from
  # `CHANNEL_INPUT` (dropping duplicates and ticks already applied) and,
  # every fixed tick at *order*, calls *apply* with each client's new inputs
  # in tick order. A tick that never arrived is skipped (counted in
  # `InputStats#skipped`). It then sets `InputAck` on the client's avatar
  # (the first entity it owns, unless *avatar* finds it), so the snapshot
  # that carries the resulting state also carries which input it reflects.
  # At most *max_buffered* future inputs are held per client.
  class ServerInputs(TInput)
    include Garnet::Plugin

    getter stats = InputStats.new
    getter order : Int32
    @pending = {} of PeerId => Hash(UInt32, TInput)

    def initialize(@codec : InputCodec(TInput), @apply : Proc(Garnet::World, PeerId, TInput, Nil), *,
                   @avatar : Proc(Garnet::World, PeerId, Garnet::Entity?)? = nil,
                   @max_buffered : Int32 = 256, @order : Int32 = 0)
    end

    def build(world : Garnet::World) : Nil
      endpoint = world.plugin(EndpointPlugin).endpoint
      world.add_resource(@stats)
      world.schedule.add(:fixed_update, order: @order, name: "net.server_inputs") do |current, _|
        update(current, endpoint)
      end
    end

    # The newest input tick applied for *client* (0 before any).
    def last(client : PeerId) : UInt32
      @stats.last[client]? || 0_u32
    end

    private def update(world : Garnet::World, endpoint : Endpoint) : Nil
      endpoint.drain(CHANNEL_INPUT) do |packet|
        last = last(packet.peer)
        pending = (@pending[packet.peer] ||= {} of UInt32 => TInput)
        begin
          @codec.decode_batch(packet.payload) do |tick, input|
            pending[tick] = input if tick > last && (pending.size < @max_buffered || pending.has_key?(tick))
          end
        rescue IO::Error
          next
        end
      end
      @pending.keys.sort!.each do |client|
        pending = @pending[client]
        next if pending.empty?
        last = last(client)
        pending.keys.sort!.each do |tick|
          @stats.skipped[client] += (tick - last - 1).to_i64
          @apply.call(world, client, pending[tick])
          @stats.applied[client] += 1
          last = tick
        end
        pending.clear
        @stats.last[client] = last
        if entity = find_avatar(world, client)
          world.set(entity, InputAck.new(last))
        end
      end
    end

    private def find_avatar(world : Garnet::World, client : PeerId) : Garnet::Entity?
      if finder = @avatar
        return finder.call(world, client)
      end
      found = nil.as(Garnet::Entity?)
      world.query(NetId) do |entity, net_id|
        found ||= entity if net_id.owner == client && !entity.dead?
      end
      found
    end
  end
end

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

    def publish(diagnostics : Garnet::Diagnostics) : Nil
      diagnostics.count(:net_reconciliations, @reconciliations)
      diagnostics.count(:net_rollbacks, @rollbacks)
      diagnostics.count(:net_replayed_ticks, @replayed_ticks)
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
        @state = authoritative
        @current_tick = server_tick if server_tick > @current_tick
        @metrics = @metrics.record(0.0, false, 0)
        return false
      end

      err = @error_fn.call(recorded.state, authoritative)
      if err <= @tolerance
        @metrics = @metrics.record(err, false, 0)
        return false
      end

      # Rollback & replay all inputs after server_tick
      replayed_state = authoritative
      rebuilt = Deque(PredictedFrame(TInput, TState)).new(@history.size)
      @history.each do |frame|
        replayed_state = @step.call(replayed_state, frame.input)
        rebuilt << PredictedFrame(TInput, TState).new(frame.tick, frame.input, replayed_state)
      end
      @history = rebuilt
      @state = replayed_state
      @metrics = @metrics.record(err, true, rebuilt.size)
      true
    end

    def pending_inputs : Int32
      @history.size
    end
  end
end

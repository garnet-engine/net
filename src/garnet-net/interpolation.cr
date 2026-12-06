module Garnet::Net
  # Time-buffered snapshot interpolator for smoothly rendering remote entities
  # between authoritative server snapshots.
  #
  # Stores a ring of timestamped samples `(tick, time, value)` and evaluates at
  # `render_time = now - delay`, linearly interpolating between bracketing
  # snapshots and optionally extrapolating up to `max_extrapolation` seconds
  # when packets arrive late.
  class InterpolationBuffer(T)
    record Sample(U), tick : UInt32, time : Float64, value : U

    property delay : Float64
    property max_extrapolation : Float64
    getter capacity : Int32
    getter jitter_estimate : Float64 = 0.0
    @samples : Deque(Sample(T))
    @last_interval : Float64? = nil

    def initialize(
      *,
      @delay : Float64 = 0.1,
      @max_extrapolation : Float64 = 0.05,
      @capacity : Int32 = 32,
    )
      raise ArgumentError.new("delay must be nonnegative") if @delay < 0.0
      raise ArgumentError.new("max_extrapolation must be nonnegative") if @max_extrapolation < 0.0
      raise ArgumentError.new("capacity must be >= 2") if @capacity < 2
      @samples = Deque(Sample(T)).new(@capacity)
    end

    def size : Int32
      @samples.size
    end

    def empty? : Bool
      @samples.empty?
    end

    def clear : Nil
      @samples.clear
      @last_interval = nil
      @jitter_estimate = 0.0
    end

    # Pushes a newly received authoritative sample. Stale/duplicate ticks
    # older than or equal to the latest buffered tick are ignored.
    def push(tick : UInt32, time : Float64, value : T) : Bool
      if last = @samples.last?
        return false unless ReliableTransport.seq_gt?(tick, last.tick)
        interval = time - last.time
        if prev_interval = @last_interval
          diff = (interval - prev_interval).abs
          @jitter_estimate = @jitter_estimate * 0.875 + diff * 0.125
        end
        @last_interval = interval
      end
      @samples.shift if @samples.size >= @capacity
      @samples << Sample(T).new(tick, time, value)
      true
    end

    # Evaluates the interpolated (or capped-extrapolated) state at `now - delay`
    # using caller-supplied *lerp(a, b, alpha)*. Returns `nil` when empty.
    def sample(now : Float64, &lerp : T, T, Float64 -> T) : T?
      return if @samples.empty?
      return @samples.first.value if @samples.size == 1

      render_time = now - @delay
      if render_time <= @samples.first.time
        return @samples.first.value
      end

      last_idx = @samples.size - 1
      if render_time >= @samples[last_idx].time
        return extrapolate(render_time, @samples[last_idx - 1], @samples[last_idx], lerp)
      end

      i = 0
      while i < last_idx
        first = @samples[i]
        second = @samples[i + 1]
        if render_time >= first.time && render_time <= second.time
          span = second.time - first.time
          return second.value if span <= 0.0
          alpha = (render_time - first.time) / span
          return lerp.call(first.value, second.value, alpha)
        end
        i += 1
      end
      @samples.last.value
    end

    private def extrapolate(render_time : Float64, prev : Sample(T), latest : Sample(T), lerp : Proc(T, T, Float64, T)) : T
      return latest.value if @max_extrapolation <= 0.0
      span = latest.time - prev.time
      return latest.value if span <= 0.0
      over = {render_time - latest.time, @max_extrapolation}.min
      alpha = 1.0 + (over / span)
      lerp.call(prev.value, latest.value, alpha)
    end
  end

  # Manages per-entity `InterpolationBuffer(T)` instances keyed by `NetId#id`
  # for smooth remote entity rendering across server snapshots.
  class RemoteInterpolator(T)
    property delay : Float64
    property max_extrapolation : Float64
    getter capacity : Int32
    @buffers = {} of UInt32 => InterpolationBuffer(T)

    def initialize(
      *,
      @delay : Float64 = 0.1,
      @max_extrapolation : Float64 = 0.05,
      @capacity : Int32 = 32,
    )
    end

    def push(net_id : UInt32, tick : UInt32, time : Float64, value : T) : Bool
      buf = (@buffers[net_id] ||= InterpolationBuffer(T).new(
        delay: @delay,
        max_extrapolation: @max_extrapolation,
        capacity: @capacity
      ))
      buf.push(tick, time, value)
    end

    def sample(net_id : UInt32, now : Float64, &lerp : T, T, Float64 -> T) : T?
      buf = @buffers[net_id]? || return
      buf.sample(now, &lerp)
    end

    def forget(net_id : UInt32) : Nil
      @buffers.delete(net_id)
    end

    def clear : Nil
      @buffers.clear
    end

    def tracked_count : Int32
      @buffers.size
    end
  end
end

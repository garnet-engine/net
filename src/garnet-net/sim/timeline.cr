module Garnet::Net
  # A ring buffer of every peer's `PeerStats`, sampled at a fixed rate, for
  # scrubbing a network timeline (the last 30 s by default).
  #
  # `PeerSession#record_stats` creates one and samples it after the first
  # step and then after each step that reaches the next multiple of
  # `#interval`. When full, the oldest frame is dropped.
  class StatsTimeline
    # Every peer's stats at one session time.
    record Frame, time : Float64, step : Int64, peers : Array(PeerStats) do
      def peer?(id : PeerId) : PeerStats?
        peers.find(&.peer.==(id))
      end

      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "time", time
          json.field "step", step
          json.field "peers", peers
        end
      end
    end

    # Samples per second.
    getter rate : Float64
    # Seconds of history kept.
    getter seconds : Float64
    getter capacity : Int32
    @frames : Array(Frame?)
    @head = 0
    @size = 0
    @next_at : Float64 = -Float64::INFINITY

    def initialize(*, @rate : Float64 = 10.0, @seconds : Float64 = 30.0)
      raise ArgumentError.new("rate must be positive") unless @rate > 0.0 && @rate.finite?
      raise ArgumentError.new("seconds must be positive") unless @seconds > 0.0 && @seconds.finite?
      @capacity = {(@rate * @seconds).ceil.to_i, 1}.max
      @frames = Array(Frame?).new(@capacity, nil)
    end

    def interval : Float64
      1.0 / @rate
    end

    def size : Int32
      @size
    end

    def empty? : Bool
      @size == 0
    end

    # Whether a sample is due at session time *time*.
    def due?(time : Float64) : Bool
      time >= @next_at - 1e-9
    end

    # Adds a frame (dropping the oldest when full).
    def record(time : Float64, step : Int64, peers : Array(PeerStats)) : Frame
      frame = Frame.new(time, step, peers)
      @frames[(@head + @size) % @capacity] = frame
      if @size < @capacity
        @size += 1
      else
        @head = (@head + 1) % @capacity
      end
      # The next sample is due on the next multiple of the interval, so
      # frames stay on a grid whatever the tick rate.
      @next_at = ((time + 1e-9) / interval).floor * interval + interval
      frame
    end

    # The *index*th frame, oldest first.
    def [](index : Int32) : Frame
      raise IndexError.new unless 0 <= index < @size
      @frames[(@head + index) % @capacity] || raise IndexError.new
    end

    def first? : Frame?
      empty? ? nil : self[0]
    end

    def last? : Frame?
      empty? ? nil : self[@size - 1]
    end

    # Frames, oldest first.
    def frames : Array(Frame)
      Array(Frame).new(@size) { |index| self[index] }
    end

    # The newest frame at or before *time*, for scrubbing; `nil` when every
    # frame is later.
    def at(time : Float64) : Frame?
      low = 0
      high = @size - 1
      found = nil.as(Frame?)
      while low <= high
        mid = (low + high) // 2
        frame = self[mid]
        if frame.time <= time + 1e-9
          found = frame
          low = mid + 1
        else
          high = mid - 1
        end
      end
      found
    end

    # Frames with a time in *from*..*to*.
    def between(from : Float64, to : Float64) : Array(Frame)
      frames.select { |frame| from <= frame.time <= to }
    end

    # One value per frame for *peer*, as (time, value) pairs, for plotting.
    # Frames without the peer are skipped.
    def series(peer : PeerId, & : PeerStats -> T) : Array(Tuple(Float64, T)) forall T
      out = [] of Tuple(Float64, T)
      frames.each do |frame|
        stats = frame.peer?(peer) || next
        out << {frame.time, yield stats}
      end
      out
    end

    def clear : Nil
      @frames.fill(nil)
      @head = 0
      @size = 0
      @next_at = -Float64::INFINITY
    end

    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "rate", @rate
        json.field "seconds", @seconds
        json.field "frames", frames
      end
    end
  end
end

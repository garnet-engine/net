module Garnet::Net
  # Typed reliable Remote Procedure Call (RPC) registry and wire encoder.
  #
  # Supports both zero-JSON binary RPCs backed by `Garnet::Reflect::Object`
  # (`#register_binary` / `#call_binary`, compact numeric IDs, optional entity
  # targeting, payload size caps, and per-peer rate limiting) and legacy JSON
  # RPCs (`#register` / `#call`).
  class RpcRegistry
    BINARY_MAGIC     = 0xB1_u8
    FLAG_HAS_ENTITY  = 0x01_u8
    FLAG_HAS_REQUEST = 0x02_u8

    private record JsonEntry, name : String, server_only : Bool,
      handler : Proc(PeerId, JSON::Any, Nil)

    private record BinaryEntry,
      id : UInt32,
      name : String,
      server_only : Bool,
      max_payload_bytes : Int32,
      rate_limit_per_sec : Int32,
      handler : Proc(PeerId, Garnet::Reflect::BinaryReader, UInt32?, Nil)

    @handlers = {} of String => JsonEntry
    @binary_by_id = {} of UInt32 => BinaryEntry
    @binary_ids = {} of String => UInt32
    @next_binary_id : UInt32 = 1_u32
    @rate_windows = {} of Tuple(PeerId, UInt32) => Deque(Float64)

    getter calls_dispatched : Int64 = 0_i64
    getter calls_rejected : Int64 = 0_i64
    getter binary_calls_dispatched : Int64 = 0_i64

    # Registers a legacy JSON RPC handler.
    def register(name : String, *, server_only : Bool = false, &handler : PeerId, JSON::Any -> Nil) : Nil
      @handlers[name] = JsonEntry.new(name, server_only, handler)
    end

    # Registers a typed, zero-JSON binary RPC whose payload is decoded directly
    # via `T.reflect_read_binary` (`T` must include `Garnet::Reflect::Object`).
    #
    # Returns the compact numeric `rpc_id` assigned to *name*.
    # *max_payload_bytes* caps wire frame size (default 64 KiB) and
    # *rate_limit_per_sec* (> 0) enforces a sliding 1-second call cap per peer.
    def register_binary(
      name : String,
      arg_type : T.class,
      *,
      server_only : Bool = false,
      max_payload_bytes : Int32 = 65_536,
      rate_limit_per_sec : Int32 = 0,
      &handler : PeerId, T, UInt32? -> Nil
    ) : UInt32 forall T
      id = @binary_ids[name]? || begin
        assigned = @next_binary_id
        @next_binary_id &+= 1_u32
        @binary_ids[name] = assigned
        assigned
      end
      decoder = ->(sender : PeerId, reader : Garnet::Reflect::BinaryReader, entity_net_id : UInt32?) do
        arg = T.reflect_read_binary(reader)
        handler.call(sender, arg, entity_net_id)
        nil
      end
      @binary_by_id[id] = BinaryEntry.new(id, name, server_only, max_payload_bytes, rate_limit_per_sec, decoder)
      id
    end

    # Returns the numeric binary RPC ID registered for *name*, or `nil`.
    def binary_id?(name : String) : UInt32?
      @binary_ids[name]?
    end

    # Encodes a legacy JSON RPC frame.
    def encode(name : String, args : JSON::Any) : Bytes
      JSON.build do |json|
        json.object do
          json.field "rpc", name
          json.field "args", args
        end
      end.to_slice
    end

    # Encodes a zero-JSON typed binary RPC frame for *name* with reflected *arg*.
    def encode_binary(
      name : String,
      arg : T,
      *,
      entity_net_id : UInt32? = nil,
      request_id : UInt32 = 0_u32,
    ) : Bytes forall T
      id = @binary_ids[name]? || raise KeyError.new("Unknown binary RPC #{name.inspect}")
      writer = Garnet::Reflect::BinaryWriter.new
      writer.write_u8(BINARY_MAGIC)
      writer.write_varuint(id.to_u64)
      flags = 0_u8
      flags |= FLAG_HAS_ENTITY if entity_net_id
      flags |= FLAG_HAS_REQUEST if request_id != 0_u32
      writer.write_u8(flags)
      writer.write_u32(entity_net_id) if entity_net_id
      writer.write_u32(request_id) if request_id != 0_u32
      arg.reflect_write_binary(writer)
      writer.to_slice.dup
    end

    # Sends a legacy JSON RPC over `CHANNEL_RPC`.
    def call(transport : Transport, to : PeerId, name : String,
             args : JSON::Any = JSON::Any.new({} of String => JSON::Any)) : Nil
      transport.send(to, encode(name, args), channel: CHANNEL_RPC, reliable: true)
    end

    # Sends a typed zero-JSON binary RPC over `CHANNEL_RPC`.
    def call_binary(
      transport : Transport,
      to : PeerId,
      name : String,
      arg : T,
      *,
      entity_net_id : UInt32? = nil,
      request_id : UInt32 = 0_u32,
      reliable : Bool = true,
    ) : Nil forall T
      payload = encode_binary(name, arg, entity_net_id: entity_net_id, request_id: request_id)
      transport.send(to, payload, channel: CHANNEL_RPC, reliable: reliable)
    end

    # Dispatches an incoming RPC frame (auto-detecting binary vs JSON).
    # Returns `true` if handled, `false` if malformed, unknown, unauthorized,
    # oversized, or rate-limited.
    def dispatch(sender : PeerId, payload : Bytes, now : Float64 = 0.0) : Bool
      return false if payload.empty?
      if payload[0] == BINARY_MAGIC
        dispatch_binary(sender, payload, now)
      else
        dispatch_json(sender, payload)
      end
    end

    private def dispatch_binary(sender : PeerId, payload : Bytes, now : Float64) : Bool
      reader = Garnet::Reflect::BinaryReader.new(payload[1..])
      id = reader.read_varuint.to_u32
      entry = @binary_by_id[id]? || return reject
      return reject if payload.size > entry.max_payload_bytes
      return reject if entry.server_only && sender != SERVER_PEER
      return reject unless allow_rate?(sender, id, entry.rate_limit_per_sec, now)

      flags = reader.read_u8
      entity_net_id = (flags & FLAG_HAS_ENTITY) != 0_u8 ? reader.read_u32 : nil
      _request_id = (flags & FLAG_HAS_REQUEST) != 0_u8 ? reader.read_u32 : 0_u32

      entry.handler.call(sender, reader, entity_net_id)
      @calls_dispatched += 1
      @binary_calls_dispatched += 1
      true
    rescue IO::Error | Garnet::Reflect::Error | ArgumentError | IndexError
      reject
    end

    private def dispatch_json(sender : PeerId, payload : Bytes) : Bool
      parsed = begin
        JSON.parse(String.new(payload)).as_h?
      rescue JSON::ParseException
        nil
      end
      return false unless parsed
      name = parsed["rpc"]?.try(&.as_s?) || return false
      entry = @handlers[name]? || return false
      if entry.server_only && sender != SERVER_PEER
        @calls_rejected += 1
        return false
      end
      args = parsed["args"]? || JSON::Any.new(nil)
      entry.handler.call(sender, args)
      @calls_dispatched += 1
      true
    end

    private def allow_rate?(sender : PeerId, rpc_id : UInt32, limit : Int32, now : Float64) : Bool
      return true if limit <= 0
      window = (@rate_windows[{sender, rpc_id}] ||= Deque(Float64).new)
      cutoff = now - 1.0
      while (oldest = window.first?) && oldest <= cutoff
        window.shift
      end
      return false if window.size >= limit
      window << now
      true
    end

    private def reject : Bool
      @calls_rejected += 1
      false
    end
  end

  # ECS plugin that installs an `RpcRegistry` resource and drains `CHANNEL_RPC`
  # packets from `Endpoint` each fixed tick.
  class RpcPlugin
    include Garnet::Plugin

    getter registry : RpcRegistry
    getter order : Int32

    def initialize(@registry : RpcRegistry = RpcRegistry.new, *, @order : Int32 = Int32::MIN + 2000)
    end

    def build(world : Garnet::World) : Nil
      endpoint = world.plugin(EndpointPlugin).endpoint
      world.add_resource(@registry)
      registry = @registry
      world.schedule.add(:fixed_update, order: @order, name: "net.rpc_dispatch") do |_, _|
        endpoint.drain(CHANNEL_RPC) do |packet|
          registry.dispatch(packet.peer, packet.payload, endpoint.clock)
        end
      end
    end
  end
end

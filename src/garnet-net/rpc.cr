module Garnet::Net
  # Typed reliable Remote Procedure Call (RPC) registry and wire encoder.
  class RpcRegistry
    private record Entry, name : String, server_only : Bool,
      handler : Proc(PeerId, JSON::Any, Nil)

    @handlers = {} of String => Entry
    getter calls_dispatched : Int64 = 0_i64
    getter calls_rejected : Int64 = 0_i64

    def register(name : String, *, server_only : Bool = false, &handler : PeerId, JSON::Any -> Nil) : Nil
      @handlers[name] = Entry.new(name, server_only, handler)
    end

    def encode(name : String, args : JSON::Any) : Bytes
      JSON.build do |json|
        json.object do
          json.field "rpc", name
          json.field "args", args
        end
      end.to_slice
    end

    def call(transport : Transport, to : PeerId, name : String,
             args : JSON::Any = JSON::Any.new({} of String => JSON::Any)) : Nil
      transport.send(to, encode(name, args), channel: CHANNEL_RPC, reliable: true)
    end

    def dispatch(sender : PeerId, payload : Bytes) : Bool
      parsed = JSON.parse(String.new(payload)).as_h? || return false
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
  end
end

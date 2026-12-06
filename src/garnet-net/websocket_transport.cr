require "http/server"
require "http/web_socket"

module Garnet::Net
  # Real client WebSocket transport backed by Crystal's `HTTP::WebSocket`.
  #
  # Runs its socket receive loop on a lightweight fiber pushing binary frames
  # `[channel:u8, payload...]` into a lock-free `Garnet::MpscQueue(Packet)` so
  # `#receive` never blocks the game simulation loop.
  class WebSocketClientTransport < Transport
    getter local_peer : PeerId
    getter remote_peer : PeerId
    @socket : HTTP::WebSocket
    @incoming = Garnet::MpscQueue(Packet).new
    @closed = Atomic(Bool).new(false)
    @send_lock = Garnet::FiberRWLock.new

    def initialize(
      @local_peer : PeerId,
      url : String,
      *,
      @remote_peer : PeerId = SERVER_PEER,
      headers : HTTP::Headers = HTTP::Headers.new,
    )
      @socket = HTTP::WebSocket.new(URI.parse(url), headers: headers)
      @socket.on_binary do |bytes|
        next if bytes.size < 1
        channel = bytes[0]
        body = bytes[1..].dup
        @incoming.push(Packet.new(@remote_peer, channel, body, true))
      end
      @socket.on_close do |_, _|
        @closed.set(true, :release)
      end
      spawn(name: "garnet.ws.client") do
        begin
          @socket.run
        rescue IO::Error | Socket::Error
          @closed.set(true, :release)
        end
      end
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed.get(:acquire)
      frame = Bytes.new(payload.size + 1)
      frame[0] = channel
      payload.copy_to(frame[1, payload.size]) unless payload.empty?
      @send_lock.write { @socket.send(frame) }
    rescue IO::Error | Socket::Error
      @closed.set(true, :release)
    end

    def receive(now : Float64) : Array(Packet)
      Fiber.yield
      @incoming.drain_all
    end

    def connected_peers : Array(PeerId)
      @closed.get(:acquire) ? [] of PeerId : [@remote_peer]
    end

    def close : Nil
      _, swapped = @closed.compare_and_set(false, true, :acquire_release, :acquire)
      return unless swapped
      @socket.close
    rescue IO::Error | Socket::Error
      # Already closed
    end
  end

  # Real server WebSocket transport backed by Crystal's `HTTP::Server` and
  # `HTTP::WebSocketHandler`.
  #
  # Assigns monotonic `PeerId`s starting at `1_u32` as clients connect, fires
  # `on_connect`/`on_disconnect`, and feeds incoming binary frames into a
  # lock-free `Garnet::MpscQueue(Packet)` for zero-blocking simulation reads.
  class WebSocketServerTransport < Transport
    getter local_peer : PeerId
    getter port : Int32
    property on_connect : Proc(PeerId, Nil)?
    property on_disconnect : Proc(PeerId, Nil)?

    @server : HTTP::Server
    @sockets = {} of PeerId => HTTP::WebSocket
    @lock = Garnet::FiberRWLock.new
    @incoming = Garnet::MpscQueue(Packet).new
    @next_peer = Atomic(UInt32).new(1_u32)
    @closed = Atomic(Bool).new(false)

    def initialize(
      @local_peer : PeerId = SERVER_PEER,
      host : String = "127.0.0.1",
      port : Int32 = 0,
      *,
      @on_connect : Proc(PeerId, Nil)? = nil,
      @on_disconnect : Proc(PeerId, Nil)? = nil,
    )
      ws_handler = HTTP::WebSocketHandler.new do |ws, _ctx|
        handle_client(ws)
      end
      @server = HTTP::Server.new([ws_handler])
      address = @server.bind_tcp(host, port)
      @port = address.port
      spawn(name: "garnet.ws.server.#{@port}") do
        begin
          @server.listen
        rescue IO::Error | Socket::Error
          @closed.set(true, :release)
        end
      end
    end

    def send(to : PeerId, payload : Bytes, *, channel : Channel = CHANNEL_UNREL, reliable : Bool = false) : Nil
      return if @closed.get(:acquire)
      ws = @lock.read { @sockets[to]? } || return
      frame = Bytes.new(payload.size + 1)
      frame[0] = channel
      payload.copy_to(frame[1, payload.size]) unless payload.empty?
      ws.send(frame)
    rescue IO::Error | Socket::Error
      remove_client(to)
    end

    def receive(now : Float64) : Array(Packet)
      Fiber.yield
      @incoming.drain_all
    end

    def connected_peers : Array(PeerId)
      @lock.read { @sockets.keys.sort! }
    end

    def close : Nil
      _, swapped = @closed.compare_and_set(false, true, :acquire_release, :acquire)
      return unless swapped
      sockets = @lock.write do
        list = @sockets.values
        @sockets.clear
        list
      end
      sockets.each do |ws|
        begin
          ws.close
        rescue IO::Error | Socket::Error
          # Ignore close errors
        end
      end
      @server.close
    end

    private def handle_client(ws : HTTP::WebSocket) : Nil
      peer = @next_peer.add(1_u32, :acquire_release)
      @lock.write { @sockets[peer] = ws }
      @on_connect.try(&.call(peer))

      ws.on_binary do |bytes|
        next if bytes.size < 1
        channel = bytes[0]
        body = bytes[1..].dup
        @incoming.push(Packet.new(peer, channel, body, true))
      end
      ws.on_close do |_, _|
        remove_client(peer)
      end
    end

    private def remove_client(peer : PeerId) : Nil
      removed = @lock.write { !@sockets.delete(peer).nil? }
      @on_disconnect.try(&.call(peer)) if removed
    end
  end
end

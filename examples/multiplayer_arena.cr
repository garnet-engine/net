require "../src/garnet-net"

# Headless two-client + server arena demo over simulated-loss loopback transport.
struct PlayerPos < Garnet::Component
  getter x : Float64
  getter y : Float64

  def initialize(@x : Float64 = 0.0, @y : Float64 = 0.0)
  end
end

registry = Garnet::Net::ReplicationRegistry.new
registry.register(
  "pos",
  PlayerPos,
  encode: ->(pos : PlayerPos) { {"x" => JSON::Any.new(pos.x), "y" => JSON::Any.new(pos.y)} },
  decode: ->(prev : PlayerPos?, patch : Hash(String, JSON::Any)) do
    x = patch["x"]?.try(&.as_f?) || prev.try(&.x) || 0.0
    y = patch["y"]?.try(&.as_f?) || prev.try(&.y) || 0.0
    PlayerPos.new(x, y)
  end
)

bus = Garnet::Net::LoopbackBus.new(Garnet::Net::NetworkConditions.new(
  latency_ms: 25.0, jitter_ms: 8.0, loss_rate: 0.1, reorder_rate: 0.05, seed: 42_u64
))
server_net = Garnet::Net::ReliableTransport.new(bus.attach(Garnet::Net::SERVER_PEER), rto: 0.06)
client1_net = Garnet::Net::ReliableTransport.new(bus.attach(1_u32), rto: 0.06)
client2_net = Garnet::Net::ReliableTransport.new(bus.attach(2_u32), rto: 0.06)

server_world = Garnet::World.new
p1 = server_world.spawn(Garnet::Net::NetId.new(100_u32, 1_u32), PlayerPos.new(0.0, 0.0))
p2 = server_world.spawn(Garnet::Net::NetId.new(200_u32, 2_u32), PlayerPos.new(10.0, 0.0))
client_worlds = {1_u32 => Garnet::World.new, 2_u32 => Garnet::World.new}
baselines = {} of UInt32 => Garnet::Net::WorldSnapshot

60.times do |step|
  now = step * 0.05
  server_world.set(p1, PlayerPos.new(step * 0.5, 0.0))
  server_world.set(p2, PlayerPos.new(10.0 - step * 0.25, step * 0.1))

  snap = registry.capture(server_world, step.to_u32)
  [1_u32, 2_u32].each do |peer|
    delta = snap.diff(baselines[peer]?)
    server_net.send(peer, delta.to_bytes, channel: Garnet::Net::CHANNEL_REL, reliable: true)
    baselines[peer] = snap
  end

  server_net.poll(now) { |_| }
  [{1_u32, client1_net}, {2_u32, client2_net}].each do |(peer, transport)|
    transport.poll(now) do |pkt|
      delta = Garnet::Net::SnapshotDelta.from_bytes(pkt.payload)
      registry.apply_delta(client_worlds[peer], delta)
    end
  end
end

# Drain in-flight reliable packets
20.times do |extra|
  now = (60 + extra) * 0.05
  server_net.poll(now) { |_| }
  [{1_u32, client1_net}, {2_u32, client2_net}].each do |(peer, transport)|
    transport.poll(now) do |pkt|
      delta = Garnet::Net::SnapshotDelta.from_bytes(pkt.payload)
      registry.apply_delta(client_worlds[peer], delta)
    end
  end
end

puts "Arena demo converged: sent=#{bus.sent_packets} dropped=#{bus.dropped_packets} server_retransmits=#{server_net.retransmissions}"

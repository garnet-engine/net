require "./spec_helper"

@[Garnet::Net::Replicated]
@[Garnet::Reflect::Type(id: "spec.net_unit", role: :component)]
struct SpecNetUnit < Garnet::Component
  include Garnet::Reflect::Object

  @[Garnet::Reflect::Field(replicate: true, quantize: {-1000, 1000, 16})]
  getter x : Float32 = 0_f32

  @[Garnet::Reflect::Field(replicate: true, quantize: {-1000, 1000, 16})]
  getter y : Float32 = 0_f32

  @[Garnet::Reflect::Field(replicate: true)]
  getter hp : Int32 = 100

  @[Garnet::Reflect::Field]
  getter local_debug_note : String = "server-only"

  def initialize(
    @x : Float32 = 0_f32,
    @y : Float32 = 0_f32,
    @hp : Int32 = 100,
    @local_debug_note : String = "server-only",
  )
  end
end

describe "Garnet::Net::Reflect binary replication" do
  it "auto-registers @[Net::Replicated] components and replicates compact bitmask binary deltas" do
    server = Garnet::World.new
    client = Garnet::World.new

    server_reg = Garnet::Net::ReplicationRegistry.new.register_all_replicated
    client_reg = Garnet::Net::ReplicationRegistry.new.register_all_replicated

    server_reg.codec?("spec.net_unit").should_not be_nil
    server_reg.binary_codecs.map(&.name).should contain("spec.net_unit")

    unit = server.spawn(
      Garnet::Net::NetId.new(7_u32, owner: 2_u32, authority: Garnet::Net::Authority::Server),
      SpecNetUnit.new(x: 12.5_f32, y: -4.25_f32, hp: 90, local_debug_note: "secret")
    )

    server_rep = Garnet::Net::BinaryReplicator.new(server_reg)
    client_rep = Garnet::Net::BinaryReplicator.new(client_reg)

    # Initial full snapshot spawns the unit on the client.
    packet1 = server_rep.capture_delta(server, 1_u32)
    tick1, applied1 = client_rep.apply_delta(client, packet1)
    tick1.should eq(1_u32)
    applied1.should eq(1)

    client_unit = Garnet::Net::ReplicationRegistry.find(client, 7_u32) || raise "missing client unit"
    client_unit[SpecNetUnit].x.should be_close(12.5_f32, 0.05_f32)
    client_unit[SpecNetUnit].y.should be_close(-4.25_f32, 0.05_f32)
    client_unit[SpecNetUnit].hp.should eq(90)
    # Non-replicated field stays at default, not leaked from server!
    client_unit[SpecNetUnit].local_debug_note.should eq("server-only")

    # Mutate only hp -> delta packet sends ONLY the changed field (tiny payload!).
    server.set(unit, SpecNetUnit.new(x: 12.5_f32, y: -4.25_f32, hp: 65, local_debug_note: "changed-secret"))
    packet2 = server_rep.capture_delta(server, 2_u32)
    packet2.size.should be < packet1.size

    tick2, applied2 = client_rep.apply_delta(client, packet2)
    tick2.should eq(2_u32)
    applied2.should eq(1)
    client_unit[SpecNetUnit].hp.should eq(65)
    client_unit[SpecNetUnit].x.should be_close(12.5_f32, 0.05_f32)

    # Authority check: unauthorized client peer cannot overwrite server-owned entity.
    server.set(unit, SpecNetUnit.new(x: 99_f32, y: 99_f32, hp: 1))
    spoofed = server_rep.capture_delta(server, 3_u32)
    _, rejected = client_rep.apply_delta(client, spoofed, sender: 2_u32)
    rejected.should eq(0)
    client_unit[SpecNetUnit].hp.should eq(65)

    # Despawn removes entity on client.
    unit.kill!
    packet4 = server_rep.capture_delta(server, 4_u32)
    client_rep.apply_delta(client, packet4)
    Garnet::Net::ReplicationRegistry.find(client, 7_u32).should be_nil
  end
end

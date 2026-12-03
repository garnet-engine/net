module Garnet::Net
  # Marks a `Garnet::Component` for schema-driven network snapshot replication.
  annotation Replicated
  end

  enum Authority
    Server
    Client
    Shared
  end

  # Network identity, ownership, and authority on a replicated entity.
  struct NetId < Garnet::Component
    getter id : UInt32
    getter owner : PeerId
    getter authority : Authority

    def initialize(@id : UInt32, @owner : PeerId = SERVER_PEER, @authority : Authority = Authority::Server)
    end

    def can_mutate?(peer : PeerId) : Bool
      case @authority
      when .server? then peer == SERVER_PEER
      when .client? then peer == @owner || peer == SERVER_PEER
      when .shared? then true
      else               false
      end
    end
  end

  # World position + visibility radius for spatial interest management.
  struct SpatialInterest < Garnet::Component
    getter x : Float32
    getter y : Float32
    getter z : Float32
    getter radius : Float32

    def initialize(@x : Float32 = 0_f32, @y : Float32 = 0_f32, @z : Float32 = 0_f32, @radius : Float32 = 100_f32)
    end

    def within?(ox : Float32, oy : Float32, oz : Float32, observer_radius : Float32) : Bool
      dx = @x - ox
      dy = @y - oy
      dz = @z - oz
      limit = @radius + observer_radius
      dx * dx + dy * dy + dz * dz <= limit * limit
    end
  end

  # Spatial interest observer attached to a connected peer.
  record InterestObserver,
    peer : PeerId,
    x : Float32,
    y : Float32,
    z : Float32 = 0_f32,
    radius : Float32 = 100_f32

  # Full snapshot of one replicated entity at a simulation tick.
  record EntitySnapshot,
    net_id : UInt32,
    owner : PeerId,
    authority : Authority,
    components : Hash(String, Hash(String, JSON::Any))

  # Full snapshot of all visible replicated entities at *tick*.
  class WorldSnapshot
    getter tick : UInt32
    getter entities : Hash(UInt32, EntitySnapshot)

    def initialize(@tick : UInt32, @entities : Hash(UInt32, EntitySnapshot) = {} of UInt32 => EntitySnapshot)
    end

    # Computes a delta from *baseline* (or `nil` for a full initial snapshot) to `self`.
    def diff(baseline : WorldSnapshot?) : SnapshotDelta
      spawned = [] of EntitySnapshot
      despawned = [] of UInt32
      changed = {} of UInt32 => Hash(String, Hash(String, JSON::Any))
      base_map = baseline.try(&.entities) || {} of UInt32 => EntitySnapshot

      @entities.each do |id, current|
        prev = base_map[id]?
        if prev.nil?
          spawned << current
        else
          comp_delta = diff_components(prev.components, current.components)
          changed[id] = comp_delta unless comp_delta.empty?
        end
      end

      base_map.each_key do |id|
        despawned << id unless @entities.has_key?(id)
      end

      SnapshotDelta.new(baseline.try(&.tick) || 0_u32, @tick, spawned, despawned, changed)
    end

    private def diff_components(prev : Hash(String, Hash(String, JSON::Any)),
                                curr : Hash(String, Hash(String, JSON::Any))) : Hash(String, Hash(String, JSON::Any))
      out = {} of String => Hash(String, JSON::Any)
      curr.each do |comp_name, fields|
        old_fields = prev[comp_name]?
        if old_fields.nil?
          out[comp_name] = fields.dup
        else
          diff_fields = {} of String => JSON::Any
          fields.each do |k, v|
            diff_fields[k] = v if old_fields[k]? != v
          end
          out[comp_name] = diff_fields unless diff_fields.empty?
        end
      end
      out
    end
  end

  # Delta-compressed snapshot payload transmitted over the network.
  class SnapshotDelta
    getter base_tick : UInt32
    getter tick : UInt32
    getter spawned : Array(EntitySnapshot)
    getter despawned : Array(UInt32)
    getter changed : Hash(UInt32, Hash(String, Hash(String, JSON::Any)))

    def initialize(@base_tick : UInt32, @tick : UInt32,
                   @spawned : Array(EntitySnapshot) = [] of EntitySnapshot,
                   @despawned : Array(UInt32) = [] of UInt32,
                   @changed : Hash(UInt32, Hash(String, Hash(String, JSON::Any))) = {} of UInt32 => Hash(String, Hash(String, JSON::Any)))
    end

    def empty? : Bool
      @spawned.empty? && @despawned.empty? && @changed.empty?
    end

    def to_bytes : Bytes
      JSON.build do |json|
        json.object do
          json.field "base", @base_tick
          json.field "tick", @tick
          json.field "spawned" do
            json.array do
              @spawned.each do |ent|
                json.object do
                  json.field "id", ent.net_id
                  json.field "owner", ent.owner
                  json.field "auth", ent.authority.value
                  json.field "components", ent.components
                end
              end
            end
          end
          json.field "despawned", @despawned
          json.field "changed" do
            json.object do
              @changed.each do |id, comps|
                json.field id.to_s, comps
              end
            end
          end
        end
      end.to_slice
    end

    def self.from_bytes(bytes : Bytes) : self
      obj = JSON.parse(String.new(bytes)).as_h
      base = obj["base"].as_i64.to_u32
      tick = obj["tick"].as_i64.to_u32
      spawned = obj["spawned"].as_a.map do |item|
        h = item.as_h
        comps = parse_comp_map(h["components"].as_h)
        EntitySnapshot.new(
          h["id"].as_i64.to_u32,
          h["owner"].as_i64.to_u32,
          Authority.from_value(h["auth"].as_i),
          comps
        )
      end
      despawned = obj["despawned"].as_a.map(&.as_i64.to_u32)
      changed = {} of UInt32 => Hash(String, Hash(String, JSON::Any))
      obj["changed"].as_h.each do |id_str, comp_any|
        changed[id_str.to_u32] = parse_comp_map(comp_any.as_h)
      end
      new(base, tick, spawned, despawned, changed)
    end

    private def self.parse_comp_map(hash : Hash(String, JSON::Any)) : Hash(String, Hash(String, JSON::Any))
      result = {} of String => Hash(String, JSON::Any)
      hash.each { |comp, fields| result[comp] = fields.as_h }
      result
    end
  end

  # Registry of replicated component codecs supporting snapshot capture,
  # spatial interest filtering, delta compression, and authority-checked apply.
  class ReplicationRegistry
    private record Codec,
      name : String,
      capture : Proc(Garnet::Entity, Hash(String, JSON::Any)?),
      apply : Proc(Garnet::World, Garnet::Entity, Hash(String, JSON::Any), Nil)

    @codecs = {} of String => Codec

    def register(name : String, type : T.class,
                 encode : Proc(T, Hash(String, JSON::Any)),
                 decode : Proc(T?, Hash(String, JSON::Any), T)) : Nil forall T
      capture = ->(entity : Garnet::Entity) { entity[T]?.try { |comp| encode.call(comp) } }
      apply = ->(world : Garnet::World, entity : Garnet::Entity, patch : Hash(String, JSON::Any)) do
        updated = decode.call(entity[T]?, patch)
        world.set(entity, updated)
        nil
      end
      @codecs[name] = Codec.new(name, capture, apply)
    end

    # Captures a `WorldSnapshot` at *tick*, optionally filtered by *observer* spatial interest.
    def capture(world : Garnet::World, tick : UInt32,
                observer : InterestObserver? = nil) : WorldSnapshot
      entities = {} of UInt32 => EntitySnapshot
      world.query(NetId) do |entity, net_id|
        next if entity.dead?
        if obs = observer
          if spatial = entity[SpatialInterest]?
            next unless spatial.within?(obs.x, obs.y, obs.z, obs.radius)
          end
        end
        capture_entity(entity).try { |snapshot| entities[net_id.id] = snapshot }
      end
      WorldSnapshot.new(tick, entities)
    end

    # Captures one entity's replicated components (codec name to fields),
    # or `nil` when it has no `NetId` or is dead.
    def capture_entity(entity : Garnet::Entity) : EntitySnapshot?
      return if entity.dead?
      net_id = entity[NetId]? || return
      comps = {} of String => Hash(String, JSON::Any)
      @codecs.each do |name, codec|
        if fields = codec.capture.call(entity)
          comps[name] = fields
        end
      end
      EntitySnapshot.new(net_id.id, net_id.owner, net_id.authority, comps)
    end

    # Finds the live entity carrying `NetId` *net_id* in *world*.
    def self.find(world : Garnet::World, net_id : UInt32) : Garnet::Entity?
      found = nil.as(Garnet::Entity?)
      world.query(NetId) do |entity, id|
        found = entity if id.id == net_id && !entity.dead?
      end
      found
    end

    # Names of the registered codecs, in registration order.
    def codec_names : Array(String)
      @codecs.keys
    end

    # Applies a `SnapshotDelta` from *sender* onto *world*, honoring authority rules.
    def apply_delta(world : Garnet::World, delta : SnapshotDelta, *,
                    sender : PeerId = SERVER_PEER,
                    on_spawn : Proc(EntitySnapshot, Garnet::Entity)? = nil) : Int32
      index = index_entities(world)
      applied = 0
      applied += apply_despawns(delta.despawned, index, sender)
      applied += apply_spawns(world, delta.spawned, index, sender, on_spawn)
      applied += apply_changes(world, delta.changed, index, sender)
      applied
    end

    private def index_entities(world : Garnet::World) : Hash(UInt32, Garnet::Entity)
      index = {} of UInt32 => Garnet::Entity
      world.query(NetId) do |entity, net_id|
        index[net_id.id] = entity unless entity.dead?
      end
      index
    end

    private def apply_despawns(despawned : Array(UInt32), index : Hash(UInt32, Garnet::Entity),
                               sender : PeerId) : Int32
      count = 0
      despawned.each do |id|
        entity = index[id]? || next
        next unless entity[NetId].can_mutate?(sender)
        entity.kill!
        index.delete(id)
        count += 1
      end
      count
    end

    private def apply_spawns(world : Garnet::World, spawned : Array(EntitySnapshot),
                             index : Hash(UInt32, Garnet::Entity), sender : PeerId,
                             on_spawn : Proc(EntitySnapshot, Garnet::Entity)?) : Int32
      count = 0
      spawned.each do |snap|
        next unless sender == SERVER_PEER || snap.owner == sender
        entity = index[snap.net_id]? || begin
          created = on_spawn ? on_spawn.call(snap) : world.spawn
          world.set(created, NetId.new(snap.net_id, snap.owner, snap.authority)) unless created[NetId]?
          index[snap.net_id] = created
          created
        end
        snap.components.each do |comp_name, fields|
          @codecs[comp_name]?.try(&.apply.call(world, entity, fields))
        end
        count += 1
      end
      count
    end

    private def apply_changes(world : Garnet::World,
                              changed : Hash(UInt32, Hash(String, Hash(String, JSON::Any))),
                              index : Hash(UInt32, Garnet::Entity), sender : PeerId) : Int32
      count = 0
      changed.each do |id, comps|
        entity = index[id]? || next
        next unless entity[NetId].can_mutate?(sender)
        comps.each do |comp_name, fields|
          @codecs[comp_name]?.try(&.apply.call(world, entity, fields))
        end
        count += 1
      end
      count
    end
  end
end

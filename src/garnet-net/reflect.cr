require "garnet-reflect"

module Garnet::Net
  # Binary wire codec for one reflected `Garnet::Component`, backed directly by
  # `Garnet::Reflect::BinaryWriter` / `BinaryReader` and per-field bitmask diffing
  # without intermediate JSON or Hash allocations.
  class ReflectedBinaryCodec
    getter index : Int32
    getter name : String
    getter? replicated_only : Bool

    @write_delta : Proc(Garnet::Entity, Garnet::Reflect::BinaryWriter, Bool, Bool)
    @apply_binary : Proc(Garnet::World, Garnet::Entity, Garnet::Reflect::BinaryReader, Nil)
    @forget_entity : Proc(UInt32, Nil)
    @clear_baselines : Proc(Nil)

    def initialize(
      @index : Int32,
      @name : String,
      @replicated_only : Bool,
      @write_delta : Proc(Garnet::Entity, Garnet::Reflect::BinaryWriter, Bool, Bool),
      @apply_binary : Proc(Garnet::World, Garnet::Entity, Garnet::Reflect::BinaryReader, Nil),
      @forget_entity : Proc(UInt32, Nil),
      @clear_baselines : Proc(Nil),
    )
    end

    def write_delta(entity : Garnet::Entity, writer : Garnet::Reflect::BinaryWriter, full : Bool) : Bool
      @write_delta.call(entity, writer, full)
    end

    def apply_binary(world : Garnet::World, entity : Garnet::Entity, reader : Garnet::Reflect::BinaryReader) : Nil
      @apply_binary.call(world, entity, reader)
    end

    def forget(net_id : UInt32) : Nil
      @forget_entity.call(net_id)
    end

    def clear_baselines : Nil
      @clear_baselines.call
    end
  end

  class ReplicationRegistry
    @binary_codecs = [] of ReflectedBinaryCodec
    @binary_by_name = {} of String => ReflectedBinaryCodec

    # Registers a `Garnet::Reflect::Object` component type for both legacy JSON
    # snapshot replication and direct zero-JSON binary delta replication.
    #
    # If any field carries `replicate: true`, only those fields are replicated;
    # otherwise (e.g. a type marked `@[Net::Replicated]` without per-field flags)
    # every reflected field is replicated.
    def register_reflected(type : T.class, name : String? = nil) : ReflectedBinaryCodec forall T
      info = T.reflect_type_info
      codec_name = name || info.id
      rep_only = info.fields.any?(&.replicate?)

      unless @codecs.has_key?(codec_name)
        encode = ->(comp : T) do
          full_hash = comp.reflect_to_json_hash
          if rep_only
            filtered = {} of String => JSON::Any
            info.fields.each do |field|
              next unless field.replicate?
              if val = full_hash[field.key]?
                filtered[field.key] = val
              end
            end
            filtered
          else
            full_hash
          end
        end
        decode = ->(existing : T?, patch : Hash(String, JSON::Any)) do
          T.reflect_from_json_hash(patch, existing)
        end
        register(codec_name, T, encode, decode)
      end

      if existing = @binary_by_name[codec_name]?
        return existing
      end

      baselines = {} of UInt32 => T
      idx = @binary_codecs.size
      write_delta = ->(entity : Garnet::Entity, writer : Garnet::Reflect::BinaryWriter, full : Bool) do
        comp = entity[T]?
        return false unless comp
        net_id = entity[NetId].id
        prev = full ? nil : baselines[net_id]?
        mask = if base = prev
                 comp.reflect_diff_mask(base, replicated_only: rep_only)
               else
                 UInt64::MAX
               end
        return false if mask == 0_u64
        writer.write_varuint(idx.to_u64)
        comp.reflect_write_binary(writer, mask, replicated_only: rep_only)
        baselines[net_id] = comp
        true
      end
      apply_binary = ->(world : Garnet::World, entity : Garnet::Entity, reader : Garnet::Reflect::BinaryReader) do
        updated = T.reflect_read_binary(reader, entity[T]?)
        world.set(entity, updated)
        nil
      end
      forget = ->(net_id : UInt32) do
        baselines.delete(net_id)
        nil
      end
      clear = -> do
        baselines.clear
        nil
      end

      binary = ReflectedBinaryCodec.new(idx, codec_name, rep_only, write_delta, apply_binary, forget, clear)
      @binary_codecs << binary
      @binary_by_name[codec_name] = binary
      binary
    end

    # Registers every concrete `Garnet::Component` that includes
    # `Garnet::Reflect::Object` and is either annotated with
    # `@[Garnet::Net::Replicated]` or marks at least one field `replicate: true`.
    def register_all_replicated : self
      {% begin %}
        {% for type in Garnet::Reflect::Object.includers %}
          {% if !type.abstract? && type.type_vars.empty? && type < Garnet::Component %}
            {% has_type_ann = type.annotation(Garnet::Net::Replicated) != nil %}
            {% has_field_rep = type.instance_vars.any? { |ivar| (fann = ivar.annotation(Garnet::Reflect::Field)) && fann[:replicate] } %}
            {% if has_type_ann || has_field_rep %}
              register_reflected({{ type }})
            {% end %}
          {% end %}
        {% end %}
      {% end %}
      self
    end

    # Registered zero-JSON binary codecs in wire index order.
    def binary_codecs : Array(ReflectedBinaryCodec)
      @binary_codecs
    end

    # :nodoc:
    def binary_codec_at?(index : Int32) : ReflectedBinaryCodec?
      @binary_codecs[index]?
    end
  end

  # Stateful direct-binary snapshot/delta replicator backed by `garnet-reflect`.
  #
  # Eliminates per-tick JSON/Hash allocations by writing bitmask-filtered,
  # quantized binary component deltas straight from ECS storage and maintaining
  # a live `NetId -> EntityHandle` index across packets.
  class BinaryReplicator
    MAGIC = 0x47524E31_u32 # "GRN1"

    getter registry : ReplicationRegistry
    getter last_tick : UInt32 = 0_u32
    @known_entities = Set(UInt32).new
    @entity_index = {} of UInt32 => Garnet::EntityHandle
    @writer = Garnet::Reflect::BinaryWriter.new
    @comp_scratch = Garnet::Reflect::BinaryWriter.new

    def initialize(@registry : ReplicationRegistry)
    end

    # Resets tracked entity and component baselines so the next capture emits a
    # full snapshot.
    def reset_baselines : Nil
      @last_tick = 0_u32
      @known_entities.clear
      @registry.binary_codecs.each(&.clear_baselines)
    end

    # Captures a compact binary delta packet at *tick* directly from *world*.
    def capture_delta(
      world : Garnet::World,
      tick : UInt32,
      *,
      observer : InterestObserver? = nil,
      full : Bool = false,
    ) : Bytes
      base_tick = full ? 0_u32 : @last_tick
      reset_baselines if full

      seen, visible = collect_visible(world, observer)
      despawned = collect_despawned(seen)
      entity_records = encode_visible_records(visible, full)

      @writer.reset
      @writer.write_u32(MAGIC)
      @writer.write_varuint(base_tick.to_u64)
      @writer.write_varuint(tick.to_u64)
      @writer.write_varuint(despawned.size.to_u64)
      despawned.each { |id| @writer.write_varuint(id.to_u64) }
      @writer.write_varuint(entity_records.size.to_u64)
      entity_records.each do |net_id, is_spawn, comp_count, payload|
        @writer.write_varuint(net_id.id.to_u64)
        @writer.write_bool(is_spawn)
        if is_spawn
          @writer.write_varuint(net_id.owner.to_u64)
          @writer.write_u8(net_id.authority.value.to_u8)
        end
        @writer.write_varuint(comp_count.to_u64)
        @writer.io.write(payload)
      end

      @last_tick = tick
      @writer.to_slice.dup
    end

    private def collect_visible(world : Garnet::World, observer : InterestObserver?) : Tuple(Set(UInt32), Array({Garnet::Entity, NetId}))
      seen = Set(UInt32).new
      visible = [] of {Garnet::Entity, NetId}
      world.query(NetId) do |candidate, net_id|
        next if candidate.dead?
        next unless visible_to_observer?(candidate, observer)
        seen << net_id.id
        visible << {candidate, net_id}
      end
      {seen, visible}
    end

    private def visible_to_observer?(entity : Garnet::Entity, observer : InterestObserver?) : Bool
      return true unless observer
      spatial = entity[SpatialInterest]?
      return true unless spatial
      spatial.within?(observer.x, observer.y, observer.z, observer.radius)
    end

    private def collect_despawned(seen : Set(UInt32)) : Array(UInt32)
      despawned = [] of UInt32
      @known_entities.each do |id|
        next if seen.includes?(id)
        despawned << id
        @registry.binary_codecs.each(&.forget(id))
      end
      despawned.each { |id| @known_entities.delete(id) }
      despawned
    end

    private def encode_visible_records(visible : Array({Garnet::Entity, NetId}), full : Bool) : Array({NetId, Bool, Int32, Bytes})
      records = [] of {NetId, Bool, Int32, Bytes}
      visible.each do |entity, net_id|
        is_spawn = !@known_entities.includes?(net_id.id)
        @comp_scratch.reset
        comp_count = 0
        @registry.binary_codecs.each do |codec|
          comp_count += 1 if codec.write_delta(entity, @comp_scratch, is_spawn || full)
        end
        @known_entities << net_id.id if is_spawn
        if is_spawn || comp_count > 0
          records << {net_id, is_spawn, comp_count, @comp_scratch.to_slice.dup}
        end
      end
      records
    end

    # Applies a binary delta packet produced by `#capture_delta` onto *world*,
    # honoring `NetId` authority rules. Returns `{tick, applied_count}`.
    def apply_delta(
      world : Garnet::World,
      bytes : Bytes,
      *,
      sender : PeerId = SERVER_PEER,
      on_spawn : Proc(NetId, Garnet::Entity)? = nil,
    ) : Tuple(UInt32, Int32)
      reader = Garnet::Reflect::BinaryReader.new(bytes)
      magic = reader.read_u32
      raise Garnet::Reflect::Error.new("Invalid binary snapshot magic", code: "invalid_magic") unless magic == MAGIC
      _base_tick = reader.read_varuint.to_u32
      tick = reader.read_varuint.to_u32

      applied = 0
      despawn_count = reader.read_varuint.to_i32
      despawn_count.times do
        id = reader.read_varuint.to_u32
        if entity = resolve_entity(world, id)
          if entity[NetId].can_mutate?(sender)
            entity.kill!
            @entity_index.delete(id)
            applied += 1
          end
        end
      end

      entity_count = reader.read_varuint.to_i32
      entity_count.times do
        applied += apply_entity_record(world, reader, sender, on_spawn)
      end
      {tick, applied}
    end

    private def apply_entity_record(
      world : Garnet::World,
      reader : Garnet::Reflect::BinaryReader,
      sender : PeerId,
      on_spawn : Proc(NetId, Garnet::Entity)?,
    ) : Int32
      id = reader.read_varuint.to_u32
      is_spawn = reader.read_bool
      owner = is_spawn ? reader.read_varuint.to_u32 : SERVER_PEER
      authority = is_spawn ? Authority.from_value(reader.read_u8.to_i32) : Authority::Server
      comp_count = reader.read_varuint.to_i32

      target = resolve_authorized_target(world, id, is_spawn, owner, authority, sender, on_spawn)
      comp_count.times do
        apply_or_skip_component(world, target, reader)
      end
      target ? 1 : 0
    end

    private def resolve_authorized_target(
      world : Garnet::World,
      id : UInt32,
      is_spawn : Bool,
      owner : PeerId,
      authority : Authority,
      sender : PeerId,
      on_spawn : Proc(NetId, Garnet::Entity)?,
    ) : Garnet::Entity?
      if existing = resolve_entity(world, id)
        return existing if existing[NetId].can_mutate?(sender)
        return
      end
      return unless is_spawn && (sender == SERVER_PEER || owner == sender)
      net_id = NetId.new(id, owner, authority)
      created = on_spawn ? on_spawn.call(net_id) : world.spawn
      world.set(created, net_id) unless created[NetId]?
      @entity_index[id] = created.handle
      created
    end

    private def apply_or_skip_component(
      world : Garnet::World,
      target : Garnet::Entity?,
      reader : Garnet::Reflect::BinaryReader,
    ) : Nil
      codec_idx = reader.read_varuint.to_i32
      codec = @registry.binary_codec_at?(codec_idx) ||
              raise Garnet::Reflect::Error.new("Unknown binary codec index #{codec_idx}", code: "invalid_codec")
      if entity = target
        codec.apply_binary(world, entity, reader)
      else
        dummy = world.spawn
        codec.apply_binary(world, dummy, reader)
        dummy.kill!
      end
    end

    private def resolve_entity(world : Garnet::World, net_id : UInt32) : Garnet::Entity?
      if handle = @entity_index[net_id]?
        if resolved = handle.resolve?(world)
          return resolved unless resolved.dead?
        end
        @entity_index.delete(net_id)
      end
      world.query(NetId) do |candidate, comp|
        next if candidate.dead?
        @entity_index[comp.id] = candidate.handle
        return candidate if comp.id == net_id
      end
      nil
    end
  end
end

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
    @write_peer_delta : Proc(Garnet::Entity, PeerId, UInt32, UInt32, Int32, Garnet::Reflect::BinaryWriter, Bool, Bool)
    @apply_binary : Proc(Garnet::World, Garnet::Entity, Garnet::Reflect::BinaryReader, Nil)
    @forget_entity : Proc(UInt32, Nil)
    @forget_peer : Proc(PeerId, Nil)
    @clear_baselines : Proc(Nil)

    def initialize(
      @index : Int32,
      @name : String,
      @replicated_only : Bool,
      @write_delta : Proc(Garnet::Entity, Garnet::Reflect::BinaryWriter, Bool, Bool),
      @write_peer_delta : Proc(Garnet::Entity, PeerId, UInt32, UInt32, Int32, Garnet::Reflect::BinaryWriter, Bool, Bool),
      @apply_binary : Proc(Garnet::World, Garnet::Entity, Garnet::Reflect::BinaryReader, Nil),
      @forget_entity : Proc(UInt32, Nil),
      @forget_peer : Proc(PeerId, Nil),
      @clear_baselines : Proc(Nil),
    )
    end

    def write_delta(entity : Garnet::Entity, writer : Garnet::Reflect::BinaryWriter, full : Bool) : Bool
      @write_delta.call(entity, writer, full)
    end

    def write_peer_delta(
      entity : Garnet::Entity,
      peer : PeerId,
      tick : UInt32,
      base_tick : UInt32,
      history : Int32,
      writer : Garnet::Reflect::BinaryWriter,
      force_full : Bool,
    ) : Bool
      @write_peer_delta.call(entity, peer, tick, base_tick, history, writer, force_full)
    end

    def apply_binary(world : Garnet::World, entity : Garnet::Entity, reader : Garnet::Reflect::BinaryReader) : Nil
      @apply_binary.call(world, entity, reader)
    end

    def forget(net_id : UInt32) : Nil
      @forget_entity.call(net_id)
    end

    def forget_peer(peer : PeerId) : Nil
      @forget_peer.call(peer)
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
      register_reflected_json(type, info, codec_name, rep_only) unless @codecs.has_key?(codec_name)
      @binary_by_name[codec_name]? || build_binary_codec(type, codec_name, rep_only)
    end

    private def register_reflected_json(type : T.class, info : Garnet::Reflect::TypeInfo, codec_name : String, rep_only : Bool) : Nil forall T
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

    private def build_binary_codec(type : T.class, codec_name : String, rep_only : Bool) : ReflectedBinaryCodec forall T
      baselines = {} of UInt32 => T
      peer_history = {} of PeerId => Hash(UInt32, Hash(UInt32, T))
      peer_ticks = {} of PeerId => Deque(UInt32)
      idx = @binary_codecs.size
      write_delta = ->(entity : Garnet::Entity, writer : Garnet::Reflect::BinaryWriter, full : Bool) do
        comp = entity[T]?
        return false unless comp
        net_id = entity[NetId].id
        prev = full ? nil : baselines[net_id]?
        mask = prev ? comp.reflect_diff_mask(prev, replicated_only: rep_only) : UInt64::MAX
        return false if mask == 0_u64
        writer.write_varuint(idx.to_u64)
        comp.reflect_write_binary(writer, mask, replicated_only: rep_only)
        baselines[net_id] = comp
        true
      end
      write_peer_delta = ->(entity : Garnet::Entity, peer : PeerId, tick : UInt32, base_tick : UInt32, history : Int32, writer : Garnet::Reflect::BinaryWriter, force_full : Bool) do
        comp = entity[T]?
        return false unless comp
        net_id = entity[NetId].id
        by_tick = (peer_history[peer] ||= {} of UInt32 => Hash(UInt32, T))
        tick_order = (peer_ticks[peer] ||= Deque(UInt32).new)
        unless by_tick.has_key?(tick)
          by_tick[tick] = {} of UInt32 => T
          tick_order << tick
          while tick_order.size > history
            by_tick.delete(tick_order.shift)
          end
        end
        by_tick[tick][net_id] = comp

        prev = (force_full || base_tick == 0_u32) ? nil : by_tick[base_tick]?.try(&.[net_id]?)
        mask = prev ? comp.reflect_diff_mask(prev, replicated_only: rep_only) : UInt64::MAX
        return false if mask == 0_u64
        writer.write_varuint(idx.to_u64)
        comp.reflect_write_binary(writer, mask, replicated_only: rep_only)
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
      forget_peer = ->(peer : PeerId) do
        peer_history.delete(peer)
        peer_ticks.delete(peer)
        nil
      end
      clear = -> do
        baselines.clear
        peer_history.clear
        peer_ticks.clear
        nil
      end

      binary = ReflectedBinaryCodec.new(idx, codec_name, rep_only, write_delta, write_peer_delta, apply_binary, forget, forget_peer, clear)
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
    @peer_known = {} of PeerId => Hash(UInt32, Set(UInt32))
    @peer_known_ticks = {} of PeerId => Deque(UInt32)
    @entity_index = {} of UInt32 => Garnet::EntityHandle
    @writer = Garnet::Reflect::BinaryWriter.new
    @comp_scratch = Garnet::Reflect::BinaryWriter.new

    def initialize(@registry : ReplicationRegistry)
    end

    # Checks whether *bytes* starts with the `GRN1` binary snapshot magic header.
    def self.binary_snapshot?(bytes : Bytes) : Bool
      return false if bytes.size < 4
      IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4]) == MAGIC
    end

    # Peeks the server tick stored in a `GRN1` binary snapshot header without
    # decoding the payload, or returns `nil` if malformed.
    def self.peek_tick(bytes : Bytes) : UInt32?
      return unless binary_snapshot?(bytes)
      reader = Garnet::Reflect::BinaryReader.new(bytes[4..])
      _base_tick = reader.read_varuint
      reader.read_varuint.to_u32
    rescue IO::Error
      nil
    end

    # Resets tracked entity and component baselines so the next capture emits a
    # full snapshot.
    def reset_baselines : Nil
      @last_tick = 0_u32
      @known_entities.clear
      @peer_known.clear
      @peer_known_ticks.clear
      @registry.binary_codecs.each(&.clear_baselines)
    end

    # Forgets all per-peer baseline history for *peer*.
    def forget_peer(peer : PeerId) : Nil
      @peer_known.delete(peer)
      @peer_known_ticks.delete(peer)
      @registry.binary_codecs.each(&.forget_peer(peer))
    end

    # Captures a compact binary delta for *peer* at *tick* diffed against
    # *acked_tick* (or a full snapshot if *acked_tick* is `0` or no longer in
    # the per-peer *history*). Returns `{bytes, full_snapshot, empty_delta}`.
    def capture_delta_for_peer(
      world : Garnet::World,
      peer : PeerId,
      tick : UInt32,
      acked_tick : UInt32,
      *,
      history : Int32 = 64,
      observer : InterestObserver? = nil,
    ) : Tuple(Bytes, Bool, Bool)
      by_tick = (@peer_known[peer] ||= {} of UInt32 => Set(UInt32))
      tick_order = (@peer_known_ticks[peer] ||= Deque(UInt32).new)
      base_known = acked_tick > 0_u32 ? by_tick[acked_tick]? : nil
      full = base_known.nil?
      effective_base = full ? 0_u32 : acked_tick

      seen, visible = collect_visible(world, observer)
      despawned = [] of UInt32
      if base_set = base_known
        base_set.each { |id| despawned << id unless seen.includes?(id) }
      end

      records = encode_peer_records(visible, peer, tick, effective_base, history, base_known, full)
      by_tick[tick] = seen
      tick_order << tick
      while tick_order.size > history
        by_tick.delete(tick_order.shift)
      end

      empty = !full && despawned.empty? && records.empty?
      bytes = write_packet(effective_base, tick, despawned, records)
      {bytes, full, empty}
    end

    private def encode_peer_records(
      visible : Array({Garnet::Entity, NetId}),
      peer : PeerId,
      tick : UInt32,
      base_tick : UInt32,
      history : Int32,
      base_known : Set(UInt32)?,
      full : Bool,
    ) : Array({NetId, Bool, Int32, Bytes})
      records = [] of {NetId, Bool, Int32, Bytes}
      visible.each do |entity, net_id|
        is_spawn = base_known.nil? || !base_known.includes?(net_id.id)
        @comp_scratch.reset
        comp_count = 0
        @registry.binary_codecs.each do |codec|
          if codec.write_peer_delta(entity, peer, tick, base_tick, history, @comp_scratch, is_spawn || full)
            comp_count += 1
          end
        end
        if is_spawn || comp_count > 0
          records << {net_id, is_spawn, comp_count, @comp_scratch.to_slice.dup}
        end
      end
      records
    end

    private def write_packet(
      base_tick : UInt32,
      tick : UInt32,
      despawned : Array(UInt32),
      entity_records : Array({NetId, Bool, Int32, Bytes}),
    ) : Bytes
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
      @writer.to_slice.dup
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

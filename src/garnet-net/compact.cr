module Garnet::Net
  # How one replicated field travels in compact snapshots (see
  # `ReplicationRegistry#register`).
  #
  # - `.quantized(name, step)`: a number rounded to a multiple of *step*,
  #   sent as a zigzag varint of the change in steps since the baseline. A
  #   position to 1 cm (`step: 0.01`) that moved 5 cm costs one byte.
  # - `.f32(name)`: a number rounded to 32-bit float, sent as 4 bytes.
  # - `.f64(name)`: a number sent exactly, as 8 bytes.
  # - `.int(name)`: an integer, sent as a zigzag varint of the change.
  # - `.bool(name)` and `.string(name)`.
  struct Field
    enum Kind : UInt8
      Quantized
      F32
      F64
      Int
      Bool
      String
    end

    getter name : String
    getter kind : Kind
    getter step : Float64

    def initialize(@name : String, @kind : Kind, @step : Float64 = 0.0)
      if @kind.quantized? && !(@step > 0.0 && @step.finite?)
        raise ArgumentError.new("Field #{@name} needs a positive quantization step")
      end
    end

    def self.quantized(name : String, step : Float64) : self
      new(name, Kind::Quantized, step)
    end

    def self.f32(name : String) : self
      new(name, Kind::F32)
    end

    def self.f64(name : String) : self
      new(name, Kind::F64)
    end

    def self.int(name : String) : self
      new(name, Kind::Int)
    end

    def self.bool(name : String) : self
      new(name, Kind::Bool)
    end

    def self.string(name : String) : self
      new(name, Kind::String)
    end

    # *value* as clients will see it.
    def normalize(value : JSON::Any) : JSON::Any
      case @kind
      in .quantized? then JSON::Any.new(steps(value).to_f64 * @step)
      in .f32?       then JSON::Any.new(Field.number(@name, value).to_f32.to_f64)
      in .f64?       then JSON::Any.new(Field.number(@name, value))
      in .int?       then JSON::Any.new(Field.integer(@name, value))
      in .bool?
        raise ArgumentError.new("Field #{@name} expects a Bool, got #{value.inspect}") if value.as_bool?.nil?
        value
      in .string?
        raise ArgumentError.new("Field #{@name} expects a String, got #{value.inspect}") unless value.as_s?
        value
      end
    end

    # :nodoc:
    def steps(value : JSON::Any) : Int64
      (Field.number(@name, value) / @step).round.to_i64
    end

    # :nodoc:
    def self.number(name : String, value : JSON::Any) : Float64
      value.as_f? || value.as_i64?.try(&.to_f64) ||
        raise ArgumentError.new("Field #{name} expects a number, got #{value.inspect}")
    end

    # :nodoc:
    def self.integer(name : String, value : JSON::Any) : Int64
      value.as_i64? || raise ArgumentError.new("Field #{name} expects an integer, got #{value.inspect}")
    end
  end

  # Varint and zigzag helpers for compact encodings.
  module Wire
    def self.write_uvarint(io : IO, value : UInt64) : Nil
      while value >= 0x80
        io.write_byte((value & 0x7f).to_u8 | 0x80_u8)
        value >>= 7
      end
      io.write_byte(value.to_u8)
    end

    def self.read_uvarint(io : IO) : UInt64
      result = 0_u64
      shift = 0
      loop do
        byte = io.read_byte || raise IO::EOFError.new
        raise IO::Error.new("Varint too long") if shift > 63
        result |= (byte & 0x7f).to_u64 << shift
        return result if byte < 0x80
        shift += 7
      end
    end

    def self.write_varint(io : IO, value : Int64) : Nil
      write_uvarint(io, ((value << 1) ^ (value >> 63)).to_u64!)
    end

    def self.read_varint(io : IO) : Int64
      raw = read_uvarint(io)
      (raw >> 1).to_i64! ^ -((raw & 1).to_i64!)
    end

    def self.write_string(io : IO, value : String) : Nil
      write_uvarint(io, value.bytesize.to_u64)
      io.write(value.to_slice)
    end

    def self.read_string(io : IO) : String
      size = read_uvarint(io)
      raise IO::Error.new("String too long") if size > 1_u64 << 24
      bytes = Bytes.new(size.to_i)
      io.read_fully(bytes)
      String.new(bytes)
    end
  end

  # The compact binary form of a `SnapshotDelta`, encoded against the
  # baseline snapshot it was diffed from.
  #
  # Layout (varints are LEB128, signed ones zigzag):
  #
  # ```text
  # u8 FORMAT, varint tick, varint base_tick (0: none)
  # varint count, net ids of despawned entities (ascending, gap-coded)
  # varint count, spawned entities: gap-coded id, varint owner, u8 authority, components
  # varint count, changed entities: gap-coded id, components
  # components: varint count, then per component varint codec index and its fields:
  #   with a schema, varint bitmask of fields present, then each value
  #   without, varint count, then name and tagged value per field
  # ```
  #
  # Quantized and integer fields send the change against the same field in
  # the baseline (or against 0 for spawned entities and new components).
  # `.decode` needs the same baseline, which the client looks up by
  # `base_tick` among the snapshots it applied.
  module CompactSnapshot
    FORMAT = 0xC5_u8

    private enum Tag : UInt8
      Null
      False
      True
      Int
      Float
      String
      Json
    end

    # Encodes *delta*, which was diffed from *baseline*.
    def self.encode(registry : ReplicationRegistry, delta : SnapshotDelta, baseline : WorldSnapshot?) : Bytes
      io = IO::Memory.new
      io.write_byte(FORMAT)
      Wire.write_uvarint(io, delta.tick.to_u64)
      Wire.write_uvarint(io, baseline ? delta.base_tick.to_u64 : 0_u64)
      write_ids(io, delta.despawned.sort)
      spawned = delta.spawned.sort_by(&.net_id)
      write_gaps(io, spawned.map(&.net_id)) do |index|
        entity = spawned[index]
        Wire.write_uvarint(io, entity.owner.to_u64)
        io.write_byte(entity.authority.value.to_u8)
        write_components(io, registry, entity.components, nil)
      end
      changed_ids = delta.changed.keys.sort!
      write_gaps(io, changed_ids) do |index|
        id = changed_ids[index]
        write_components(io, registry, delta.changed[id], baseline.try(&.entities[id]?).try(&.components))
      end
      io.to_slice
    end

    # The tick of an encoded snapshot, without decoding it, or `nil` if
    # *bytes* isn't one.
    def self.peek_tick(bytes : Bytes) : UInt32?
      return if bytes.empty? || bytes[0] != FORMAT
      io = IO::Memory.new(bytes)
      io.read_byte
      Wire.read_uvarint(io).to_u32
    rescue IO::Error
      nil
    end

    # The baseline tick an encoded snapshot needs (0 for none).
    def self.peek_base_tick(bytes : Bytes) : UInt32?
      return if bytes.empty? || bytes[0] != FORMAT
      io = IO::Memory.new(bytes)
      io.read_byte
      Wire.read_uvarint(io)
      Wire.read_uvarint(io).to_u32
    rescue IO::Error
      nil
    end

    # Decodes *bytes* against *baseline* (which must be the snapshot at its
    # base tick, or `nil` when it has none) into a `SnapshotDelta` with
    # absolute values, for `WorldSnapshot#apply` or inspection.
    def self.decode(registry : ReplicationRegistry, bytes : Bytes, baseline : WorldSnapshot?) : SnapshotDelta
      io = IO::Memory.new(bytes)
      raise ArgumentError.new("Not a compact snapshot") unless io.read_byte == FORMAT
      tick = Wire.read_uvarint(io).to_u32
      base_tick = Wire.read_uvarint(io).to_u32
      if base_tick != 0 && baseline.try(&.tick) != base_tick
        raise ArgumentError.new("Snapshot #{tick} needs baseline #{base_tick}, got #{baseline.try(&.tick).inspect}")
      end
      base = base_tick == 0 ? nil : baseline
      despawned = read_ids(io)
      spawned = [] of EntitySnapshot
      read_gaps(io) do |id|
        owner = Wire.read_uvarint(io).to_u32
        authority = Authority.from_value((io.read_byte || raise IO::EOFError.new).to_i)
        spawned << EntitySnapshot.new(id, owner, authority, read_components(io, registry, nil))
      end
      changed = {} of UInt32 => Hash(String, Hash(String, JSON::Any))
      read_gaps(io) do |id|
        changed[id] = read_components(io, registry, base.try(&.entities[id]?).try(&.components))
      end
      SnapshotDelta.new(base.try(&.tick) || 0_u32, tick, spawned, despawned, changed)
    end

    private def self.write_ids(io : IO, ids : Array(UInt32)) : Nil
      write_gaps(io, ids) { }
    end

    private def self.read_ids(io : IO) : Array(UInt32)
      ids = [] of UInt32
      read_gaps(io) { |id| ids << id }
      ids
    end

    private def self.write_gaps(io : IO, ids : Array(UInt32), & : Int32 ->) : Nil
      Wire.write_uvarint(io, ids.size.to_u64)
      previous = 0_u32
      ids.each_with_index do |id, index|
        Wire.write_uvarint(io, (id - previous).to_u64)
        previous = id
        yield index
      end
    end

    private def self.read_gaps(io : IO, & : UInt32 ->) : Nil
      count = Wire.read_uvarint(io)
      previous = 0_u32
      count.times do
        previous = previous &+ Wire.read_uvarint(io).to_u32
        yield previous
      end
    end

    private def self.write_components(io : IO, registry : ReplicationRegistry,
                                      comps : Hash(String, Hash(String, JSON::Any)),
                                      base : Hash(String, Hash(String, JSON::Any))?) : Nil
      codecs = comps.keys.map { |name| registry.codec?(name) || raise ArgumentError.new("Unknown codec #{name}") }
      codecs.sort_by!(&.index)
      Wire.write_uvarint(io, codecs.size.to_u64)
      codecs.each do |codec|
        Wire.write_uvarint(io, codec.index.to_u64)
        write_fields(io, codec, comps[codec.name], base.try(&.[codec.name]?))
      end
    end

    private def self.read_components(io : IO, registry : ReplicationRegistry,
                                     base : Hash(String, Hash(String, JSON::Any))?) : Hash(String, Hash(String, JSON::Any))
      out = {} of String => Hash(String, JSON::Any)
      Wire.read_uvarint(io).times do
        index = Wire.read_uvarint(io).to_i
        codec = registry.codec_at?(index) || raise ArgumentError.new("Unknown codec index #{index}")
        out[codec.name] = read_fields(io, codec, base.try(&.[codec.name]?))
      end
      out
    end

    private def self.write_fields(io : IO, codec : ReplicationRegistry::Codec, values : Hash(String, JSON::Any),
                                  base : Hash(String, JSON::Any)?) : Nil
      if fields = codec.fields
        mask = 0_u64
        fields.each_with_index { |field, bit| mask |= 1_u64 << bit if values.has_key?(field.name) }
        Wire.write_uvarint(io, mask)
        fields.each do |field|
          value = values[field.name]? || next
          write_field(io, field, value, base.try(&.[field.name]?))
        end
      else
        Wire.write_uvarint(io, values.size.to_u64)
        values.each do |name, value|
          Wire.write_string(io, name)
          write_tagged(io, value)
        end
      end
    end

    private def self.read_fields(io : IO, codec : ReplicationRegistry::Codec,
                                 base : Hash(String, JSON::Any)?) : Hash(String, JSON::Any)
      out = {} of String => JSON::Any
      if fields = codec.fields
        mask = Wire.read_uvarint(io)
        fields.each_with_index do |field, bit|
          next if mask & (1_u64 << bit) == 0
          out[field.name] = read_field(io, field, base.try(&.[field.name]?))
        end
      else
        Wire.read_uvarint(io).times do
          name = Wire.read_string(io)
          out[name] = read_tagged(io)
        end
      end
      out
    end

    private def self.write_field(io : IO, field : Field, value : JSON::Any, base : JSON::Any?) : Nil
      case field.kind
      in .quantized?
        Wire.write_varint(io, field.steps(value) &- (base ? field.steps(base) : 0_i64))
      in .int?
        Wire.write_varint(io, Field.integer(field.name, value) &- (base ? Field.integer(field.name, base) : 0_i64))
      in .f32?
        io.write_bytes(Field.number(field.name, value).to_f32, IO::ByteFormat::LittleEndian)
      in .f64?
        io.write_bytes(Field.number(field.name, value), IO::ByteFormat::LittleEndian)
      in .bool?
        io.write_byte(value.as_bool ? 1_u8 : 0_u8)
      in .string?
        Wire.write_string(io, value.as_s)
      end
    end

    private def self.read_field(io : IO, field : Field, base : JSON::Any?) : JSON::Any
      case field.kind
      in .quantized?
        steps = Wire.read_varint(io) &+ (base ? field.steps(base) : 0_i64)
        JSON::Any.new(steps.to_f64 * field.step)
      in .int?
        JSON::Any.new(Wire.read_varint(io) &+ (base ? Field.integer(field.name, base) : 0_i64))
      in .f32?
        JSON::Any.new(io.read_bytes(Float32, IO::ByteFormat::LittleEndian).to_f64)
      in .f64?
        JSON::Any.new(io.read_bytes(Float64, IO::ByteFormat::LittleEndian))
      in .bool?
        JSON::Any.new(io.read_byte == 1_u8)
      in .string?
        JSON::Any.new(Wire.read_string(io))
      end
    end

    private def self.write_tagged(io : IO, value : JSON::Any) : Nil
      raw = value.raw
      case raw
      when Nil
        io.write_byte(Tag::Null.value)
      when Bool
        io.write_byte((raw ? Tag::True : Tag::False).value)
      when Int64
        io.write_byte(Tag::Int.value)
        Wire.write_varint(io, raw)
      when Float64
        io.write_byte(Tag::Float.value)
        io.write_bytes(raw, IO::ByteFormat::LittleEndian)
      when String
        io.write_byte(Tag::String.value)
        Wire.write_string(io, raw)
      else
        io.write_byte(Tag::Json.value)
        Wire.write_string(io, value.to_json)
      end
    end

    private def self.read_tagged(io : IO) : JSON::Any
      tag = Tag.from_value?(io.read_byte || raise IO::EOFError.new) || raise IO::Error.new("Unknown value tag")
      case tag
      in .null?   then JSON::Any.new(nil)
      in .false?  then JSON::Any.new(false)
      in .true?   then JSON::Any.new(true)
      in .int?    then JSON::Any.new(Wire.read_varint(io))
      in .float?  then JSON::Any.new(io.read_bytes(Float64, IO::ByteFormat::LittleEndian))
      in .string? then JSON::Any.new(Wire.read_string(io))
      in .json?   then JSON.parse(Wire.read_string(io))
      end
    end
  end
end

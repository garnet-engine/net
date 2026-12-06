require "garnet-math"

module Garnet::Net
  # Authoritative hitbox pose for one networked entity at a server tick.
  # When *radius* is provided, hit queries test against a sphere; otherwise
  # against an axis-aligned bounding box centered at *center* with *half_extents*.
  record HitboxPose,
    net_id : UInt32,
    center : Garnet::Math::Vec3,
    half_extents : Garnet::Math::Vec3 = Garnet::Math::Vec3.new(0.5_f32, 0.5_f32, 0.5_f32),
    radius : Float32? = nil

  # Result of a server-side lag-compensated hitbox raycast.
  record RewindHit,
    net_id : UInt32,
    distance : Float32,
    point : Garnet::Math::Vec3,
    rewound_time : Float64

  # Server-side lag compensation / hitbox rewind history.
  #
  # Records a bounded ring of authoritative per-tick entity hitbox poses. When
  # a shooter fires at `client_view_time = server_now - rtt * 0.5 - interp_delay`,
  # the server rewinds hitboxes (clamped to `#max_rewind` seconds to prevent
  # timestamp spoofing), interpolates poses between bracketing ticks, and runs
  # raycast or sphere queries against the exact world the shooter saw.
  class LagCompensationHistory
    private record Frame, tick : UInt32, time : Float64, poses : Hash(UInt32, HitboxPose)

    getter max_rewind : Float64
    getter capacity : Int32
    @frames : Deque(Frame)

    def initialize(*, @max_rewind : Float64 = 0.25, @capacity : Int32 = 64)
      raise ArgumentError.new("max_rewind must be positive") unless @max_rewind > 0.0
      raise ArgumentError.new("capacity must be >= 2") if @capacity < 2
      @frames = Deque(Frame).new(@capacity)
    end

    def frame_count : Int32
      @frames.size
    end

    def latest_time : Float64?
      @frames.last?.try(&.time)
    end

    # Records authoritative hitbox *poses* for server *tick* at *time* (seconds).
    def record_frame(tick : UInt32, time : Float64, poses : Enumerable(HitboxPose)) : Nil
      map = Hash(UInt32, HitboxPose).new
      poses.each { |pose| map[pose.net_id] = pose }
      @frames.shift if @frames.size >= @capacity
      @frames << Frame.new(tick, time, map)
      prune_old(time)
    end

    # Samples interpolated hitbox poses at *target_time* (clamped to within
    # `[latest_time - max_rewind, latest_time]`).
    def sample_poses(target_time : Float64) : {Float64, Array(HitboxPose)}
      return {target_time, [] of HitboxPose} if @frames.empty?
      latest = @frames.last
      clamped = target_time.clamp(latest.time - @max_rewind, latest.time)

      if @frames.size == 1 || clamped <= @frames.first.time
        return {clamped, @frames.first.poses.values}
      end
      if clamped >= latest.time
        return {clamped, latest.poses.values}
      end

      i = 0
      last_idx = @frames.size - 1
      while i < last_idx
        first = @frames[i]
        second = @frames[i + 1]
        if clamped >= first.time && clamped <= second.time
          return {clamped, interpolate_frames(first, second, clamped)}
        end
        i += 1
      end
      {clamped, latest.poses.values}
    end

    # Rewinds hitboxes to *target_time* (clamped by `#max_rewind`) and returns
    # the closest `RewindHit` along the ray `(origin, direction)` within
    # *max_distance*, optionally ignoring *exclude_net_id* (the shooter).
    def rewind_raycast(
      origin : Garnet::Math::Vec3,
      direction : Garnet::Math::Vec3,
      max_distance : Float32,
      target_time : Float64,
      *,
      exclude_net_id : UInt32? = nil,
    ) : RewindHit?
      dir = normalize_vec3(direction) || return
      rewound_time, poses = sample_poses(target_time)
      best_t = max_distance
      best_id = nil.as(UInt32?)

      poses.each do |pose|
        next if exclude_net_id && pose.net_id == exclude_net_id
        hit_t = intersect_pose(origin, dir, pose, best_t)
        if hit_t && hit_t < best_t
          best_t = hit_t
          best_id = pose.net_id
        end
      end

      return unless id = best_id
      hit_point = Garnet::Math::Vec3.new(
        origin.x + dir.x * best_t,
        origin.y + dir.y * best_t,
        origin.z + dir.z * best_t
      )
      RewindHit.new(id, best_t, hit_point, rewound_time)
    end

    # Rewinds hitboxes to *target_time* and returns all entity `NetId#id`s
    # overlapping the query sphere `(center, radius)`.
    def rewind_sphere_query(
      center : Garnet::Math::Vec3,
      radius : Float32,
      target_time : Float64,
      *,
      exclude_net_id : UInt32? = nil,
    ) : Array(UInt32)
      _, poses = sample_poses(target_time)
      hits = [] of UInt32
      poses.each do |pose|
        next if exclude_net_id && pose.net_id == exclude_net_id
        hits << pose.net_id if sphere_overlaps_pose?(center, radius, pose)
      end
      hits
    end

    private def prune_old(latest_time : Float64) : Nil
      cutoff = latest_time - @max_rewind - 0.1
      while @frames.size > 2 && @frames[1].time < cutoff
        @frames.shift
      end
    end

    private def interpolate_frames(first : Frame, second : Frame, target_time : Float64) : Array(HitboxPose)
      span = second.time - first.time
      alpha = span > 0.0 ? ((target_time - first.time) / span).to_f32 : 1_f32
      result = [] of HitboxPose
      second.poses.each do |net_id, next_pose|
        if prev_pose = first.poses[net_id]?
          result << lerp_pose(prev_pose, next_pose, alpha)
        else
          result << next_pose
        end
      end
      result
    end

    private def lerp_pose(first : HitboxPose, second : HitboxPose, alpha : Float32) : HitboxPose
      center = lerp_vec3(first.center, second.center, alpha)
      extents = lerp_vec3(first.half_extents, second.half_extents, alpha)
      radius = if (r1 = first.radius) && (r2 = second.radius)
                 r1 + (r2 - r1) * alpha
               else
                 second.radius
               end
      HitboxPose.new(second.net_id, center, extents, radius)
    end

    private def lerp_vec3(first : Garnet::Math::Vec3, second : Garnet::Math::Vec3, alpha : Float32) : Garnet::Math::Vec3
      Garnet::Math::Vec3.new(
        first.x + (second.x - first.x) * alpha,
        first.y + (second.y - first.y) * alpha,
        first.z + (second.z - first.z) * alpha
      )
    end

    private def normalize_vec3(vec : Garnet::Math::Vec3) : Garnet::Math::Vec3?
      len2 = vec.x * vec.x + vec.y * vec.y + vec.z * vec.z
      return if len2 <= 0_f32
      inv = 1_f32 / ::Math.sqrt(len2).to_f32
      Garnet::Math::Vec3.new(vec.x * inv, vec.y * inv, vec.z * inv)
    end

    private def intersect_pose(origin : Garnet::Math::Vec3, dir : Garnet::Math::Vec3, pose : HitboxPose, max_t : Float32) : Float32?
      if r = pose.radius
        ray_sphere_t(origin, dir, pose.center, r, max_t)
      else
        ray_aabb_t(origin, dir, pose.center, pose.half_extents, max_t)
      end
    end

    private def ray_sphere_t(origin : Garnet::Math::Vec3, dir : Garnet::Math::Vec3, center : Garnet::Math::Vec3, radius : Float32, max_t : Float32) : Float32?
      oc_x = origin.x - center.x
      oc_y = origin.y - center.y
      oc_z = origin.z - center.z
      b = oc_x * dir.x + oc_y * dir.y + oc_z * dir.z
      c = oc_x * oc_x + oc_y * oc_y + oc_z * oc_z - radius * radius
      disc = b * b - c
      return if disc < 0_f32
      sqrt_disc = ::Math.sqrt(disc).to_f32
      t = -b - sqrt_disc
      t = -b + sqrt_disc if t < 0_f32
      return if t < 0_f32 || t > max_t
      t
    end

    private def ray_aabb_t(origin : Garnet::Math::Vec3, dir : Garnet::Math::Vec3, center : Garnet::Math::Vec3, ext : Garnet::Math::Vec3, max_t : Float32) : Float32?
      inv_x = dir.x == 0_f32 ? Float32::INFINITY : 1_f32 / dir.x
      inv_y = dir.y == 0_f32 ? Float32::INFINITY : 1_f32 / dir.y
      inv_z = dir.z == 0_f32 ? Float32::INFINITY : 1_f32 / dir.z

      tx1 = (center.x - ext.x - origin.x) * inv_x
      tx2 = (center.x + ext.x - origin.x) * inv_x
      ty1 = (center.y - ext.y - origin.y) * inv_y
      ty2 = (center.y + ext.y - origin.y) * inv_y
      tz1 = (center.z - ext.z - origin.z) * inv_z
      tz2 = (center.z + ext.z - origin.z) * inv_z

      tmin = ::Math.max(::Math.max(::Math.min(tx1, tx2), ::Math.min(ty1, ty2)), ::Math.min(tz1, tz2))
      tmax = ::Math.min(::Math.min(::Math.max(tx1, tx2), ::Math.max(ty1, ty2)), ::Math.max(tz1, tz2))
      return if tmax < 0_f32 || tmin > tmax || tmin > max_t
      ::Math.max(tmin, 0_f32)
    end

    private def sphere_overlaps_pose?(center : Garnet::Math::Vec3, radius : Float32, pose : HitboxPose) : Bool
      if pr = pose.radius
        dx = center.x - pose.center.x
        dy = center.y - pose.center.y
        dz = center.z - pose.center.z
        sum_r = radius + pr
        dx * dx + dy * dy + dz * dz <= sum_r * sum_r
      else
        dx = axis_gap(center.x, pose.center.x - pose.half_extents.x, pose.center.x + pose.half_extents.x)
        dy = axis_gap(center.y, pose.center.y - pose.half_extents.y, pose.center.y + pose.half_extents.y)
        dz = axis_gap(center.z, pose.center.z - pose.half_extents.z, pose.center.z + pose.half_extents.z)
        dx * dx + dy * dy + dz * dz <= radius * radius
      end
    end

    private def axis_gap(val : Float32, lo : Float32, hi : Float32) : Float32
      if val < lo
        lo - val
      elsif val > hi
        val - hi
      else
        0_f32
      end
    end
  end
end

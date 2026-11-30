/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.spark.search;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Groups FTS index segments by the executor host that should search them.
 *
 * <p>A segment-per-task plan turns every segment into its own Spark task, so a table whose segment
 * count exceeds the slots one executor has runs the index in several scheduling waves: a task can
 * only start once the scheduler frees a slot, and the tasks of the last wave still pay the locality
 * wait and the cold index load. Grouping instead plans one task per host, and that task searches
 * the host's segments in one native scan, so the whole index runs in one wave and every task reads
 * the segments its own host has cached.
 *
 * <p>The grouping is a pure function of the segment list and the host list: the same input always
 * produces the same groups, a segment never moves to another host, and no segment is dropped.
 */
public final class FtsSegmentGrouping {

  /** One FTS index segment: the UUID a scan names and the fragments it covers. */
  public static final class Segment {
    private final UUID uuid;
    private final List<Integer> fragmentIds;

    public Segment(UUID uuid, List<Integer> fragmentIds) {
      this.uuid = uuid;
      this.fragmentIds = fragmentIds == null ? new ArrayList<>() : new ArrayList<>(fragmentIds);
    }

    public UUID uuid() {
      return uuid;
    }

    public List<Integer> fragmentIds() {
      return fragmentIds;
    }
  }

  /** The segments one host searches, and the fragments they cover between them. */
  public static final class Group {
    private final String host;
    private final List<UUID> segmentUuids;
    private final List<Integer> fragmentIds;

    Group(String host, List<UUID> segmentUuids, List<Integer> fragmentIds) {
      this.host = host;
      this.segmentUuids = segmentUuids;
      this.fragmentIds = fragmentIds;
    }

    /** The host this group is pinned to. */
    public String host() {
      return host;
    }

    /** The segments the task searches, in the order the index listed them. */
    public List<UUID> segmentUuids() {
      return segmentUuids;
    }

    /** Every fragment the group's segments cover, listed once. */
    public List<Integer> fragmentIds() {
      return fragmentIds;
    }
  }

  private FtsSegmentGrouping() {}

  /**
   * Groups {@code segments} by the host {@link SegmentAffinity#preferredHost} picks for each of
   * them, preserving the plan order both between and inside the groups.
   *
   * <p>{@code hosts} must not be empty: without a host there is nothing to group by, and returning
   * no group would silently drop segments. The caller plans one task per segment instead.
   */
  public static List<Group> byHost(List<Segment> segments, List<String> hosts) {
    if (hosts == null || hosts.isEmpty()) {
      throw new IllegalArgumentException(
          "Grouping FTS segments needs at least one executor host to group them by");
    }
    Map<String, List<UUID>> segmentsByHost = new LinkedHashMap<>();
    Map<String, Set<Integer>> fragmentsByHost = new LinkedHashMap<>();
    for (Segment segment : segments) {
      String host = SegmentAffinity.preferredHost(segment.uuid().toString(), hosts)[0];
      segmentsByHost.computeIfAbsent(host, key -> new ArrayList<>()).add(segment.uuid());
      fragmentsByHost
          .computeIfAbsent(host, key -> new LinkedHashSet<>())
          .addAll(segment.fragmentIds());
    }
    List<Group> groups = new ArrayList<>(segmentsByHost.size());
    for (Map.Entry<String, List<UUID>> entry : segmentsByHost.entrySet()) {
      groups.add(
          new Group(
              entry.getKey(),
              entry.getValue(),
              new ArrayList<>(fragmentsByHost.get(entry.getKey()))));
    }
    return groups;
  }
}

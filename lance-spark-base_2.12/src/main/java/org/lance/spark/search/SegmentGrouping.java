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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Groups index segments by the executor host that should search them, and splits each host's
 * segments into one task per core the host runs.
 *
 * <p>Both search paths that plan one unit per index segment and pin it to a host use this: the
 * distributed full-text scan, and the distributed vector scan.
 *
 * <p>A segment-per-task plan turns every segment into its own Spark task, so a table whose segment
 * count exceeds the slots one executor has runs the index in several scheduling waves: a task can
 * only start once the scheduler frees a slot, and the tasks of the last wave still pay the locality
 * wait and the cold index load. Grouping reduces the number of tasks by combining segments on their
 * preferred host. Actual placement and available slots still depend on Spark's scheduler.
 *
 * <p>One task per host would be too coarse: the segments of a host would be searched by a single
 * core one after another, which is slower than the scheduling waves it removes. Each host therefore
 * gets {@code min(cores, segments on that host)} tasks, balanced contiguous chunks of its segment
 * list, so the host's slots are all busy and every task still only searches a few segments.
 *
 * <p>The grouping is a pure function of the segment list, the host list and the slot budget: the
 * same input always produces the same groups, a segment never moves to another host, and no segment
 * is dropped or planned twice.
 */
public final class SegmentGrouping {

  /** One index segment: the UUID a scan names and the fragments it covers. */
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

  /** One task: a contiguous chunk of one host's segments, and the fragments they cover. */
  public static final class Group {
    private final String host;
    private final List<UUID> segmentUuids;
    private final List<Integer> fragmentIds;

    Group(String host, List<UUID> segmentUuids, List<Integer> fragmentIds) {
      this.host = host;
      this.segmentUuids = segmentUuids;
      this.fragmentIds = fragmentIds;
    }

    /** The host this task is pinned to. */
    public String host() {
      return host;
    }

    /** The segments the task searches, in the order the index listed them. */
    public List<UUID> segmentUuids() {
      return segmentUuids;
    }

    /** Every fragment the chunk's segments cover, listed once. */
    public List<Integer> fragmentIds() {
      return fragmentIds;
    }
  }

  private SegmentGrouping() {}

  /**
   * Groups {@code segments} by the host {@link SegmentAffinity#preferredHost} picks for each of
   * them, then splits each host's segments into at most {@code slotsPerHost} balanced contiguous
   * chunks. The plan order is preserved both between and inside the groups.
   *
   * <p>{@code hosts} must not be empty: without a host there is nothing to group by, and returning
   * no group would silently drop segments. The caller plans one task per segment instead.
   */
  public static List<Group> byHost(List<Segment> segments, List<String> hosts, int slotsPerHost) {
    return byHost(segments, hosts, slotsPerHost, Collections.emptyMap());
  }

  /**
   * Groups like {@link #byHost(List, List, int)}, but splits each host's segments by the bytes they
   * hold instead of by count: a host's segments become {@code min(slots, segments)} contiguous
   * chunks of roughly equal bytes, so a segment that holds far more data than its neighbours does
   * not land alone in one task while the rest of the host's slots finish early.
   *
   * <p>This is the placement rule the cache budget already implies: a host can keep a bounded
   * working set, so the chunk boundaries should follow the bytes that working set charges, not the
   * number of segments. A segment with no known size counts as one unit, which keeps the split sane
   * when the native metadata does not report a size.
   */
  public static List<Group> byHost(
      List<Segment> segments,
      List<String> hosts,
      int slotsPerHost,
      Map<UUID, Long> bytesOfSegment) {
    if (hosts == null || hosts.isEmpty()) {
      throw new IllegalArgumentException(
          "Grouping FTS segments needs at least one executor host to group them by");
    }
    Map<String, List<Segment>> segmentsByHost = new LinkedHashMap<>();
    for (Segment segment : segments) {
      String host = SegmentAffinity.preferredHost(segment.uuid().toString(), hosts)[0];
      segmentsByHost.computeIfAbsent(host, key -> new ArrayList<>()).add(segment);
    }
    int slots = Math.max(1, slotsPerHost);
    List<Group> groups = new ArrayList<>();
    for (Map.Entry<String, List<Segment>> entry : segmentsByHost.entrySet()) {
      groups.addAll(chunks(entry.getKey(), entry.getValue(), slots, bytesOfSegment));
    }
    return groups;
  }

  /**
   * Splits one host's ordered segments into {@code min(slots, segments)} contiguous chunks whose
   * byte weights are as even as the segment order allows. Every chunk takes at least one segment,
   * and the split never reorders segments: the plan order is the index's order.
   */
  private static List<Group> chunks(
      String host, List<Segment> hostSegments, int slots, Map<UUID, Long> bytesOfSegment) {
    int size = hostSegments.size();
    int count = Math.min(slots, size);
    long[] weight = new long[size];
    long total = 0L;
    for (int i = 0; i < size; i++) {
      long bytes = bytesOfSegment.getOrDefault(hostSegments.get(i).uuid(), 0L);
      // An unknown size still costs one unit, so no chunk can be starved of a segment.
      weight[i] = Math.max(1L, bytes);
      total += weight[i];
    }

    List<Group> groups = new ArrayList<>(count);
    int from = 0;
    long consumed = 0L;
    for (int chunk = 0; chunk < count; chunk++) {
      int remainingChunks = count - chunk;
      int maxEnd = size - (remainingChunks - 1);
      long target = (total - consumed) / remainingChunks;
      long chunkWeight = 0L;
      int end = from;
      while (end < maxEnd) {
        long next = weight[end];
        boolean first = end == from;
        if (!first && chunkWeight + next > target) {
          break;
        }
        chunkWeight += next;
        end++;
        if (chunkWeight >= target) {
          break;
        }
      }
      List<UUID> uuids = new ArrayList<>(end - from);
      Set<Integer> fragments = new LinkedHashSet<>();
      for (Segment segment : hostSegments.subList(from, end)) {
        uuids.add(segment.uuid());
        fragments.addAll(segment.fragmentIds());
      }
      groups.add(new Group(host, uuids, new ArrayList<>(fragments)));
      consumed += chunkWeight;
      from = end;
    }
    return groups;
  }
}

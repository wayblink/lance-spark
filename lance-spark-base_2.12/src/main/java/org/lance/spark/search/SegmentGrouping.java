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

import org.apache.spark.sql.execution.datasources.v2.LanceSearchExecutor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Groups index segments within the executor that owns their cache affinity. Each executor receives
 * at most its reported task-slot capacity in non-empty, contiguous chunks. Native search still
 * returns a local top-C per chunk; grouping never drops or duplicates segments or changes
 * ownership. Actual task placement and concurrency remain subject to Spark scheduling.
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

  /** One task: a contiguous chunk of one executor's segments, and the fragments they cover. */
  public static final class Group {
    private final LanceSearchExecutor executor;
    private final List<UUID> segmentUuids;
    private final List<Integer> fragmentIds;

    Group(LanceSearchExecutor executor, List<UUID> segmentUuids, List<Integer> fragmentIds) {
      this.executor = executor;
      this.segmentUuids = segmentUuids;
      this.fragmentIds = fragmentIds;
    }

    /** The executor this task prefers. */
    public LanceSearchExecutor executor() {
      return executor;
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

  /** Groups segments within their cache-owning executors, using each executor's task slots. */
  public static List<Group> byExecutor(
      List<Segment> segments, List<LanceSearchExecutor> executors) {
    return byExecutor(segments, executors, Collections.emptyMap());
  }

  /** As above, with contiguous chunks balanced by known segment bytes (unknown sizes weigh one). */
  public static List<Group> byExecutor(
      List<Segment> segments, List<LanceSearchExecutor> executors, Map<UUID, Long> bytesOfSegment) {
    if (executors == null || executors.isEmpty()) {
      throw new IllegalArgumentException("Grouping segments needs at least one executor");
    }
    Map<LanceSearchExecutor, List<Segment>> segmentsByExecutor = new LinkedHashMap<>();
    for (Segment segment : segments) {
      LanceSearchExecutor executor =
          SegmentAffinity.executorFor(segment.uuid().toString(), executors);
      segmentsByExecutor.computeIfAbsent(executor, key -> new ArrayList<>()).add(segment);
    }
    List<Group> groups = new ArrayList<>();
    for (Map.Entry<LanceSearchExecutor, List<Segment>> entry : segmentsByExecutor.entrySet()) {
      groups.addAll(
          chunks(entry.getKey(), entry.getValue(), entry.getKey().taskSlots(), bytesOfSegment));
    }
    return groups;
  }

  /**
   * Splits one executor's ordered segments into {@code min(slots, segments)} contiguous chunks
   * whose byte weights are as even as the segment order allows. Every chunk takes at least one
   * segment, and the split never reorders segments: the plan order is the index's order.
   */
  private static List<Group> chunks(
      LanceSearchExecutor executor,
      List<Segment> executorSegments,
      int slots,
      Map<UUID, Long> bytesOfSegment) {
    int size = executorSegments.size();
    int count = Math.min(slots, size);
    long[] weight = new long[size];
    long total = 0L;
    for (int i = 0; i < size; i++) {
      long bytes = bytesOfSegment.getOrDefault(executorSegments.get(i).uuid(), 0L);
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
      for (Segment segment : executorSegments.subList(from, end)) {
        uuids.add(segment.uuid());
        fragments.addAll(segment.fragmentIds());
      }
      groups.add(new Group(executor, uuids, new ArrayList<>(fragments)));
      consumed += chunkWeight;
      from = end;
    }
    return groups;
  }
}

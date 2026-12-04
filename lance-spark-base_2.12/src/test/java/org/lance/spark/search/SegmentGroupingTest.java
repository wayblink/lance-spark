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
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Grouping is a pure planning function: it must partition the segment list by the executor each
 * segment already prefers, split each executor's segments into one balanced chunk per slot, keep
 * the plan order inside an executor, and never lose or duplicate a segment.
 */
class SegmentGroupingTest {

  @Test
  void sharedHostExecutorsMustHaveSeparateGroupingBudgets() {
    List<LanceSearchExecutor> executors =
        Arrays.asList(
            new LanceSearchExecutor("1", "shared-host", 1),
            new LanceSearchExecutor("2", "shared-host", 3));
    List<SegmentGrouping.Group> groups = SegmentGrouping.byExecutor(segments(100), executors);
    Map<String, Integer> counts = new LinkedHashMap<>();
    for (SegmentGrouping.Group group : groups) {
      counts.merge(group.executor().executorId(), 1, Integer::sum);
    }
    assertEquals(Integer.valueOf(1), counts.get("1"));
    assertEquals(Integer.valueOf(3), counts.get("2"));
    assertEquals(4, groups.size());
  }

  private static List<LanceSearchExecutor> executors(int slots) {
    return Arrays.asList(
        new LanceSearchExecutor("1", "shared-host", slots),
        new LanceSearchExecutor("2", "shared-host", slots),
        new LanceSearchExecutor("3", "other-host", slots));
  }

  @Test
  void everySegmentLandsInExactlyOneGroupOfItsPreferredExecutor() {
    List<SegmentGrouping.Segment> segments = segments(100);
    List<SegmentGrouping.Group> groups = SegmentGrouping.byExecutor(segments, executors(4));

    List<UUID> planned = new ArrayList<>();
    for (SegmentGrouping.Group group : groups) {
      for (UUID uuid : group.segmentUuids()) {
        String expected = SegmentAffinity.preferredExecutor(uuid.toString(), executors(4))[0];
        assertEquals(
            expected,
            group.executor().preferredLocation(),
            "a group only holds segments that prefer its executor");
        planned.add(uuid);
      }
    }
    assertEquals(uuids(segments).size(), planned.size(), "no segment may be planned twice");
    assertEquals(
        new LinkedHashSet<>(uuids(segments)),
        new LinkedHashSet<>(planned),
        "grouping must keep every segment");
    assertTrue(
        groups.size() > executors(4).size(), "four slots per executor must split the segments");
  }

  @Test
  void oneChunkPerSlotUpToTheSegmentsOfTheExecutor() {
    List<SegmentGrouping.Segment> segments = segments(100);
    Map<String, Integer> segmentsPerExecutor = new LinkedHashMap<>();
    for (SegmentGrouping.Segment segment : segments) {
      String executor =
          SegmentAffinity.preferredExecutor(segment.uuid().toString(), executors(4))[0];
      segmentsPerExecutor.merge(executor, 1, Integer::sum);
    }

    int slots = 4;
    List<SegmentGrouping.Group> groups = SegmentGrouping.byExecutor(segments, executors(slots));
    Map<String, Integer> tasksPerExecutor = new LinkedHashMap<>();
    for (SegmentGrouping.Group group : groups) {
      tasksPerExecutor.merge(group.executor().preferredLocation(), 1, Integer::sum);
    }
    assertEquals(
        segmentsPerExecutor.keySet(),
        tasksPerExecutor.keySet(),
        "one executor must not lose its tasks");
    int expected = 0;
    for (Map.Entry<String, Integer> entry : segmentsPerExecutor.entrySet()) {
      int segmentsOnExecutor = entry.getValue();
      int tasks = tasksPerExecutor.get(entry.getKey());
      assertEquals(
          Math.min(slots, segmentsOnExecutor),
          tasks,
          "an executor gets one task per slot, capped by its segments");
      expected += tasks;
    }
    assertEquals(expected, groups.size(), "the task count is the sum over the executors");
  }

  @Test
  void aExecutorSplitsItsSegmentsIntoBalancedContiguousChunks() {
    List<SegmentGrouping.Segment> segments = segments(31);
    int slots = 4;
    for (SegmentGrouping.Group group : SegmentGrouping.byExecutor(segments, executors(slots))) {
      int onExecutor = 0;
      for (SegmentGrouping.Segment segment : segments) {
        if (SegmentAffinity.preferredExecutor(segment.uuid().toString(), executors(4))[0].equals(
            group.executor().preferredLocation())) {
          onExecutor++;
        }
      }
      int tasks = Math.min(slots, onExecutor);
      assertTrue(
          group.segmentUuids().size() >= onExecutor / tasks
              && group.segmentUuids().size() <= (onExecutor + tasks - 1) / tasks,
          "chunks of "
              + group.executor().preferredLocation()
              + " hold "
              + onExecutor
              + " segments in "
              + tasks
              + " tasks");
    }
  }

  /**
   * Segment bytes, not segment count, decide the chunk boundaries: an executor with one large
   * segment and several small ones must not give one slot the large segment alone while the others
   * split the rest. Count balancing would produce four and four here.
   */
  @Test
  void chunksAreBalancedByBytesRatherThanSegmentCount() {
    List<SegmentGrouping.Segment> segments = segments(8);
    List<LanceSearchExecutor> oneExecutor =
        Collections.singletonList(new LanceSearchExecutor("1", "executor-a", 2));
    Map<UUID, Long> bytes = new LinkedHashMap<>();
    bytes.put(segments.get(0).uuid(), 8L);
    for (int i = 1; i < segments.size(); i++) {
      bytes.put(segments.get(i).uuid(), 1L);
    }

    List<SegmentGrouping.Group> groups = SegmentGrouping.byExecutor(segments, oneExecutor, bytes);

    assertEquals(2, groups.size(), "two slots mean two tasks");
    assertEquals(1, groups.get(0).segmentUuids().size(), "the large segment gets its own task");
    assertEquals(7, groups.get(1).segmentUuids().size(), "the small segments share the other task");
    long first = bytes.get(groups.get(0).segmentUuids().get(0));
    long second = 0L;
    for (UUID uuid : groups.get(1).segmentUuids()) {
      second += bytes.get(uuid);
    }
    assertEquals(8L, first);
    assertEquals(7L, second, "the byte split must be even, not the segment split");
  }

  @Test
  void theChunksOfAExecutorKeepTheSegmentOrderOfThePlan() {
    List<SegmentGrouping.Segment> segments = segments(100);
    Map<String, List<UUID>> expected = new LinkedHashMap<>();
    for (SegmentGrouping.Segment segment : segments) {
      expected
          .computeIfAbsent(
              SegmentAffinity.preferredExecutor(segment.uuid().toString(), executors(4))[0],
              executor -> new ArrayList<>())
          .add(segment.uuid());
    }
    Map<String, List<UUID>> planned = new LinkedHashMap<>();
    for (SegmentGrouping.Group group : SegmentGrouping.byExecutor(segments, executors(4))) {
      planned
          .computeIfAbsent(group.executor().preferredLocation(), executor -> new ArrayList<>())
          .addAll(group.segmentUuids());
    }
    assertEquals(
        expected, planned, "concatenating an executor's chunks must restore its plan order");
  }

  @Test
  void aChunkCoversEachFragmentOnce() {
    List<SegmentGrouping.Segment> segments = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      // Two segments per fragment so a chunk has to de-duplicate the union.
      segments.add(
          new SegmentGrouping.Segment(
              UUID.nameUUIDFromBytes(("segment-" + i).getBytes(StandardCharsets.UTF_8)),
              Arrays.asList(i, i + 1)));
    }
    Set<UUID> seen = new LinkedHashSet<>();
    for (SegmentGrouping.Group group : SegmentGrouping.byExecutor(segments, executors(4))) {
      Set<Integer> expected = new LinkedHashSet<>();
      for (SegmentGrouping.Segment segment : segments) {
        if (group.segmentUuids().contains(segment.uuid())) {
          expected.addAll(segment.fragmentIds());
        }
      }
      assertEquals(
          new ArrayList<>(expected),
          group.fragmentIds(),
          group.executor().preferredLocation() + " fragments");
      assertEquals(
          new LinkedHashSet<>(group.fragmentIds()).size(),
          group.fragmentIds().size(),
          "a group lists each fragment once");
      for (UUID uuid : group.segmentUuids()) {
        assertTrue(seen.add(uuid), "segment " + uuid + " must be planned once");
      }
    }
    assertEquals(segments.size(), seen.size(), "no segment may be dropped");
  }

  @Test
  void theSameSegmentsAndExecutorsAlwaysGroupTheSameWay() {
    List<SegmentGrouping.Segment> segments = segments(50);
    List<SegmentGrouping.Group> first = SegmentGrouping.byExecutor(segments, executors(4));
    List<SegmentGrouping.Group> second = SegmentGrouping.byExecutor(segments(50), executors(4));
    assertEquals(first.size(), second.size());
    for (int i = 0; i < first.size(); i++) {
      assertEquals(first.get(i).executor(), second.get(i).executor(), "group " + i);
      assertEquals(first.get(i).segmentUuids(), second.get(i).segmentUuids(), "group " + i);
    }
  }

  @Test
  void aSingleSlotGivesEachExecutorExactlyOneTask() {
    List<SegmentGrouping.Segment> segments = segments(7);
    List<SegmentGrouping.Group> groups =
        SegmentGrouping.byExecutor(
            segments, Collections.singletonList(new LanceSearchExecutor("1", "only-host", 1)));
    assertEquals(1, groups.size(), "one executor and one slot means one task");
    assertEquals("executor_only-host_1", groups.get(0).executor().preferredLocation());
    assertEquals(uuids(segments), groups.get(0).segmentUuids());
    assertFalse(groups.get(0).segmentUuids().isEmpty());
  }

  @Test
  void anExecutorWithFewerSegmentsThanSlotsGetsNoEmptyTask() {
    List<SegmentGrouping.Segment> segments = segments(2);
    List<SegmentGrouping.Group> groups =
        SegmentGrouping.byExecutor(
            segments, Collections.singletonList(new LanceSearchExecutor("1", "only-host", 4)));
    assertEquals(2, groups.size(), "two segments cannot fill four tasks");
    for (SegmentGrouping.Group group : groups) {
      assertEquals(1, group.segmentUuids().size());
    }
  }

  @Test
  void groupingRefusesToDropSegmentsWithoutAnExecutor() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SegmentGrouping.byExecutor(segments(3), Collections.emptyList()),
        "without an executor the planner must fall back instead of returning no group");
  }

  /** Segments whose UUIDs and fragments are stable across calls. */
  private static List<SegmentGrouping.Segment> segments(int count) {
    List<SegmentGrouping.Segment> segments = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      segments.add(
          new SegmentGrouping.Segment(
              UUID.nameUUIDFromBytes(("segment-" + i).getBytes(StandardCharsets.UTF_8)),
              Collections.singletonList(i)));
    }
    return segments;
  }

  private static List<UUID> uuids(List<SegmentGrouping.Segment> segments) {
    List<UUID> uuids = new ArrayList<>(segments.size());
    for (SegmentGrouping.Segment segment : segments) {
      uuids.add(segment.uuid());
    }
    return uuids;
  }
}

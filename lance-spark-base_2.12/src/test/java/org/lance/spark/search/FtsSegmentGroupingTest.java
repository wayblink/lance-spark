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
 * Grouping is a pure planning function: it must partition the segment list by the host each segment
 * already prefers, keep the plan order inside a group, and never lose or duplicate a segment.
 */
class FtsSegmentGroupingTest {

  private static final List<String> HOSTS = Arrays.asList("host-a", "host-b", "host-c");

  @Test
  void everySegmentLandsInExactlyOneGroupOfItsPreferredHost() {
    List<FtsSegmentGrouping.Segment> segments = segments(100);
    List<FtsSegmentGrouping.Group> groups = FtsSegmentGrouping.byHost(segments, HOSTS);

    List<UUID> planned = new ArrayList<>();
    for (FtsSegmentGrouping.Group group : groups) {
      for (UUID uuid : group.segmentUuids()) {
        String expected = SegmentAffinity.preferredHost(uuid.toString(), HOSTS)[0];
        assertEquals(expected, group.host(), "a group only holds segments that prefer its host");
        planned.add(uuid);
      }
    }
    assertEquals(uuids(segments).size(), planned.size(), "no segment may be planned twice");
    assertEquals(
        new LinkedHashSet<>(uuids(segments)),
        new LinkedHashSet<>(planned),
        "grouping must keep every segment");
    assertTrue(groups.size() > 1, "three hosts must receive segments from a hundred segments");
  }

  @Test
  void oneGroupPerHostThatOwnsASegment() {
    List<FtsSegmentGrouping.Segment> segments = segments(100);
    Set<String> expectedHosts = new LinkedHashSet<>();
    for (FtsSegmentGrouping.Segment segment : segments) {
      expectedHosts.add(SegmentAffinity.preferredHost(segment.uuid().toString(), HOSTS)[0]);
    }
    List<FtsSegmentGrouping.Group> groups = FtsSegmentGrouping.byHost(segments, HOSTS);
    assertEquals(expectedHosts.size(), groups.size(), "one task per host that owns a segment");
  }

  @Test
  void aGroupKeepsTheSegmentOrderOfThePlan() {
    List<FtsSegmentGrouping.Segment> segments = segments(100);
    Map<String, List<UUID>> expected = new LinkedHashMap<>();
    for (FtsSegmentGrouping.Segment segment : segments) {
      expected
          .computeIfAbsent(
              SegmentAffinity.preferredHost(segment.uuid().toString(), HOSTS)[0],
              host -> new ArrayList<>())
          .add(segment.uuid());
    }
    for (FtsSegmentGrouping.Group group : FtsSegmentGrouping.byHost(segments, HOSTS)) {
      assertEquals(
          expected.get(group.host()), group.segmentUuids(), "order inside " + group.host());
    }
  }

  @Test
  void aGroupCoversEachFragmentOnce() {
    List<FtsSegmentGrouping.Segment> segments = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      // Two segments per fragment so a group has to de-duplicate the union.
      segments.add(
          new FtsSegmentGrouping.Segment(
              UUID.nameUUIDFromBytes(("segment-" + i).getBytes(StandardCharsets.UTF_8)),
              Arrays.asList(i, i + 1)));
    }
    for (FtsSegmentGrouping.Group group : FtsSegmentGrouping.byHost(segments, HOSTS)) {
      Set<Integer> expected = new LinkedHashSet<>();
      for (UUID uuid : group.segmentUuids()) {
        for (FtsSegmentGrouping.Segment segment : segments) {
          if (segment.uuid().equals(uuid)) {
            expected.addAll(segment.fragmentIds());
          }
        }
      }
      assertEquals(new ArrayList<>(expected), group.fragmentIds(), group.host() + " fragments");
      assertEquals(
          new LinkedHashSet<>(group.fragmentIds()).size(),
          group.fragmentIds().size(),
          "a group lists each fragment once");
    }
  }

  @Test
  void theSameSegmentsAndHostsAlwaysGroupTheSameWay() {
    List<FtsSegmentGrouping.Segment> segments = segments(50);
    List<FtsSegmentGrouping.Group> first = FtsSegmentGrouping.byHost(segments, HOSTS);
    List<FtsSegmentGrouping.Group> second = FtsSegmentGrouping.byHost(segments(50), HOSTS);
    assertEquals(first.size(), second.size());
    for (int i = 0; i < first.size(); i++) {
      assertEquals(first.get(i).host(), second.get(i).host(), "group " + i);
      assertEquals(first.get(i).segmentUuids(), second.get(i).segmentUuids(), "group " + i);
    }
  }

  @Test
  void aSingleHostOwnsEverySegment() {
    List<FtsSegmentGrouping.Segment> segments = segments(7);
    List<FtsSegmentGrouping.Group> groups =
        FtsSegmentGrouping.byHost(segments, Collections.singletonList("only-host"));
    assertEquals(1, groups.size(), "one host means one task");
    assertEquals("only-host", groups.get(0).host());
    assertEquals(uuids(segments), groups.get(0).segmentUuids());
    assertFalse(groups.get(0).segmentUuids().isEmpty());
  }

  @Test
  void groupingRefusesToDropSegmentsWithoutAHost() {
    assertThrows(
        IllegalArgumentException.class,
        () -> FtsSegmentGrouping.byHost(segments(3), Collections.emptyList()),
        "without a host the planner must fall back instead of returning no group");
  }

  /** Segments whose UUIDs and fragments are stable across calls. */
  private static List<FtsSegmentGrouping.Segment> segments(int count) {
    List<FtsSegmentGrouping.Segment> segments = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      segments.add(
          new FtsSegmentGrouping.Segment(
              UUID.nameUUIDFromBytes(("segment-" + i).getBytes(StandardCharsets.UTF_8)),
              Collections.singletonList(i)));
    }
    return segments;
  }

  private static List<UUID> uuids(List<FtsSegmentGrouping.Segment> segments) {
    List<UUID> uuids = new ArrayList<>(segments.size());
    for (FtsSegmentGrouping.Segment segment : segments) {
      uuids.add(segment.uuid());
    }
    return uuids;
  }
}

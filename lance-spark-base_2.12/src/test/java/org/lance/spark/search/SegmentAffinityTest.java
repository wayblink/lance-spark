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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SegmentAffinityTest {

  @Test
  void theSameUnitAndHostListAlwaysPickTheSameHost() {
    List<String> hosts = Arrays.asList("host-a", "host-b", "host-c");
    String first = SegmentAffinity.preferredHost("2a3c5e6f-segment", hosts)[0];
    for (int i = 0; i < 100; i++) {
      assertEquals(
          first,
          SegmentAffinity.preferredHost("2a3c5e6f-segment", hosts)[0],
          "the mapping is pure and stable across calls");
    }
  }

  @Test
  void differentUnitsSpreadOverTheHosts() {
    List<String> hosts = Arrays.asList("host-a", "host-b", "host-c");
    Set<String> picked = new HashSet<>();
    for (int i = 0; i < 100; i++) {
      picked.add(SegmentAffinity.preferredHost("segment-" + i, hosts)[0]);
    }
    assertTrue(picked.size() > 1, "pinning must not send every segment to one host");
    assertTrue(hosts.containsAll(picked), "a unit only prefers a host that runs an executor");
  }

  @Test
  void theDriverHostIsNotAnExecutorHost() {
    assertEquals(
        Arrays.asList("host-a", "host-b"),
        SegmentAffinity.hostsFor(
            Arrays.asList("host-a", "svc.ns.svc", "host-b", "svc.ns.svc"), "svc.ns.svc"),
        "a unit pinned to the driver host can never run where it was planned");
    assertEquals(
        Collections.emptyList(),
        SegmentAffinity.hostsFor(Collections.singletonList("svc.ns.svc"), "svc.ns.svc"),
        "without executors nothing is preferred rather than everything pinned to the driver");
  }

  @Test
  void aUnitPrefersExactlyOneHost() {
    assertEquals(
        1, SegmentAffinity.preferredHost("segment", Arrays.asList("host-a", "host-b")).length);
  }

  @Test
  void nothingIsPreferredWithoutAHostList() {
    assertEquals(0, SegmentAffinity.preferredHost("segment", Collections.emptyList()).length);
    assertEquals(0, SegmentAffinity.preferredHost(null, Arrays.asList("host-a")).length);
  }
}

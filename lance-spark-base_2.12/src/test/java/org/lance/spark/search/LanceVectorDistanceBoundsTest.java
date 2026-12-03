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

import org.lance.ipc.Query;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The distance-bound bridge must either write the bounds into the Lance query or refuse loudly.
 *
 * <p>The getters are read reflectively so this suite compiles against a binding that predates the
 * optional bound API; the positive branch then starts running by itself when the pin is upgraded.
 */
public class LanceVectorDistanceBoundsTest {

  private static final Method LOWER_SETTER = setter("setLowerBound");
  private static final Method UPPER_SETTER = setter("setUpperBound");

  private static Method setter(String name) {
    try {
      return Query.Builder.class.getMethod(name, Float.class);
    } catch (NoSuchMethodException e) {
      return null;
    }
  }

  private static Query.Builder newBuilder() {
    return new Query.Builder().setColumn("vector").setKey(new float[] {0f, 0f, 0f, 0f}).setK(3);
  }

  private static Optional<?> boundsOf(Query query, String getter) throws Exception {
    return (Optional<?>) Query.class.getMethod(getter).invoke(query);
  }

  @Test
  void availabilityTracksTheBindingAndNeverGuesses() {
    assertEquals(
        LOWER_SETTER != null && UPPER_SETTER != null,
        LanceVectorDistanceBounds.available(),
        "availability must come from the binding, not from configuration");
  }

  @Test
  void absentBoundsAreANoOpOnEveryBinding() {
    Query.Builder builder = newBuilder();
    LanceVectorDistanceBounds.apply(builder, null, null);
    assertEquals(3, builder.build().getK());
  }

  @Test
  void requestedBoundsReachTheQueryOrFailLoudly() throws Exception {
    Query.Builder builder = newBuilder();
    if (!LanceVectorDistanceBounds.available()) {
      UnsupportedOperationException error =
          assertThrows(
              UnsupportedOperationException.class,
              () -> LanceVectorDistanceBounds.apply(builder, 1f, 25f));
      assertTrue(error.getMessage().contains("lower_bound/upper_bound"), error.getMessage());
      assertTrue(error.getMessage().contains("executor"), error.getMessage());
      return;
    }

    LanceVectorDistanceBounds.apply(builder, 1f, 25f);
    Query bounded = builder.build();
    assertEquals(Optional.of(1f), boundsOf(bounded, "getLowerBound"));
    assertEquals(Optional.of(25f), boundsOf(bounded, "getUpperBound"));

    // One-sided bounds stay one-sided: the other side must not inherit a value.
    Query.Builder lowerBuilder = newBuilder();
    LanceVectorDistanceBounds.apply(lowerBuilder, 4f, null);
    Query lowerOnly = lowerBuilder.build();
    assertEquals(4f, (Float) boundsOf(lowerOnly, "getLowerBound").get(), 1e-6f);
    assertEquals(Optional.empty(), boundsOf(lowerOnly, "getUpperBound"));

    Query.Builder upperBuilder = newBuilder();
    LanceVectorDistanceBounds.apply(upperBuilder, null, 9f);
    Query upperOnly = upperBuilder.build();
    assertEquals(Optional.empty(), boundsOf(upperOnly, "getLowerBound"));
    assertEquals(9f, (Float) boundsOf(upperOnly, "getUpperBound").get(), 1e-6f);
  }
}

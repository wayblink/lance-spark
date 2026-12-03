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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * Bridges the additive distance-bound API while older, paired Lance bindings remain usable.
 *
 * <p>API discovery does not validate a native library. New bindings must ship with their matching,
 * runtime-tested JNI library; the connector never assembles mixed Java/native artifacts.
 */
public final class LanceVectorDistanceBounds {
  private static final Method LOWER = setter("setLowerBound");
  private static final Method UPPER = setter("setUpperBound");

  private LanceVectorDistanceBounds() {}

  /** Whether this JVM's Lance binding exposes both optional distance-bound setters. */
  public static boolean available() {
    return LOWER != null && UPPER != null;
  }

  private static Method setter(String name) {
    try {
      return Query.Builder.class.getMethod(name, Float.class);
    } catch (NoSuchMethodException e) {
      return null;
    }
  }

  /** Applies requested bounds, failing rather than ignoring them on an incompatible executor. */
  static void apply(Query.Builder builder, Float lower, Float upper) {
    if (lower == null && upper == null) {
      return;
    }
    if (!available()) {
      throw new UnsupportedOperationException(
          "This executor's Lance binding cannot apply lower_bound/upper_bound. "
              + "Use a matching Java/JNI artifact supporting distance bounds on every executor.");
    }
    if (lower != null) {
      invoke(LOWER, builder, lower);
    }
    if (upper != null) {
      invoke(UPPER, builder, upper);
    }
  }

  private static void invoke(Method method, Query.Builder builder, Float value) {
    try {
      method.invoke(builder, value);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException("Cannot access the Lance distance-bound API", e);
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IllegalStateException("The Lance distance-bound setter failed", cause);
    }
  }
}

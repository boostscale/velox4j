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
package org.boostscale.velox4j;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.base.Preconditions;

import org.boostscale.velox4j.config.Config;
import org.boostscale.velox4j.config.GlobalConfig;
import org.boostscale.velox4j.exception.VeloxException;
import org.boostscale.velox4j.jni.JniApi;
import org.boostscale.velox4j.jni.JniLibLoader;
import org.boostscale.velox4j.jni.JniWorkspace;
import org.boostscale.velox4j.memory.AllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.serializable.ISerializableRegistry;
import org.boostscale.velox4j.session.Session;
import org.boostscale.velox4j.variant.VariantRegistry;

public class Velox4j {
  private static final AtomicBoolean initialized = new AtomicBoolean(false);
  private static final Map<String, String> globalConfMap = new LinkedHashMap<>();

  /**
   * Configures Velox4J with a key-value pair. The available keys, with their types, defaults and
   * docs, are the knobs of {@code src/main/knobs/global.knobs.toml}.
   *
   * <p>The method should only be called before {@link #initialize()}, with one exception: setting a
   * key again to the value it already has does nothing.
   *
   * @throws IllegalArgumentException if the key is unknown or the value is invalid for it
   * @throws VeloxException if Velox4J was already initialized and the value differs from the one
   *     set before
   */
  public static void configure(String key, String value) {
    Preconditions.checkNotNull(key, "Key cannot be null");
    Preconditions.checkNotNull(value, String.format("Value of key %s cannot be null", key));
    GlobalConfig.parse(Collections.singletonMap(key, value));
    synchronized (globalConfMap) {
      if (globalConfMap.containsKey(key)) {
        final String oldValue = Preconditions.checkNotNull(globalConfMap.get(key));
        if (Objects.equals(oldValue, value)) {
          // The configure call actually does nothing. Ignore.
          return;
        }
      }
      // If Velox4J was already initialized, throw.
      if (initialized.get()) {
        throw new VeloxException(
            "Could not change configuration after Velox4J was already initialized");
      }
      // Apply the configuration change.
      globalConfMap.put(key, value);
    }
  }

  /**
   * Configures Velox4J with a knob of {@link GlobalConfig} and a value for it, as {@link
   * #configure(String, String)} does with their string forms.
   *
   * @throws VeloxException if Velox4J was already initialized and the value differs from the one
   *     set before
   */
  public static <T> void configure(GlobalConfig.Entry<T> entry, T value) {
    Preconditions.checkNotNull(value, String.format("Value of key %s cannot be null", entry.key()));
    configure(entry.key(), entry.format(value));
  }

  /**
   * Initializes Velox4J. Should be called once and only once before any Velox4J functionalities are
   * actually invoked.
   */
  public static void initialize() {
    if (!initialized.compareAndSet(false, true)) {
      throw new VeloxException("Velox4J has already been initialized");
    }
    initialize0();
  }

  /**
   * Creates a memory manager instance with a given {@link AllocationListener}. The listener will
   * listen on all the native memory allocations.
   *
   * @throws VeloxException if Velox4J is not initialized
   */
  public static MemoryManager newMemoryManager(AllocationListener listener) {
    checkInitialized();
    return JniApi.createMemoryManager(listener);
  }

  /**
   * Creates a new Velox4J session.
   *
   * @throws VeloxException if Velox4J is not initialized
   */
  public static Session newSession(MemoryManager memoryManager) {
    checkInitialized();
    return JniApi.createSession(memoryManager);
  }

  // Throws a clear error, because without it the call fails on a native method whose library is
  // not loaded yet.
  private static void checkInitialized() {
    if (!initialized.get()) {
      throw new VeloxException("Velox4J is not initialized: call Velox4j.initialize() first");
    }
  }

  private static void initialize0() {
    synchronized (globalConfMap) {
      final Config globalConf = Config.create(globalConfMap);
      JniLibLoader.loadAll(JniWorkspace.getDefault().getSubDir("lib"));
      VariantRegistry.registerAll();
      ISerializableRegistry.registerAll();
      JniApi.initialize(globalConf);
    }
  }
}

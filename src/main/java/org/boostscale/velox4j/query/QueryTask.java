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
package org.boostscale.velox4j.query;

import org.boostscale.velox4j.connector.ConnectorSplit;
import org.boostscale.velox4j.data.RowVector;
import org.boostscale.velox4j.iterator.ExportIterator;
import org.boostscale.velox4j.jni.JniApi;

/**
 * An export-iterator implementation that is backed by a Velox task that runs in serial execution
 * mode.
 */
public class QueryTask implements ExportIterator {
  private final JniApi jniApi;
  private final long id;

  public QueryTask(JniApi jniApi, long id) {
    this.jniApi = jniApi;
    this.id = id;
  }

  @Override
  public State advance() {
    return JniApi.exportIteratorAdvance(this);
  }

  @Override
  public void waitFor() {
    JniApi.exportIteratorWait(this);
  }

  @Override
  public RowVector get() {
    return jniApi.exportIteratorGet(this);
  }

  @Override
  public long id() {
    return id;
  }

  public void addSplit(String planNodeId, ConnectorSplit split) {
    JniApi.queryTaskAddSplit(this, planNodeId, -1, split);
  }

  public void noMoreSplits(String planNodeId) {
    JniApi.queryTaskNoMoreSplits(this, planNodeId);
  }

  /**
   * Returns the task's statistics as Velox's JSON, which holds the statistics of each plan node
   * under {@code planStats}: {@code {"planStats": [{"planNodeId": ..., "outputRows": ...}, ...]}}.
   */
  public String collectStats() {
    return JniApi.queryTaskCollectStats(this);
  }
}

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.lance.source;

import org.apache.flink.api.connector.source.SourceSplit;

import java.util.Objects;

/**
 * A Source V2 split representing a single Lance Fragment to be read.
 *
 * <p>The {@link #splitId()} is stable across restarts, derived from the Lance fragment ID
 * which is immutable under MVCC semantics.
 */
public class LanceSplitV2 implements SourceSplit {

    private final int fragmentId;
    private final String datasetPath;
    private final long rowCount;

    /**
     * Creates a new LanceSplitV2.
     *
     * @param fragmentId  Lance fragment ID (stable across restarts)
     * @param datasetPath path to the Lance dataset
     * @param rowCount    estimated number of rows in this fragment
     */
    public LanceSplitV2(int fragmentId, String datasetPath, long rowCount) {
        this.fragmentId = fragmentId;
        this.datasetPath = datasetPath;
        this.rowCount = rowCount;
    }

    @Override
    public String splitId() {
        return "fragment-" + fragmentId;
    }

    public int getFragmentId() {
        return fragmentId;
    }

    public String getDatasetPath() {
        return datasetPath;
    }

    public long getRowCount() {
        return rowCount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LanceSplitV2)) {
            return false;
        }
        LanceSplitV2 that = (LanceSplitV2) o;
        return fragmentId == that.fragmentId && Objects.equals(datasetPath, that.datasetPath);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fragmentId, datasetPath);
    }

    @Override
    public String toString() {
        return "LanceSplitV2{fragmentId=" + fragmentId
                + ", datasetPath='" + datasetPath + '\''
                + ", rowCount=" + rowCount + '}';
    }
}

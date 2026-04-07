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

package org.apache.flink.connector.lance.sink;

import com.lancedb.lance.FragmentMetadata;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Committable produced by {@link LanceSinkWriter} and consumed by {@link LanceCommitter}.
 *
 * <p>Represents one or more Lance fragments that have been pre-written (Phase 1 of 2PC)
 * but not yet committed to the dataset manifest. The committer calls
 * {@code FragmentOperation.Append.commit()} to make them durable and visible (Phase 2).
 *
 * <p>Instances are serialized by {@link LanceCommittableSerializer} for checkpoint storage.
 */
public class LanceCommittable {

    private final String datasetPath;
    private final List<FragmentMetadata> fragments;

    public LanceCommittable(String datasetPath, List<FragmentMetadata> fragments) {
        this.datasetPath = Objects.requireNonNull(datasetPath, "datasetPath");
        Objects.requireNonNull(fragments, "fragments");
        this.fragments = Collections.unmodifiableList(fragments);
    }

    public String getDatasetPath() {
        return datasetPath;
    }

    public List<FragmentMetadata> getFragments() {
        return fragments;
    }

    @Override
    public String toString() {
        return "LanceCommittable{datasetPath='" + datasetPath + "', fragments=" + fragments.size() + "}";
    }
}

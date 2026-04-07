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
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Committable produced by {@link LanceSinkWriter} and consumed by {@link LanceCommitter}.
 *
 * <p>Represents one or more Lance fragments that have been pre-written (Phase 1 of 2PC)
 * but not yet committed to the dataset manifest. The committer calls either:
 * <ul>
 *   <li>{@code FragmentOperation.Overwrite.commit()} if the dataset does not yet exist, or
 *   <li>{@code FragmentOperation.Append.commit()} if the dataset already exists.
 * </ul>
 *
 * <p>{@link #schemaJson} carries the Arrow schema so the committer can create a new
 * dataset manifest via {@code Overwrite} on first commit.
 *
 * <p>Instances are serialized by {@link LanceCommittableSerializer} for checkpoint storage.
 */
public class LanceCommittable {

    private final String datasetPath;
    private final List<FragmentMetadata> fragments;
    /** Arrow schema serialized as JSON (for creating new datasets via Overwrite). */
    private final String schemaJson;

    public LanceCommittable(String datasetPath, List<FragmentMetadata> fragments, String schemaJson) {
        this.datasetPath = Objects.requireNonNull(datasetPath, "datasetPath");
        Objects.requireNonNull(fragments, "fragments");
        this.fragments = Collections.unmodifiableList(fragments);
        this.schemaJson = Objects.requireNonNull(schemaJson, "schemaJson");
    }

    public String getDatasetPath() {
        return datasetPath;
    }

    public List<FragmentMetadata> getFragments() {
        return fragments;
    }

    public String getSchemaJson() {
        return schemaJson;
    }

    /** Deserializes and returns the Arrow schema. */
    public Schema getArrowSchema() {
        try {
            return Schema.fromJSON(schemaJson);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to deserialize Arrow schema from JSON", e);
        }
    }

    @Override
    public String toString() {
        return "LanceCommittable{datasetPath='" + datasetPath + "', fragments=" + fragments.size() + "}";
    }
}

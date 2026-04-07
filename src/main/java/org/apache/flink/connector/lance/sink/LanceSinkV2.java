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

import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;

/**
 * Flink Sink V2 (FLIP-143) implementation for Lance datasets.
 *
 * <p>Provides exactly-once semantics via two-phase commit:
 * <ol>
 *   <li>{@link LanceSinkWriter} pre-writes Arrow IPC files (Phase 1).
 *   <li>{@link LanceCommitter} commits fragment metadata to the dataset manifest (Phase 2).
 * </ol>
 *
 * <p>The committer uses Lance MVCC (optimistic concurrency control via {@code read_version})
 * to guarantee that concurrent parallel writers do not corrupt the manifest.
 *
 * @see LanceSinkWriter
 * @see LanceCommitter
 * @see LanceCommittable
 */
public class LanceSinkV2 implements TwoPhaseCommittingSink<RowData, LanceCommittable> {

    private static final long serialVersionUID = 1L;

    private final String datasetPath;
    private final RowType rowType;
    private final LanceOptions options;

    public LanceSinkV2(String datasetPath, RowType rowType, LanceOptions options) {
        this.datasetPath = datasetPath;
        this.rowType = rowType;
        this.options = options;
    }

    @Override
    public PrecommittingSinkWriter<RowData, LanceCommittable> createWriter(InitContext context)
            throws IOException {
        return new LanceSinkWriter(datasetPath, rowType, options);
    }

    @Override
    public Committer<LanceCommittable> createCommitter() throws IOException {
        return new LanceCommitter();
    }

    @Override
    public SimpleVersionedSerializer<LanceCommittable> getCommittableSerializer() {
        return new LanceCommittableSerializer();
    }
}

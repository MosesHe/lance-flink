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

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.converter.LanceTypeConverter;
import org.apache.flink.connector.lance.converter.RowDataConverter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * Sink V2 (FLIP-143) writer for Lance datasets.
 *
 * <p>Implements Phase 1 of the two-phase commit protocol:
 * <ol>
 *   <li>{@link #write} — buffers incoming {@link RowData} rows in memory.
 *   <li>{@link #prepareCommit} — flushes the buffer to Lance via
 *       {@link Fragment#create(String, BufferAllocator, VectorSchemaRoot, WriteParams)},
 *       which writes Arrow IPC files to storage but does NOT update the dataset manifest.
 *       Returns a {@link LanceCommittable} carrying the resulting {@link FragmentMetadata} list.
 * </ol>
 *
 * <p>Phase 2 (manifest commit) is handled by {@link LanceCommitter}.
 */
public class LanceSinkWriter
        implements TwoPhaseCommittingSink.PrecommittingSinkWriter<RowData, LanceCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(LanceSinkWriter.class);

    private final String datasetPath;
    private final RowType rowType;
    private final LanceOptions options;
    private final BufferAllocator allocator;
    private final RowDataConverter converter;

    /** Rows buffered since the last prepareCommit. */
    private final List<RowData> buffer = new ArrayList<>();

    private boolean closed = false;

    public LanceSinkWriter(String datasetPath, RowType rowType, LanceOptions options) {
        this.datasetPath = datasetPath;
        this.rowType = rowType;
        this.options = options;
        this.allocator = new RootAllocator(Long.MAX_VALUE);
        this.converter = new RowDataConverter(rowType);
    }

    @Override
    public void write(RowData element, Context context) throws IOException {
        buffer.add(element);
    }

    @Override
    public Collection<LanceCommittable> prepareCommit() throws IOException {
        return prepareCommit(false);
    }

    /**
     * Flushes buffered rows and writes them as a new Lance fragment (pre-write phase).
     * Returns a committable containing the fragment metadata, or empty if nothing buffered.
     */
    public Collection<LanceCommittable> prepareCommit(boolean flush) throws IOException {
        if (buffer.isEmpty()) {
            return Collections.emptyList();
        }

        Schema arrowSchema = LanceTypeConverter.toArrowSchema(rowType);
        List<FragmentMetadata> fragments;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator)) {
            converter.toVectorSchemaRoot(buffer, root);
            WriteParams writeParams = new WriteParams.Builder()
                    .withMaxRowsPerFile(options.getWriteMaxRowsPerFile())
                    .build();
            fragments = Fragment.create(datasetPath, allocator, root, writeParams);
        } catch (Exception e) {
            throw new IOException("Failed to pre-write Lance fragment for " + datasetPath, e);
        }

        buffer.clear();
        String schemaJson = arrowSchema.toJson();
        LOG.info("Pre-wrote {} fragments to {}", fragments.size(), datasetPath);
        return Collections.singletonList(new LanceCommittable(datasetPath, fragments, schemaJson));
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
        // No-op: flush is handled by prepareCommit in 2PC mode
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            buffer.clear();
            allocator.close();
        }
    }
}

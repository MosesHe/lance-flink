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

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.converter.LanceTypeConverter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.FragmentOperation;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link LanceSourceReader}.
 *
 * <p>Tests use real Lance datasets written to a temp directory to verify
 * that the reader correctly scans fragments and converts rows.
 */
@DisplayName("LanceSourceReader")
public class LanceSourceReaderTest {

    @TempDir
    Path tempDir;

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (allocator != null) {
            allocator.close();
        }
    }

    // -----------------------------------------------------------------------
    // Minimal ReaderOutput implementation for testing
    // -----------------------------------------------------------------------

    private static class CollectingOutput implements ReaderOutput<RowData> {
        final List<RowData> collected = new ArrayList<>();

        @Override
        public void collect(RowData record) {
            collected.add(record);
        }

        @Override
        public void collect(RowData record, long timestamp) {
            collect(record);
        }

        @Override
        public void emitWatermark(org.apache.flink.api.common.eventtime.Watermark watermark) {}

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}

        @Override
        public SourceOutput<RowData> createOutputForSplit(String splitId) {
            return new SourceOutput<RowData>() {
                @Override
                public void collect(RowData record) { collected.add(record); }
                @Override
                public void collect(RowData record, long timestamp) { collected.add(record); }
                @Override
                public void emitWatermark(org.apache.flink.api.common.eventtime.Watermark watermark) {}
                @Override
                public void markIdle() {}
                @Override
                public void markActive() {}
            };
        }

        @Override
        public void releaseOutputForSplit(String splitId) {}
    }

    // -----------------------------------------------------------------------
    // Helper: named RowType
    // -----------------------------------------------------------------------

    private static RowType namedRowType(
            List<String> names,
            org.apache.flink.table.types.logical.LogicalType... types) {
        List<RowType.RowField> fields = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            fields.add(new RowType.RowField(names.get(i), types[i]));
        }
        return new RowType(fields);
    }

    // -----------------------------------------------------------------------
    // Helper: write rows to a new Lance dataset
    // -----------------------------------------------------------------------

    private String writeSampleDataset(int rowCount) throws IOException {
        String datasetPath = tempDir.resolve("test.lance").toString();
        RowType namedRowType = namedRowType(
                Arrays.asList("id", "name"), new BigIntType(), new VarCharType(100));
        Schema arrowSchema = LanceTypeConverter.toArrowSchema(namedRowType);

        try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator)) {
            BigIntVector idVec = (BigIntVector) root.getVector("id");
            VarCharVector nameVec = (VarCharVector) root.getVector("name");
            idVec.allocateNew(rowCount);
            nameVec.allocateNew();

            for (int i = 0; i < rowCount; i++) {
                idVec.set(i, i + 1L);
                nameVec.setSafe(i, ("row-" + i).getBytes(StandardCharsets.UTF_8));
            }
            root.setRowCount(rowCount);

            WriteParams writeParams = new WriteParams.Builder().build();
            List<FragmentMetadata> fragments = Fragment.create(datasetPath, allocator, root, writeParams);
            new FragmentOperation.Overwrite(fragments, arrowSchema)
                    .commit(allocator, datasetPath, Optional.empty(), Collections.emptyMap());
        }
        return datasetPath;
    }

    // -----------------------------------------------------------------------

    /**
     * Drain all rows from the reader into the output until END_OF_INPUT.
     */
    private void drainAll(LanceSourceReader reader, CollectingOutput output) throws Exception {
        org.apache.flink.core.io.InputStatus status;
        int maxIterations = 1000;
        do {
            status = reader.pollNext(output);
            maxIterations--;
        } while (status != org.apache.flink.core.io.InputStatus.END_OF_INPUT && maxIterations > 0);
    }

    @Nested
    @DisplayName("reads from split")
    class ReadFromSplit {

        @Test
        @DisplayName("reads all rows from a single fragment split")
        void testReadsSingleSplit() throws Exception {
            int rowCount = 5;
            String datasetPath = writeSampleDataset(rowCount);

            RowType rowType = namedRowType(Arrays.asList("id", "name"),
                    new BigIntType(), new VarCharType(100));
            LanceOptions options = LanceOptions.builder().path(datasetPath).build();
            LanceSplitV2 split = new LanceSplitV2(0, datasetPath, rowCount);

            CollectingOutput output = new CollectingOutput();
            try (LanceSourceReader reader = new LanceSourceReader(options, rowType, allocator)) {
                reader.start();
                reader.addSplits(Collections.singletonList(split));
                reader.notifyNoMoreSplits();
                drainAll(reader, output);
            }

            assertThat(output.collected).hasSize(rowCount);
        }

        @Test
        @DisplayName("reads zero rows when no splits assigned")
        void testReadsZeroRows() throws Exception {
            String datasetPath = tempDir.resolve("empty.lance").toString();
            RowType rowType = namedRowType(Collections.singletonList("id"), new BigIntType());
            LanceOptions options = LanceOptions.builder().path(datasetPath).build();

            CollectingOutput output = new CollectingOutput();
            try (LanceSourceReader reader = new LanceSourceReader(options, rowType, allocator)) {
                reader.start();
                reader.notifyNoMoreSplits();
                drainAll(reader, output);
            }

            assertThat(output.collected).isEmpty();
        }
    }

    @Nested
    @DisplayName("column projection")
    class ColumnProjection {

        @Test
        @DisplayName("projected columns produce narrower RowData output")
        void testColumnProjection() throws Exception {
            String datasetPath = writeSampleDataset(3);

            RowType projectedRowType = namedRowType(
                    Collections.singletonList("id"), new BigIntType());
            LanceOptions options = LanceOptions.builder()
                    .path(datasetPath)
                    .readColumns(Collections.singletonList("id"))
                    .build();
            LanceSplitV2 split = new LanceSplitV2(0, datasetPath, 3L);

            CollectingOutput output = new CollectingOutput();
            try (LanceSourceReader reader = new LanceSourceReader(options, projectedRowType, allocator)) {
                reader.start();
                reader.addSplits(Collections.singletonList(split));
                reader.notifyNoMoreSplits();
                drainAll(reader, output);
            }

            assertThat(output.collected).hasSize(3);
            assertThat(output.collected.get(0).getArity()).isEqualTo(1);
        }
    }

    @Nested
    @DisplayName("lifecycle")
    class Lifecycle {

        @Test
        @DisplayName("reader can be closed after creation without error")
        void testCloseAfterCreation() throws Exception {
            String datasetPath = tempDir.resolve("close-test.lance").toString();
            RowType rowType = namedRowType(Collections.singletonList("id"), new BigIntType());
            LanceOptions options = LanceOptions.builder().path(datasetPath).build();

            LanceSourceReader reader = new LanceSourceReader(options, rowType, allocator);
            reader.start();
            reader.close();  // must not throw
        }
    }
}

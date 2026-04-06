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

import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.converter.LanceTypeConverter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import com.lancedb.lance.Dataset;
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
    // Helper: write rows to a new Lance dataset
    // -----------------------------------------------------------------------

    private static RowType namedRowType(List<String> names, org.apache.flink.table.types.logical.LogicalType... types) {
        List<RowType.RowField> fields = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            fields.add(new RowType.RowField(names.get(i), types[i]));
        }
        return new RowType(fields);
    }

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

            try (LanceSourceReader reader = new LanceSourceReader(options, rowType, allocator)) {
                reader.addSplits(Collections.singletonList(split));
                reader.notifyNoMoreSplits();

                List<RowData> results = new ArrayList<>();
                reader.pollNext(output -> results.add(output.copy()));

                // At minimum 1 batch worth of rows
                assertThat(results).hasSizeGreaterThan(0);
                assertThat(results).hasSize(rowCount);
            }
        }

        @Test
        @DisplayName("reads zero rows from empty input")
        void testReadsZeroRows() throws Exception {
            // Directly test with no splits assigned
            String datasetPath = tempDir.resolve("empty.lance").toString();
            RowType rowType = namedRowType(Collections.singletonList("id"), new BigIntType());
            LanceOptions options = LanceOptions.builder().path(datasetPath).build();

            try (LanceSourceReader reader = new LanceSourceReader(options, rowType, allocator)) {
                reader.notifyNoMoreSplits();

                List<RowData> results = new ArrayList<>();
                reader.pollNext(output -> results.add(output));

                assertThat(results).isEmpty();
            }
        }
    }

    @Nested
    @DisplayName("column projection")
    class ColumnProjection {

        @Test
        @DisplayName("projected columns produce narrower RowData output")
        void testColumnProjection() throws Exception {
            String datasetPath = writeSampleDataset(3);

            // Only select the 'id' column
            RowType projectedRowType = namedRowType(
                    Collections.singletonList("id"), new BigIntType());
            LanceOptions options = LanceOptions.builder()
                    .path(datasetPath)
                    .readColumns(Collections.singletonList("id"))
                    .build();
            LanceSplitV2 split = new LanceSplitV2(0, datasetPath, 3L);

            try (LanceSourceReader reader = new LanceSourceReader(options, projectedRowType, allocator)) {
                reader.addSplits(Collections.singletonList(split));
                reader.notifyNoMoreSplits();

                List<RowData> results = new ArrayList<>();
                reader.pollNext(output -> results.add(output.copy()));

                assertThat(results).hasSize(3);
                // Each row should have only 1 field (id)
                assertThat(results.get(0).getArity()).isEqualTo(1);
            }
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
            reader.close();  // must not throw
        }
    }
}

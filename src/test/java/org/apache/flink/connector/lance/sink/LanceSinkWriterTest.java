package org.apache.flink.connector.lance.sink;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.FragmentOperation;
import com.lancedb.lance.WriteParams;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.converter.LanceTypeConverter;
import org.apache.flink.connector.lance.converter.RowDataConverter;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LanceSinkWriter}.
 */
public class LanceSinkWriterTest {

    @TempDir
    Path tempDir;

    private static RowType sampleRowType() {
        return new RowType(Arrays.asList(
                new RowType.RowField("id", new BigIntType()),
                new RowType.RowField("name", new VarCharType(100))));
    }

    private static RowData row(long id, String name) {
        GenericRowData row = new GenericRowData(2);
        row.setField(0, id);
        row.setField(1, StringData.fromString(name));
        return row;
    }

    private String datasetPath() {
        return tempDir.resolve("test.lance").toString();
    }

    @Test
    void testPrepareCommitFlushesBufferedRows() throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        RowType rowType = sampleRowType();

        try (LanceSinkWriter writer = new LanceSinkWriter(datasetPath(), rowType, options)) {
            writer.write(row(1L, "Alice"), null);
            writer.write(row(2L, "Bob"), null);

            Collection<LanceCommittable> committables = writer.prepareCommit(false);

            // Should produce exactly one committable with fragments
            assertThat(committables).hasSize(1);
            LanceCommittable committable = committables.iterator().next();
            assertThat(committable.getDatasetPath()).isEqualTo(datasetPath());
            assertThat(committable.getFragments()).isNotEmpty();
        }
    }

    @Test
    void testPrepareCommitWithNoRowsReturnsEmpty() throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        try (LanceSinkWriter writer = new LanceSinkWriter(datasetPath(), sampleRowType(), options)) {
            Collection<LanceCommittable> committables = writer.prepareCommit(false);
            assertThat(committables).isEmpty();
        }
    }

    @Test
    void testPrepareCommitClearsBuffer() throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        try (LanceSinkWriter writer = new LanceSinkWriter(datasetPath(), sampleRowType(), options)) {
            writer.write(row(1L, "Alice"), null);
            writer.prepareCommit(false);

            // Second prepareCommit with no new writes should return empty
            Collection<LanceCommittable> second = writer.prepareCommit(false);
            assertThat(second).isEmpty();
        }
    }

    @Test
    void testWriteAndCommitIntegration() throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        RowType rowType = sampleRowType();
        String path = datasetPath();

        Collection<LanceCommittable> committables;
        try (LanceSinkWriter writer = new LanceSinkWriter(path, rowType, options)) {
            writer.write(row(10L, "Charlie"), null);
            committables = writer.prepareCommit(false);
        }

        assertThat(committables).hasSize(1);
        LanceCommittable committable = committables.iterator().next();

        // For a new dataset (no manifest yet) use Overwrite to make fragments visible
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            Schema arrowSchema = LanceTypeConverter.toArrowSchema(rowType);
            new FragmentOperation.Overwrite(committable.getFragments(), arrowSchema)
                    .commit(allocator, path, java.util.Optional.empty(), Collections.emptyMap());

            // Verify the data is visible by opening the dataset
            try (Dataset dataset = Dataset.open(path, allocator)) {
                assertThat(dataset.countRows()).isEqualTo(1);
            }
        }
    }

    @Test
    void testCloseIsIdempotent() throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        LanceSinkWriter writer = new LanceSinkWriter(datasetPath(), sampleRowType(), options);
        writer.close();
        writer.close(); // should not throw
    }
}

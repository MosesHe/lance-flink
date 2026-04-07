package org.apache.flink.connector.lance.sink;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.FragmentOperation;
import com.lancedb.lance.WriteParams;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LanceCommitter}.
 */
public class LanceCommitterTest {

    /** Simple CommitRequest wrapper for testing. */
    private static class SimpleCommitRequest implements Committer.CommitRequest<LanceCommittable> {
        private final LanceCommittable committable;

        SimpleCommitRequest(LanceCommittable committable) {
            this.committable = committable;
        }

        @Override public LanceCommittable getCommittable() { return committable; }
        @Override public int getNumberOfRetries() { return 0; }
        @Override public void signalFailedWithKnownReason(Throwable t) {}
        @Override public void signalFailedWithUnknownReason(Throwable t) {}
        @Override public void retryLater() {}
        @Override public void updateAndRetryLater(LanceCommittable c) {}
        @Override public void signalAlreadyCommitted() {}
    }

    private static Collection<Committer.CommitRequest<LanceCommittable>> wrap(LanceCommittable c) {
        return Collections.singletonList(new SimpleCommitRequest(c));
    }

    @TempDir
    Path tempDir;

    private static RowType sampleRowType() {
        return new RowType(Arrays.asList(
                new RowType.RowField("id", new BigIntType()),
                new RowType.RowField("name", new VarCharType(100))));
    }

    private static RowData row(long id, String name) {
        GenericRowData r = new GenericRowData(2);
        r.setField(0, id);
        r.setField(1, StringData.fromString(name));
        return r;
    }

    private String datasetPath() {
        return tempDir.resolve("test.lance").toString();
    }

    /**
     * Pre-writes rows using Fragment.create() and returns committable (Phase 1).
     */
    private LanceCommittable preWrite(String path, RowType rowType, RowData... rows) throws Exception {
        LanceOptions options = LanceOptions.builder().build();
        try (LanceSinkWriter writer = new LanceSinkWriter(path, rowType, options)) {
            for (RowData row : rows) {
                writer.write(row, null);
            }
            Collection<LanceCommittable> committables = writer.prepareCommit(false);
            return committables.iterator().next();
        }
    }

    @Test
    void testCommitCreatesNewDataset() throws Exception {
        String path = datasetPath();
        RowType rowType = sampleRowType();
        LanceCommittable committable = preWrite(path, rowType, row(1L, "Alice"), row(2L, "Bob"));

        try (LanceCommitter committer = new LanceCommitter()) {
            committer.commit(wrap(committable));
        }

        // Verify dataset was created with 2 rows
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             Dataset dataset = Dataset.open(path, allocator)) {
            assertThat(dataset.countRows()).isEqualTo(2);
        }
    }

    @Test
    void testCommitAppendsToExistingDataset() throws Exception {
        String path = datasetPath();
        RowType rowType = sampleRowType();

        // First commit (creates dataset)
        LanceCommittable first = preWrite(path, rowType, row(1L, "Alice"));
        try (LanceCommitter committer = new LanceCommitter()) {
            committer.commit(wrap(first));
        }

        // Second commit (appends)
        LanceCommittable second = preWrite(path, rowType, row(2L, "Bob"), row(3L, "Charlie"));
        try (LanceCommitter committer = new LanceCommitter()) {
            committer.commit(wrap(second));
        }

        // Verify 3 rows total
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             Dataset dataset = Dataset.open(path, allocator)) {
            assertThat(dataset.countRows()).isEqualTo(3);
        }
    }

    @Test
    void testCommitEmptyListIsNoOp() throws Exception {
        try (LanceCommitter committer = new LanceCommitter()) {
            committer.commit(Collections.emptyList()); // must not throw
        }
    }

    @Test
    void testCloseIsIdempotent() throws Exception {
        LanceCommitter committer = new LanceCommitter();
        committer.close();
        committer.close(); // must not throw
    }
}

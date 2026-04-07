package org.apache.flink.connector.lance.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LanceSinkV2}.
 */
public class LanceSinkV2Test {

    @TempDir
    Path tempDir;

    private static RowType sampleRowType() {
        return new RowType(Arrays.asList(
                new RowType.RowField("id", new BigIntType()),
                new RowType.RowField("name", new VarCharType(100))));
    }

    private String datasetPath() {
        return tempDir.resolve("test.lance").toString();
    }

    @Test
    void testImplementsTwoPhaseCommittingSink() {
        LanceSinkV2 sink = new LanceSinkV2(datasetPath(), sampleRowType(), LanceOptions.builder().build());
        assertThat(sink).isInstanceOf(TwoPhaseCommittingSink.class);
    }

    @Test
    void testImplementsSinkInterface() {
        LanceSinkV2 sink = new LanceSinkV2(datasetPath(), sampleRowType(), LanceOptions.builder().build());
        assertThat(sink).isInstanceOf(Sink.class);
    }

    @Test
    void testCreateWriterReturnsNonNull() throws Exception {
        LanceSinkV2 sink = new LanceSinkV2(datasetPath(), sampleRowType(), LanceOptions.builder().build());
        TwoPhaseCommittingSink.PrecommittingSinkWriter<RowData, LanceCommittable> writer =
                sink.createWriter(null);
        assertThat(writer).isNotNull();
        writer.close();
    }

    @Test
    void testCreateCommitterReturnsNonNull() throws Exception {
        LanceSinkV2 sink = new LanceSinkV2(datasetPath(), sampleRowType(), LanceOptions.builder().build());
        assertThat(sink.createCommitter()).isNotNull()
                .isInstanceOf(LanceCommitter.class);
    }

    @Test
    void testGetCommittableSerializerReturnsNonNull() {
        LanceSinkV2 sink = new LanceSinkV2(datasetPath(), sampleRowType(), LanceOptions.builder().build());
        assertThat(sink.getCommittableSerializer()).isNotNull()
                .isInstanceOf(LanceCommittableSerializer.class);
    }
}

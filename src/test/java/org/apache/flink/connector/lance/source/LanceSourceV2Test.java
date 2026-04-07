package org.apache.flink.connector.lance.source;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.source.LanceEnumeratorState;
import org.apache.flink.connector.lance.source.LanceSplitV2;
import org.apache.flink.connector.lance.source.LanceSourceV2;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link LanceSourceV2}.
 */
public class LanceSourceV2Test {

    @TempDir
    Path tempDir;

    private static RowType sampleRowType() {
        return new RowType(Arrays.asList(
                new RowType.RowField("id", new BigIntType()),
                new RowType.RowField("name", new VarCharType(100))));
    }

    @Test
    void testBoundedness() {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        assertThat(source.getBoundedness()).isEqualTo(Boundedness.BOUNDED);
    }

    @Test
    void testGetSplitSerializer() {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        assertThat(source.getSplitSerializer()).isNotNull();
        assertThat(source.getSplitSerializer()).isInstanceOf(LanceSplitSerializer.class);
    }

    @Test
    void testGetEnumeratorCheckpointSerializer() {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        assertThat(source.getEnumeratorCheckpointSerializer()).isNotNull();
        assertThat(source.getEnumeratorCheckpointSerializer())
                .isInstanceOf(LanceEnumeratorStateSerializer.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testCreateEnumeratorReturnsSplitEnumerator() throws Exception {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        SplitEnumeratorContext<LanceSplitV2> ctx = mock(SplitEnumeratorContext.class);
        // Dataset doesn't exist, but enumerator construction itself should succeed
        // (splits list will be empty / error handled gracefully)
        SplitEnumerator<LanceSplitV2, LanceEnumeratorState> enumerator =
                source.createEnumerator(ctx);
        assertThat(enumerator).isNotNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void testRestoreEnumeratorReturnsSplitEnumerator() throws Exception {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        SplitEnumeratorContext<LanceSplitV2> ctx = mock(SplitEnumeratorContext.class);
        LanceEnumeratorState checkpoint = new LanceEnumeratorState(
                Collections.emptyList(), Collections.emptyList());
        SplitEnumerator<LanceSplitV2, LanceEnumeratorState> enumerator =
                source.restoreEnumerator(ctx, checkpoint);
        assertThat(enumerator).isNotNull();
    }

    @Test
    void testImplementsSourceInterface() {
        LanceSourceV2 source = new LanceSourceV2(
                tempDir.resolve("test.lance").toString(),
                sampleRowType(),
                LanceOptions.builder().build());
        assertThat(source).isInstanceOf(Source.class);
    }
}

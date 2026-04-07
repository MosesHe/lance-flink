package org.apache.flink.connector.lance.sink;

import com.lancedb.lance.FragmentMetadata;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link LanceCommittable}.
 */
public class LanceCommittableTest {

    private static final String DATASET_PATH = "/tmp/test.lance";
    private static final String SCHEMA_JSON = "{\"fields\":[]}";

    private static FragmentMetadata sampleMetadata(int id) {
        return new FragmentMetadata(id, Collections.emptyList(), 100L, null, null);
    }

    @Test
    void testGetDatasetPath() {
        LanceCommittable committable = new LanceCommittable(
                DATASET_PATH, Collections.singletonList(sampleMetadata(0)), SCHEMA_JSON);
        assertThat(committable.getDatasetPath()).isEqualTo(DATASET_PATH);
    }

    @Test
    void testGetFragments() {
        FragmentMetadata m0 = sampleMetadata(0);
        FragmentMetadata m1 = sampleMetadata(1);
        LanceCommittable committable = new LanceCommittable(
                DATASET_PATH, Arrays.asList(m0, m1), SCHEMA_JSON);
        assertThat(committable.getFragments()).containsExactly(m0, m1);
    }

    @Test
    void testGetSchemaJson() {
        LanceCommittable committable = new LanceCommittable(
                DATASET_PATH, Collections.emptyList(), SCHEMA_JSON);
        assertThat(committable.getSchemaJson()).isEqualTo(SCHEMA_JSON);
    }

    @Test
    void testFragmentsListIsUnmodifiable() {
        LanceCommittable committable = new LanceCommittable(
                DATASET_PATH, Collections.singletonList(sampleMetadata(0)), SCHEMA_JSON);
        assertThatThrownBy(() -> committable.getFragments().add(sampleMetadata(99)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testEmptyFragmentsList() {
        LanceCommittable committable = new LanceCommittable(DATASET_PATH, Collections.emptyList(), SCHEMA_JSON);
        assertThat(committable.getFragments()).isEmpty();
    }

    @Test
    void testNullDatasetPathRejected() {
        assertThatThrownBy(() -> new LanceCommittable(null, Collections.emptyList(), SCHEMA_JSON))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testNullFragmentsListRejected() {
        assertThatThrownBy(() -> new LanceCommittable(DATASET_PATH, null, SCHEMA_JSON))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testNullSchemaJsonRejected() {
        assertThatThrownBy(() -> new LanceCommittable(DATASET_PATH, Collections.emptyList(), null))
                .isInstanceOf(NullPointerException.class);
    }
}

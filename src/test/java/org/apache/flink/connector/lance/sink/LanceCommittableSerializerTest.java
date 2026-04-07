package org.apache.flink.connector.lance.sink;

import com.lancedb.lance.FragmentMetadata;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link LanceCommittableSerializer}.
 */
public class LanceCommittableSerializerTest {

    private static final String DATASET_PATH = "/tmp/test.lance";
    private static final String SCHEMA_JSON = "{\"fields\":[]}";

    private static FragmentMetadata sampleMetadata(int id) {
        return new FragmentMetadata(id, Collections.emptyList(), 100L, null, null);
    }

    private static LanceCommittable sampleCommittable(int... fragmentIds) {
        java.util.List<FragmentMetadata> fragments = new java.util.ArrayList<>();
        for (int id : fragmentIds) {
            fragments.add(sampleMetadata(id));
        }
        return new LanceCommittable(DATASET_PATH, fragments, SCHEMA_JSON);
    }

    @Test
    void testVersionIsStable() {
        LanceCommittableSerializer serializer = new LanceCommittableSerializer();
        assertThat(serializer.getVersion()).isEqualTo(1);
    }

    @Test
    void testRoundTripSingleFragment() throws IOException {
        LanceCommittableSerializer serializer = new LanceCommittableSerializer();
        LanceCommittable original = sampleCommittable(42);
        byte[] bytes = serializer.serialize(original);
        LanceCommittable restored = serializer.deserialize(1, bytes);
        assertThat(restored.getDatasetPath()).isEqualTo(original.getDatasetPath());
        assertThat(restored.getFragments()).hasSize(1);
        assertThat(restored.getFragments().get(0).getId()).isEqualTo(42);
    }

    @Test
    void testRoundTripMultipleFragments() throws IOException {
        LanceCommittableSerializer serializer = new LanceCommittableSerializer();
        LanceCommittable original = sampleCommittable(1, 2, 3);
        byte[] bytes = serializer.serialize(original);
        LanceCommittable restored = serializer.deserialize(1, bytes);
        assertThat(restored.getFragments()).hasSize(3);
        assertThat(restored.getFragments().get(0).getId()).isEqualTo(1);
        assertThat(restored.getFragments().get(1).getId()).isEqualTo(2);
        assertThat(restored.getFragments().get(2).getId()).isEqualTo(3);
    }

    @Test
    void testRoundTripEmptyFragments() throws IOException {
        LanceCommittableSerializer serializer = new LanceCommittableSerializer();
        LanceCommittable original = new LanceCommittable(DATASET_PATH, Collections.emptyList(), SCHEMA_JSON);
        byte[] bytes = serializer.serialize(original);
        LanceCommittable restored = serializer.deserialize(1, bytes);
        assertThat(restored.getDatasetPath()).isEqualTo(DATASET_PATH);
        assertThat(restored.getFragments()).isEmpty();
    }

    @Test
    void testUnknownVersionRejected() {
        LanceCommittableSerializer serializer = new LanceCommittableSerializer();
        assertThatThrownBy(() -> serializer.deserialize(99, new byte[0]))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("99");
    }
}

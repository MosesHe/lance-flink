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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link LanceEnumeratorState} and {@link LanceEnumeratorStateSerializer}. */
@DisplayName("LanceEnumeratorState")
public class LanceEnumeratorStateTest {

    private static final String DATASET_PATH = "/test/dataset.lance";

    @Nested
    @DisplayName("construction and access")
    class Construction {

        @Test
        @DisplayName("empty state has no splits")
        void testEmptyState() {
            LanceEnumeratorState state = new LanceEnumeratorState(
                    Collections.emptyList(), Collections.emptyList());
            assertThat(state.getUnassignedSplits()).isEmpty();
            assertThat(state.getPendingSplits()).isEmpty();
        }

        @Test
        @DisplayName("state preserves unassigned splits")
        void testUnassignedSplitsPreserved() {
            List<LanceSplitV2> splits = Arrays.asList(
                    new LanceSplitV2(0, DATASET_PATH, 100L),
                    new LanceSplitV2(1, DATASET_PATH, 200L));
            LanceEnumeratorState state = new LanceEnumeratorState(splits, Collections.emptyList());
            assertThat(state.getUnassignedSplits()).hasSize(2);
            assertThat(state.getUnassignedSplits().get(0).getFragmentId()).isEqualTo(0);
            assertThat(state.getUnassignedSplits().get(1).getFragmentId()).isEqualTo(1);
        }

        @Test
        @DisplayName("state preserves pending splits")
        void testPendingSplitsPreserved() {
            List<LanceSplitV2> pending = Arrays.asList(
                    new LanceSplitV2(5, DATASET_PATH, 500L));
            LanceEnumeratorState state = new LanceEnumeratorState(Collections.emptyList(), pending);
            assertThat(state.getPendingSplits()).hasSize(1);
            assertThat(state.getPendingSplits().get(0).getFragmentId()).isEqualTo(5);
        }
    }

    @Nested
    @DisplayName("serialization")
    class Serialization {

        @Test
        @DisplayName("empty state round-trips cleanly")
        void testEmptyStateRoundTrip() throws IOException {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            LanceEnumeratorState state = new LanceEnumeratorState(
                    Collections.emptyList(), Collections.emptyList());

            byte[] bytes = serializer.serialize(state);
            LanceEnumeratorState restored = serializer.deserialize(serializer.getVersion(), bytes);

            assertThat(restored.getUnassignedSplits()).isEmpty();
            assertThat(restored.getPendingSplits()).isEmpty();
        }

        @Test
        @DisplayName("state with unassigned splits survives round-trip")
        void testStateWithUnassignedSplits() throws IOException {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            List<LanceSplitV2> splits = Arrays.asList(
                    new LanceSplitV2(0, DATASET_PATH, 100L),
                    new LanceSplitV2(1, DATASET_PATH, 200L),
                    new LanceSplitV2(2, DATASET_PATH, 300L));
            LanceEnumeratorState state = new LanceEnumeratorState(splits, Collections.emptyList());

            byte[] bytes = serializer.serialize(state);
            LanceEnumeratorState restored = serializer.deserialize(serializer.getVersion(), bytes);

            assertThat(restored.getUnassignedSplits()).hasSize(3);
            for (int i = 0; i < 3; i++) {
                assertThat(restored.getUnassignedSplits().get(i).getFragmentId()).isEqualTo(i);
                assertThat(restored.getUnassignedSplits().get(i).getDatasetPath()).isEqualTo(DATASET_PATH);
            }
        }

        @Test
        @DisplayName("state with pending splits survives round-trip")
        void testStateWithPendingSplits() throws IOException {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            List<LanceSplitV2> pending = Arrays.asList(
                    new LanceSplitV2(10, DATASET_PATH, 1000L),
                    new LanceSplitV2(11, DATASET_PATH, 2000L));
            LanceEnumeratorState state = new LanceEnumeratorState(Collections.emptyList(), pending);

            byte[] bytes = serializer.serialize(state);
            LanceEnumeratorState restored = serializer.deserialize(serializer.getVersion(), bytes);

            assertThat(restored.getPendingSplits()).hasSize(2);
            assertThat(restored.getPendingSplits().get(0).getFragmentId()).isEqualTo(10);
            assertThat(restored.getPendingSplits().get(1).getFragmentId()).isEqualTo(11);
        }

        @Test
        @DisplayName("state with both unassigned and pending splits round-trips")
        void testFullStateRoundTrip() throws IOException {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            List<LanceSplitV2> unassigned = Arrays.asList(
                    new LanceSplitV2(0, DATASET_PATH, 100L));
            List<LanceSplitV2> pending = Arrays.asList(
                    new LanceSplitV2(1, DATASET_PATH, 200L));
            LanceEnumeratorState state = new LanceEnumeratorState(unassigned, pending);

            byte[] bytes = serializer.serialize(state);
            LanceEnumeratorState restored = serializer.deserialize(serializer.getVersion(), bytes);

            assertThat(restored.getUnassignedSplits()).hasSize(1);
            assertThat(restored.getPendingSplits()).hasSize(1);
            assertThat(restored.getUnassignedSplits().get(0).getFragmentId()).isEqualTo(0);
            assertThat(restored.getPendingSplits().get(0).getFragmentId()).isEqualTo(1);
        }

        @Test
        @DisplayName("serializer version is stable at 1")
        void testVersionIsStable() {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            assertThat(serializer.getVersion()).isEqualTo(1);
        }

        @Test
        @DisplayName("unknown version throws IOException")
        void testUnknownVersionThrows() {
            LanceEnumeratorStateSerializer serializer = new LanceEnumeratorStateSerializer();
            byte[] fakeBytes = new byte[]{0, 0, 0, 0, 0, 0, 0, 0};
            assertThatThrownBy(() -> serializer.deserialize(99, fakeBytes))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("99");
        }
    }
}

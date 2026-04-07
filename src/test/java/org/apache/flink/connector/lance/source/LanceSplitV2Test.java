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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link LanceSplitV2} and {@link LanceSplitSerializer}. */
@DisplayName("LanceSplitV2")
public class LanceSplitV2Test {

    @Nested
    @DisplayName("splitId format")
    class SplitIdFormat {

        @Test
        @DisplayName("splitId follows 'fragment-{id}' pattern")
        void testSplitIdFormat() {
            LanceSplitV2 split = new LanceSplitV2(42, "/data/dataset.lance", 1000L);
            assertThat(split.splitId()).isEqualTo("fragment-42");
        }

        @Test
        @DisplayName("splitId for fragment 0")
        void testSplitIdForFragmentZero() {
            LanceSplitV2 split = new LanceSplitV2(0, "/data/dataset.lance", 0L);
            assertThat(split.splitId()).isEqualTo("fragment-0");
        }
    }

    @Nested
    @DisplayName("field access")
    class FieldAccess {

        @Test
        @DisplayName("getFragmentId returns the fragment ID")
        void testGetFragmentId() {
            LanceSplitV2 split = new LanceSplitV2(7, "/path/to/data.lance", 500L);
            assertThat(split.getFragmentId()).isEqualTo(7);
        }

        @Test
        @DisplayName("getDatasetPath returns the dataset path")
        void testGetDatasetPath() {
            LanceSplitV2 split = new LanceSplitV2(1, "/my/dataset.lance", 100L);
            assertThat(split.getDatasetPath()).isEqualTo("/my/dataset.lance");
        }

        @Test
        @DisplayName("getRowCount returns the row count")
        void testGetRowCount() {
            LanceSplitV2 split = new LanceSplitV2(3, "/data.lance", 9999L);
            assertThat(split.getRowCount()).isEqualTo(9999L);
        }
    }

    @Nested
    @DisplayName("equality")
    class Equality {

        @Test
        @DisplayName("splits with same fragmentId and path are equal")
        void testSplitEquality() {
            LanceSplitV2 a = new LanceSplitV2(5, "/same/path.lance", 100L);
            LanceSplitV2 b = new LanceSplitV2(5, "/same/path.lance", 200L);  // different rowCount
            assertThat(a).isEqualTo(b);
        }

        @Test
        @DisplayName("splits with different fragmentId are not equal")
        void testSplitInequalityById() {
            LanceSplitV2 a = new LanceSplitV2(1, "/path.lance", 100L);
            LanceSplitV2 b = new LanceSplitV2(2, "/path.lance", 100L);
            assertThat(a).isNotEqualTo(b);
        }

        @Test
        @DisplayName("splits with different paths are not equal")
        void testSplitInequalityByPath() {
            LanceSplitV2 a = new LanceSplitV2(1, "/path-a.lance", 100L);
            LanceSplitV2 b = new LanceSplitV2(1, "/path-b.lance", 100L);
            assertThat(a).isNotEqualTo(b);
        }
    }

    @Nested
    @DisplayName("serialization")
    class Serialization {

        @Test
        @DisplayName("round-trip serialization preserves all fields")
        void testSplitSerialization() throws IOException {
            LanceSplitSerializer serializer = new LanceSplitSerializer();
            LanceSplitV2 original = new LanceSplitV2(42, "/data/my-dataset.lance", 1234L);

            byte[] bytes = serializer.serialize(original);
            LanceSplitV2 deserialized = serializer.deserialize(serializer.getVersion(), bytes);

            assertThat(deserialized.getFragmentId()).isEqualTo(42);
            assertThat(deserialized.getDatasetPath()).isEqualTo("/data/my-dataset.lance");
            assertThat(deserialized.getRowCount()).isEqualTo(1234L);
            assertThat(deserialized.splitId()).isEqualTo("fragment-42");
        }

        @Test
        @DisplayName("serializer version is stable at 1")
        void testSerializerVersionIsStable() {
            LanceSplitSerializer serializer = new LanceSplitSerializer();
            assertThat(serializer.getVersion()).isEqualTo(1);
        }

        @Test
        @DisplayName("unknown version throws IOException on deserialize")
        void testUnknownVersionThrows() {
            LanceSplitSerializer serializer = new LanceSplitSerializer();
            byte[] fakeBytes = new byte[]{0, 0, 0, 99};  // version 99
            assertThatThrownBy(() -> serializer.deserialize(99, fakeBytes))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("99");
        }

        @Test
        @DisplayName("serialization is deterministic")
        void testSerializationIsDeterministic() throws IOException {
            LanceSplitSerializer serializer = new LanceSplitSerializer();
            LanceSplitV2 split = new LanceSplitV2(10, "/deterministic.lance", 50L);

            byte[] bytes1 = serializer.serialize(split);
            byte[] bytes2 = serializer.serialize(split);

            assertThat(bytes1).isEqualTo(bytes2);
        }
    }
}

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

import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.lance.config.LanceOptions;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link LanceSplitEnumerator}.
 *
 * <p>Uses Mockito to mock {@link SplitEnumeratorContext} so we can test enumerator
 * logic without a real Flink runtime.
 */
@DisplayName("LanceSplitEnumerator")
@ExtendWith(MockitoExtension.class)
public class LanceSplitEnumeratorTest {

    @Mock
    private SplitEnumeratorContext<LanceSplitV2> context;

    @TempDir
    Path tempDir;

    // --------------------------------------------------------------------------
    // Helper to build enumerator from pre-populated split list (bypasses Lance I/O)
    // --------------------------------------------------------------------------

    private LanceSplitEnumerator enumeratorWithSplits(List<LanceSplitV2> splits) {
        return new LanceSplitEnumerator(context, splits, null);
    }

    private LanceSplitEnumerator enumeratorWithSplitsAndState(
            List<LanceSplitV2> splits,
            LanceEnumeratorState restoredState) {
        return new LanceSplitEnumerator(context, splits, restoredState);
    }

    // --------------------------------------------------------------------------

    @Nested
    @DisplayName("split assignment")
    class SplitAssignment {

        @Test
        @DisplayName("splits are handed out to subtasks in order")
        void testSplitAssignmentOnRequest() {
            LanceSplitV2 split0 = new LanceSplitV2(0, "/data.lance", 100L);
            LanceSplitV2 split1 = new LanceSplitV2(1, "/data.lance", 200L);

            LanceSplitEnumerator enumerator = enumeratorWithSplits(Arrays.asList(split0, split1));

            enumerator.handleSplitRequest(0, "host-0");

            @SuppressWarnings("unchecked")
            ArgumentCaptor<LanceSplitV2> captor = ArgumentCaptor.forClass(LanceSplitV2.class);
            verify(context).assignSplit(captor.capture(), org.mockito.ArgumentMatchers.eq(0));
            assertThat(captor.getValue().getFragmentId()).isEqualTo(0);
        }

        @Test
        @DisplayName("signalNoMoreSplits called when queue is exhausted")
        void testNoMoreSplitsSignalledWhenExhausted() {
            LanceSplitV2 split = new LanceSplitV2(0, "/data.lance", 100L);
            LanceSplitEnumerator enumerator = enumeratorWithSplits(Collections.singletonList(split));

            enumerator.handleSplitRequest(0, "host-0");  // consumes the only split
            enumerator.handleSplitRequest(0, "host-0");  // queue empty → noMoreSplits

            verify(context, atLeastOnce()).signalNoMoreSplits(0);
        }

        @Test
        @DisplayName("no split assigned when queue is already empty on first request")
        void testNoSplitAssignedWhenAlreadyEmpty() {
            LanceSplitEnumerator enumerator = enumeratorWithSplits(Collections.emptyList());

            enumerator.handleSplitRequest(0, "host-0");

            verify(context, never()).assignSplit(
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyInt());
            verify(context).signalNoMoreSplits(0);
        }
    }

    @Nested
    @DisplayName("failure recovery")
    class FailureRecovery {

        @Test
        @DisplayName("returned splits go back to front of queue")
        void testAddSplitsBackOnFailure() {
            LanceSplitV2 split0 = new LanceSplitV2(0, "/data.lance", 100L);
            LanceSplitV2 split1 = new LanceSplitV2(1, "/data.lance", 200L);
            LanceSplitV2 split2 = new LanceSplitV2(2, "/data.lance", 300L);

            LanceSplitEnumerator enumerator = enumeratorWithSplits(
                    Arrays.asList(split0, split1, split2));

            // Assign first split to subtask 0
            enumerator.handleSplitRequest(0, "host-0");

            // Subtask 0 fails, split returned
            enumerator.addSplitsBack(Collections.singletonList(split0), 0);

            // Next request should get the returned split first
            @SuppressWarnings("unchecked")
            ArgumentCaptor<LanceSplitV2> captor = ArgumentCaptor.forClass(LanceSplitV2.class);
            enumerator.handleSplitRequest(1, "host-1");
            verify(context, times(2)).assignSplit(captor.capture(), org.mockito.ArgumentMatchers.anyInt());
            // Second capture (from second handleSplitRequest) should be split0
            assertThat(captor.getAllValues().get(1).getFragmentId()).isEqualTo(0);
        }
    }

    @Nested
    @DisplayName("checkpoint and restore")
    class CheckpointAndRestore {

        @Test
        @DisplayName("snapshot contains remaining unassigned splits")
        void testSnapshotContainsUnassigned() throws Exception {
            LanceSplitV2 split0 = new LanceSplitV2(0, "/data.lance", 100L);
            LanceSplitV2 split1 = new LanceSplitV2(1, "/data.lance", 200L);

            LanceSplitEnumerator enumerator = enumeratorWithSplits(Arrays.asList(split0, split1));

            // Assign split0 to subtask 0
            enumerator.handleSplitRequest(0, "host-0");

            LanceEnumeratorState state = enumerator.snapshotState(1L);
            // split1 should remain unassigned; split0 is pending
            assertThat(state.getUnassignedSplits()).hasSize(1);
            assertThat(state.getUnassignedSplits().get(0).getFragmentId()).isEqualTo(1);
        }

        @Test
        @DisplayName("restored state skips already-processed fragments")
        void testRestoreFromCheckpointSkipsProcessed() throws Exception {
            // Simulated "all fragments" from dataset: 0, 1, 2
            LanceSplitV2 split0 = new LanceSplitV2(0, "/data.lance", 100L);
            LanceSplitV2 split1 = new LanceSplitV2(1, "/data.lance", 200L);
            LanceSplitV2 split2 = new LanceSplitV2(2, "/data.lance", 300L);
            List<LanceSplitV2> allSplits = Arrays.asList(split0, split1, split2);

            // State says split0 was already assigned/pending
            LanceEnumeratorState restoredState = new LanceEnumeratorState(
                    Collections.singletonList(split1),  // unassigned
                    Collections.singletonList(split0));  // pending

            LanceSplitEnumerator enumerator = enumeratorWithSplitsAndState(allSplits, restoredState);

            LanceEnumeratorState snapshot = enumerator.snapshotState(2L);

            // split2 was not in restoredState so it joins as new unassigned
            // split1 stays unassigned; split0 stays pending
            // Total: split1 + split2 unassigned, split0 pending
            int totalSplits = snapshot.getUnassignedSplits().size()
                    + snapshot.getPendingSplits().size();
            assertThat(totalSplits).isEqualTo(3);
        }
    }

    @Nested
    @DisplayName("close")
    class Close {

        @Test
        @DisplayName("close does not throw")
        void testCloseDoesNotThrow() throws IOException {
            LanceSplitEnumerator enumerator = enumeratorWithSplits(Collections.emptyList());
            enumerator.close();  // must not throw
        }
    }
}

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

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Source V2 (FLIP-27) split enumerator for Lance datasets.
 *
 * <p>Manages the assignment of Lance Fragments (represented as {@link LanceSplitV2}) to
 * parallel {@link LanceSourceReader} instances. Fragment assignment is FIFO with
 * priority re-delivery for returned splits (reader failures).
 *
 * <p>On restore from checkpoint, any fragment IDs not present in the restored state
 * are treated as new (unread) splits and added to the queue.
 */
public class LanceSplitEnumerator implements SplitEnumerator<LanceSplitV2, LanceEnumeratorState> {

    private static final Logger LOG = LoggerFactory.getLogger(LanceSplitEnumerator.class);

    private final SplitEnumeratorContext<LanceSplitV2> context;

    /** Queue of splits not yet assigned to any reader. */
    private final Deque<LanceSplitV2> unassignedSplits;

    /** Splits currently assigned to a reader but not yet reported as finished. */
    private final Map<String, LanceSplitV2> pendingSplits;

    /**
     * Tracks the split ID last assigned to each subtask. When the subtask requests a new split
     * it implicitly signals that the previous split has been fully consumed, allowing us to
     * remove it from {@code pendingSplits} and bound the state size.
     */
    private final Map<Integer, String> lastAssignedSplitBySubtask = new HashMap<>();

    /**
     * Creates an enumerator from a pre-computed split list (used in tests and internally).
     *
     * @param context        Flink enumerator context
     * @param allSplits      all splits for this dataset
     * @param restoredState  restored checkpoint state, or null for a fresh start
     */
    LanceSplitEnumerator(
            SplitEnumeratorContext<LanceSplitV2> context,
            List<LanceSplitV2> allSplits,
            @Nullable LanceEnumeratorState restoredState) {
        this.context = context;
        this.unassignedSplits = new ArrayDeque<>();
        this.pendingSplits = new HashMap<>();

        if (restoredState == null) {
            // Fresh start — all splits are unassigned
            this.unassignedSplits.addAll(allSplits);
        } else {
            // Restore: track which fragment IDs are already known
            Set<Integer> knownFragmentIds = new HashSet<>();
            for (LanceSplitV2 s : restoredState.getUnassignedSplits()) {
                knownFragmentIds.add(s.getFragmentId());
                this.unassignedSplits.add(s);
            }
            for (LanceSplitV2 s : restoredState.getPendingSplits()) {
                knownFragmentIds.add(s.getFragmentId());
                this.pendingSplits.put(s.splitId(), s);
            }
            // Add any new fragments that weren't in the restored state
            for (LanceSplitV2 s : allSplits) {
                if (!knownFragmentIds.contains(s.getFragmentId())) {
                    LOG.info("New fragment {} discovered after restore, adding to queue",
                            s.getFragmentId());
                    this.unassignedSplits.add(s);
                }
            }
        }
    }

    @Override
    public void start() {
        LOG.info("LanceSplitEnumerator started with {} unassigned splits", unassignedSplits.size());
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // A new split request from subtask X means it finished its previous split.
        // Remove the old entry from pendingSplits to keep the state bounded.
        String prevSplitId = lastAssignedSplitBySubtask.remove(subtaskId);
        if (prevSplitId != null) {
            pendingSplits.remove(prevSplitId);
        }

        if (!unassignedSplits.isEmpty()) {
            LanceSplitV2 split = unassignedSplits.pollFirst();
            pendingSplits.put(split.splitId(), split);
            lastAssignedSplitBySubtask.put(subtaskId, split.splitId());
            context.assignSplit(split, subtaskId);
            LOG.debug("Assigned split {} to subtask {}", split.splitId(), subtaskId);
        } else {
            LOG.debug("No more splits for subtask {}", subtaskId);
            context.signalNoMoreSplits(subtaskId);
        }
    }

    @Override
    public void addSplitsBack(List<LanceSplitV2> splits, int subtaskId) {
        LOG.info("Subtask {} failed, returning {} splits to front of queue",
                subtaskId, splits.size());
        // Add returned splits to the FRONT of the queue for fast reassignment
        List<LanceSplitV2> reversed = new ArrayList<>(splits);
        Collections.reverse(reversed);
        for (LanceSplitV2 split : reversed) {
            pendingSplits.remove(split.splitId());
            unassignedSplits.addFirst(split);
        }
    }

    @Override
    public void addReader(int subtaskId) {
        // No-op: readers request splits via handleSplitRequest
    }

    @Override
    public LanceEnumeratorState snapshotState(long checkpointId) throws Exception {
        List<LanceSplitV2> unassigned = new ArrayList<>(unassignedSplits);
        List<LanceSplitV2> pending = new ArrayList<>(pendingSplits.values());
        LOG.debug("Snapshot checkpoint {}: {} unassigned, {} pending",
                checkpointId, unassigned.size(), pending.size());
        return new LanceEnumeratorState(unassigned, pending);
    }

    @Override
    public void close() throws IOException {
        LOG.info("LanceSplitEnumerator closed");
    }
}

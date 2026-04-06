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

import java.util.Collections;
import java.util.List;

/**
 * Checkpoint state for {@link LanceSplitEnumerator}.
 *
 * <p>Captures:
 * <ul>
 *   <li>{@code unassignedSplits} — splits not yet assigned to any reader</li>
 *   <li>{@code pendingSplits} — splits assigned to readers but not yet reported as finished</li>
 * </ul>
 */
public class LanceEnumeratorState {

    private final List<LanceSplitV2> unassignedSplits;
    private final List<LanceSplitV2> pendingSplits;

    public LanceEnumeratorState(
            List<LanceSplitV2> unassignedSplits,
            List<LanceSplitV2> pendingSplits) {
        this.unassignedSplits = Collections.unmodifiableList(unassignedSplits);
        this.pendingSplits = Collections.unmodifiableList(pendingSplits);
    }

    public List<LanceSplitV2> getUnassignedSplits() {
        return unassignedSplits;
    }

    public List<LanceSplitV2> getPendingSplits() {
        return pendingSplits;
    }

    @Override
    public String toString() {
        return "LanceEnumeratorState{"
                + "unassigned=" + unassignedSplits.size()
                + ", pending=" + pendingSplits.size() + '}';
    }
}

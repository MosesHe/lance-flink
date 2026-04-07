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

package org.apache.flink.connector.lance.sink;

import org.apache.flink.api.connector.sink2.Committer;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.FragmentOperation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Optional;

/**
 * Sink V2 (FLIP-143) committer for Lance datasets.
 *
 * <p>Implements Phase 2 of the two-phase commit protocol: commits pre-written fragments
 * to the Lance dataset manifest, making them durably visible to readers.
 *
 * <p>Strategy:
 * <ul>
 *   <li>If the dataset does not yet exist: uses {@link FragmentOperation.Overwrite} with the
 *       Arrow schema from the committable to create the manifest atomically.
 *   <li>If the dataset already exists: uses {@link FragmentOperation.Append} with the current
 *       dataset read version (optimistic concurrency control via Lance MVCC).
 * </ul>
 *
 * <p>Empty committables (no fragments) are skipped as no-ops.
 */
public class LanceCommitter implements Committer<LanceCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(LanceCommitter.class);

    private final BufferAllocator allocator;

    public LanceCommitter() {
        this.allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @Override
    public void commit(Collection<CommitRequest<LanceCommittable>> committables)
            throws IOException, InterruptedException {
        for (CommitRequest<LanceCommittable> request : committables) {
            commitOne(request.getCommittable());
            request.signalAlreadyCommitted();
        }
    }

    private void commitOne(LanceCommittable committable) throws IOException {
        if (committable.getFragments().isEmpty()) {
            LOG.debug("Skipping empty committable for {}", committable.getDatasetPath());
            return;
        }

        String path = committable.getDatasetPath();
        boolean datasetExists = datasetExists(path);

        try {
            if (!datasetExists) {
                // Phase 2a: create new dataset manifest via Overwrite
                Schema arrowSchema = committable.getArrowSchema();
                FragmentOperation.Overwrite overwrite =
                        new FragmentOperation.Overwrite(committable.getFragments(), arrowSchema);
                try (Dataset ds = overwrite.commit(allocator, path, Optional.empty(), Collections.emptyMap())) {
                    LOG.info("Created new dataset '{}' with {} fragments",
                            path, committable.getFragments().size());
                }
            } else {
                // Phase 2b: append to existing dataset using current version for MVCC
                long readVersion;
                try (Dataset ds = Dataset.open(path, allocator)) {
                    readVersion = ds.version();
                }
                FragmentOperation.Append append =
                        new FragmentOperation.Append(committable.getFragments());
                try (Dataset ds = append.commit(allocator, path, Optional.of(readVersion), Collections.emptyMap())) {
                    LOG.info("Appended {} fragments to '{}' (read_version={})",
                            committable.getFragments().size(), path, readVersion);
                }
            }
        } catch (Exception e) {
            throw new IOException("Failed to commit fragments to Lance dataset: " + path, e);
        }
    }

    private boolean datasetExists(String path) {
        try (Dataset ds = Dataset.open(path, allocator)) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public void close() {
        allocator.close();
    }
}

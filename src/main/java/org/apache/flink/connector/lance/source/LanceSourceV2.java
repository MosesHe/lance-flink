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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Flink Source V2 (FLIP-27) implementation for Lance datasets.
 *
 * <p>This source is {@link Boundedness#BOUNDED}: it reads all fragments present in the dataset
 * at the time the job starts and terminates once all data is consumed. It does not monitor for
 * new data arriving after the job begins.
 *
 * <p>Split discovery happens in {@link LanceSplitEnumerator}: each Lance Fragment becomes one
 * {@link LanceSplitV2}. Reading is performed by {@link LanceSourceReader} using Arrow IPC streams.
 */
public class LanceSourceV2
        implements Source<RowData, LanceSplitV2, LanceEnumeratorState>,
                   ResultTypeQueryable<RowData> {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(LanceSourceV2.class);

    private final String datasetPath;
    private final RowType rowType;
    private final LanceOptions options;

    public LanceSourceV2(String datasetPath, RowType rowType, LanceOptions options) {
        this.datasetPath = datasetPath;
        this.rowType = rowType;
        this.options = options;
    }

    // -----------------------------------------------------------------------
    // Source interface
    // -----------------------------------------------------------------------

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SourceReader<RowData, LanceSplitV2> createReader(SourceReaderContext readerContext) {
        LanceOptions readerOptions = LanceOptions.builder()
                .path(datasetPath)
                .readBatchSize(options.getReadBatchSize())
                .readLimit(options.getReadLimit())
                .readColumns(options.getReadColumns())
                .readFilter(options.getReadFilter())
                .build();
        return new LanceSourceReader(readerOptions, rowType, readerContext);
    }

    @Override
    public SplitEnumerator<LanceSplitV2, LanceEnumeratorState> createEnumerator(
            SplitEnumeratorContext<LanceSplitV2> enumContext) {
        List<LanceSplitV2> splits = discoverSplits();
        return new LanceSplitEnumerator(enumContext, splits, null);
    }

    @Override
    public SplitEnumerator<LanceSplitV2, LanceEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<LanceSplitV2> enumContext,
            LanceEnumeratorState checkpoint) {
        List<LanceSplitV2> splits = discoverSplits();
        return new LanceSplitEnumerator(enumContext, splits, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<LanceSplitV2> getSplitSerializer() {
        return new LanceSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<LanceEnumeratorState> getEnumeratorCheckpointSerializer() {
        return new LanceEnumeratorStateSerializer();
    }

    // -----------------------------------------------------------------------
    // ResultTypeQueryable
    // -----------------------------------------------------------------------

    @Override
    public TypeInformation<RowData> getProducedType() {
        return TypeInformation.of(RowData.class);
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /**
     * Opens the Lance dataset and returns one {@link LanceSplitV2} per fragment.
     *
     * <p>For local filesystem paths, returns an empty list if the dataset directory does not
     * exist yet (valid for pipelines that start before data arrives). Any other error
     * (permissions, corruption, etc.) is propagated to fail the job fast.
     */
    private List<LanceSplitV2> discoverSplits() {
        // For local paths: return empty splits if the dataset doesn't exist yet
        if (!datasetPath.contains("://")) {
            java.io.File localDir = new java.io.File(datasetPath);
            if (!localDir.exists()) {
                LOG.info("Dataset '{}' does not exist yet, returning empty split list", datasetPath);
                return Collections.emptyList();
            }
        }

        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             Dataset dataset = Dataset.open(datasetPath, allocator)) {
            List<Fragment> fragments = dataset.getFragments();
            List<LanceSplitV2> splits = new ArrayList<>(fragments.size());
            for (Fragment fragment : fragments) {
                int fragmentId = fragment.getId();
                splits.add(new LanceSplitV2(fragmentId, datasetPath, 0L));
            }
            LOG.info("Discovered {} splits for dataset: {}", splits.size(), datasetPath);
            return splits;
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to discover splits for dataset '" + datasetPath + "': " + e.getMessage(), e);
        }
    }
}

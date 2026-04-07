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

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.connector.lance.converter.LanceTypeConverter;
import org.apache.flink.connector.lance.converter.RowDataConverter;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.ipc.LanceScanner;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Source V2 (FLIP-27) reader implementation for Lance datasets.
 *
 * <p>Processes {@link LanceSplitV2} assignments from the {@link LanceSplitEnumerator}.
 * Each split corresponds to one Lance Fragment. Rows are read batch-by-batch using
 * Lance's Arrow IPC stream and converted to Flink {@link RowData} via
 * {@link RowDataConverter}.
 *
 * <p>The reader is single-threaded: Flink calls {@link #pollNext} repeatedly until
 * it returns {@link InputStatus#END_OF_INPUT}.
 */
public class LanceSourceReader implements SourceReader<RowData, LanceSplitV2> {

    private static final Logger LOG = LoggerFactory.getLogger(LanceSourceReader.class);

    private final LanceOptions options;
    private final RowType rowType;
    private final BufferAllocator allocator;
    private final boolean ownsAllocator;

    /** Splits assigned but not yet started. */
    private final Deque<LanceSplitV2> pendingSplits = new ArrayDeque<>();

    /** Whether the enumerator has signalled that no more splits will arrive. */
    private volatile boolean noMoreSplits = false;

    /** Currently active dataset (opened once and reused across splits). */
    private Dataset dataset;

    /** Active Arrow reader for the current split, or null when idle. */
    private ArrowReader currentArrowReader;

    /** Active scanner for the current split, or null when idle. */
    private LanceScanner currentScanner;

    private RowDataConverter converter;

    /** Future that completes when data becomes available (always complete for bounded sources). */
    private final CompletableFuture<Void> availability = CompletableFuture.completedFuture(null);

    /**
     * Creates a reader with a provided allocator (used in tests to share allocator).
     */
    public LanceSourceReader(LanceOptions options, RowType rowType, BufferAllocator allocator) {
        this.options = options;
        this.rowType = rowType;
        this.allocator = allocator;
        this.ownsAllocator = false;
    }

    /**
     * Creates a reader that manages its own allocator (used in production via Flink runtime).
     */
    public LanceSourceReader(LanceOptions options, RowType rowType) {
        this.options = options;
        this.rowType = rowType;
        this.allocator = new RootAllocator(Long.MAX_VALUE);
        this.ownsAllocator = true;
    }

    @Override
    public void start() {
        this.converter = new RowDataConverter(rowType);
        LOG.info("LanceSourceReader started for dataset: {}", options.getPath());
    }

    @Override
    public InputStatus pollNext(ReaderOutput<RowData> output) throws Exception {
        // Try to emit rows from the current active scanner
        if (currentArrowReader != null) {
            if (currentArrowReader.loadNextBatch()) {
                VectorSchemaRoot root = currentArrowReader.getVectorSchemaRoot();
                List<RowData> rows = converter.toRowDataList(root);
                for (RowData row : rows) {
                    output.collect(row);
                }
                return pendingSplits.isEmpty() && noMoreSplits
                        ? InputStatus.NOTHING_AVAILABLE  // might have more batches
                        : InputStatus.MORE_AVAILABLE;
            } else {
                // Current split exhausted
                closeCurrentSplit();
            }
        }

        // Try to open the next split
        if (!pendingSplits.isEmpty()) {
            openNextSplit();
            return InputStatus.MORE_AVAILABLE;
        }

        // No active split, no pending splits
        if (noMoreSplits) {
            return InputStatus.END_OF_INPUT;
        }

        return InputStatus.NOTHING_AVAILABLE;
    }

    private void openNextSplit() throws Exception {
        LanceSplitV2 split = pendingSplits.pollFirst();
        LOG.debug("Opening split: {}", split.splitId());

        // Open (or reuse) the dataset
        if (dataset == null) {
            dataset = Dataset.open(split.getDatasetPath(), allocator);
        }

        // Build scan options
        ScanOptions.Builder builder = new ScanOptions.Builder()
                .batchSize(options.getReadBatchSize());

        List<String> columns = options.getReadColumns();
        if (columns != null && !columns.isEmpty()) {
            builder.columns(columns);
        }

        String filter = options.getReadFilter();
        if (filter != null && !filter.isEmpty()) {
            builder.filter(filter);
        }

        if (options.getReadLimit() != null) {
            builder.limit(options.getReadLimit());
        }

        // Fragment-specific scan via fragmentIds on the dataset scanner
        builder.fragmentIds(Arrays.asList(split.getFragmentId()));

        ScanOptions scanOptions = builder.build();
        currentScanner = dataset.newScan(scanOptions);
        currentArrowReader = currentScanner.scanBatches();
    }

    private void closeCurrentSplit() throws Exception {
        if (currentArrowReader != null) {
            try {
                currentArrowReader.close();
            } catch (Exception e) {
                LOG.warn("Error closing ArrowReader", e);
            }
            currentArrowReader = null;
        }
        if (currentScanner != null) {
            try {
                currentScanner.close();
            } catch (Exception e) {
                LOG.warn("Error closing LanceScanner", e);
            }
            currentScanner = null;
        }
    }

    @Override
    public void addSplits(List<LanceSplitV2> splits) {
        LOG.debug("Adding {} splits", splits.size());
        pendingSplits.addAll(splits);
    }

    @Override
    public void notifyNoMoreSplits() {
        LOG.debug("No more splits will be assigned");
        noMoreSplits = true;
    }

    @Override
    public List<LanceSplitV2> snapshotState(long checkpointId) {
        // Return unprocessed splits so they can be reassigned on recovery
        return new java.util.ArrayList<>(pendingSplits);
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return availability;
    }

    @Override
    public void close() throws Exception {
        closeCurrentSplit();
        if (dataset != null) {
            try {
                dataset.close();
            } catch (Exception e) {
                LOG.warn("Error closing Lance dataset", e);
            }
            dataset = null;
        }
        if (ownsAllocator) {
            try {
                allocator.close();
            } catch (Exception e) {
                LOG.warn("Error closing allocator", e);
            }
        }
    }
}

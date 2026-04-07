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

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link SimpleVersionedSerializer} for {@link LanceEnumeratorState}.
 *
 * <p>Wire format (version 1):
 * <pre>
 *   [unassignedCount: 4 bytes int]
 *   [split_0 ... split_N: serialized via LanceSplitSerializer]
 *   [pendingCount: 4 bytes int]
 *   [split_0 ... split_M: serialized via LanceSplitSerializer]
 * </pre>
 */
public class LanceEnumeratorStateSerializer implements SimpleVersionedSerializer<LanceEnumeratorState> {

    private static final int VERSION = 1;
    private final LanceSplitSerializer splitSerializer = new LanceSplitSerializer();

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(LanceEnumeratorState state) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(baos)) {
            writeSplitList(out, state.getUnassignedSplits());
            writeSplitList(out, state.getPendingSplits());
        }
        return baos.toByteArray();
    }

    @Override
    public LanceEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION) {
            throw new IOException(
                    "Unknown LanceEnumeratorState serializer version: " + version
                            + ". Supported: " + VERSION);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            List<LanceSplitV2> unassigned = readSplitList(in);
            List<LanceSplitV2> pending = readSplitList(in);
            return new LanceEnumeratorState(unassigned, pending);
        }
    }

    private void writeSplitList(DataOutputStream out, List<LanceSplitV2> splits) throws IOException {
        out.writeInt(splits.size());
        for (LanceSplitV2 split : splits) {
            byte[] splitBytes = splitSerializer.serialize(split);
            out.writeInt(splitBytes.length);
            out.write(splitBytes);
        }
    }

    private List<LanceSplitV2> readSplitList(DataInputStream in) throws IOException {
        int count = in.readInt();
        List<LanceSplitV2> splits = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int splitLen = in.readInt();
            byte[] splitBytes = new byte[splitLen];
            in.readFully(splitBytes);
            splits.add(splitSerializer.deserialize(splitSerializer.getVersion(), splitBytes));
        }
        return splits;
    }
}

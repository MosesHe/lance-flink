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

/**
 * {@link SimpleVersionedSerializer} for {@link LanceSplitV2}.
 *
 * <p>Wire format (version 1):
 * <pre>
 *   [fragmentId: 4 bytes int]
 *   [rowCount: 8 bytes long]
 *   [pathLen: 4 bytes int]
 *   [path: pathLen bytes UTF-8]
 * </pre>
 */
public class LanceSplitSerializer implements SimpleVersionedSerializer<LanceSplitV2> {

    private static final int VERSION = 1;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(LanceSplitV2 split) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(split.getFragmentId());
            out.writeLong(split.getRowCount());
            byte[] pathBytes = split.getDatasetPath().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            out.writeInt(pathBytes.length);
            out.write(pathBytes);
        }
        return baos.toByteArray();
    }

    @Override
    public LanceSplitV2 deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION) {
            throw new IOException(
                    "Unknown LanceSplitV2 serializer version: " + version
                            + ". Supported: " + VERSION);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            int fragmentId = in.readInt();
            long rowCount = in.readLong();
            int pathLen = in.readInt();
            byte[] pathBytes = new byte[pathLen];
            in.readFully(pathBytes);
            String datasetPath = new String(pathBytes, java.nio.charset.StandardCharsets.UTF_8);
            return new LanceSplitV2(fragmentId, datasetPath, rowCount);
        }
    }
}

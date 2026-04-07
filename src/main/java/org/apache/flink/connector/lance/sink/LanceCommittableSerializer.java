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

import org.apache.flink.core.io.SimpleVersionedSerializer;

import com.lancedb.lance.FragmentMetadata;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link SimpleVersionedSerializer} for {@link LanceCommittable}.
 *
 * <p>Uses Java object serialization to persist the committable across checkpoints.
 * {@link FragmentMetadata} implements {@link java.io.Serializable} in lance-core 0.39.0,
 * making this straightforward. The format is:
 * <pre>
 *   [UTF datasetPath] [int fragmentCount] [FragmentMetadata...] (Java serialization)
 * </pre>
 *
 * <p>Version history:
 * <ul>
 *   <li>Version 1 (current): Initial implementation using Java serialization.
 * </ul>
 */
public class LanceCommittableSerializer implements SimpleVersionedSerializer<LanceCommittable> {

    private static final int CURRENT_VERSION = 1;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(LanceCommittable committable) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeUTF(committable.getDatasetPath());
            oos.writeUTF(committable.getSchemaJson());
            List<FragmentMetadata> fragments = committable.getFragments();
            oos.writeInt(fragments.size());
            for (FragmentMetadata fragment : fragments) {
                oos.writeObject(fragment);
            }
            oos.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public LanceCommittable deserialize(int version, byte[] serialized) throws IOException {
        if (version != CURRENT_VERSION) {
            throw new IOException(
                    "Unsupported LanceCommittable version: " + version
                            + ". Supported version: " + CURRENT_VERSION);
        }
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            String datasetPath = ois.readUTF();
            String schemaJson = ois.readUTF();
            int count = ois.readInt();
            List<FragmentMetadata> fragments = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                fragments.add((FragmentMetadata) ois.readObject());
            }
            return new LanceCommittable(datasetPath, fragments, schemaJson);
        } catch (ClassNotFoundException e) {
            throw new IOException("Failed to deserialize FragmentMetadata", e);
        }
    }
}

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
package org.apache.cassandra.repair.messages;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.replication.CoordinatorLogId;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.Offsets;
import org.apache.cassandra.replication.Version;
import org.apache.cassandra.replication.VersionedSerializer;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.CollectionSerializers;

/**
 * Response from a participant to a {@link MutationTrackingSyncRequest}. Contains the
 * participant's current witnessed offsets for each shard overlapping the requested ranges.
 * These offsets are captured after the request is received, establishing a happens-before
 * relationship with the repair start.
 */
public class MutationTrackingSyncResponse extends RepairMessage
{
    /** Per-shard witnessed offsets: shard key -> (logId -> offsets) */
    public final Map<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> offsetsByShard;

    public MutationTrackingSyncResponse(RepairJobDesc desc,
                                        Map<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> offsetsByShard)
    {
        super(desc);
        Objects.requireNonNull(offsetsByShard);
        this.offsetsByShard = offsetsByShard;
    }

    @Override
    public boolean equals(Object o)
    {
        if (!(o instanceof MutationTrackingSyncResponse))
            return false;
        MutationTrackingSyncResponse other = (MutationTrackingSyncResponse) o;
        return Objects.equals(desc, other.desc)
               && Objects.equals(offsetsByShard, other.offsetsByShard);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(desc, offsetsByShard);
    }

    @Override
    public String toString()
    {
        return "MutationTrackingSyncResponse{" +
               "desc=" + desc +
               ", shardCount=" + offsetsByShard.size() +
               '}';
    }

    private static final IVersionedSerializer<Map<CoordinatorLogId, Offsets.Immutable>> offsetsMapSerializer =
        IVersionedSerializer.from(CollectionSerializers.newMapSerializer(CoordinatorLogId.serializer, Offsets.serializer));

    private static Map<Range<Token>, Map<CoordinatorLogId, Offsets.Immutable>> mergedByRange(
        Map<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> offsetsByShard)
    {
        Map<Range<Token>, Map<CoordinatorLogId, Offsets.Immutable>> merged = new LinkedHashMap<>();
        offsetsByShard.forEach((key, offsets) -> merged.computeIfAbsent(key.range, r -> new HashMap<>()).putAll(offsets));
        return merged;
    }

    @SuppressWarnings("unchecked")
    public static final VersionedSerializer<MutationTrackingSyncResponse> serializer = new VersionedSerializer<>()
    {
        @Override
        public void serialize(MutationTrackingSyncResponse response, DataOutputPlus out, Version version) throws IOException
        {
            RepairJobDesc.serializer.serialize(response.desc, out, version.messagingVersion());
            if (version.isAtLeast(Version.V2))
            {
                out.writeUnsignedVInt32(response.offsetsByShard.size());
                for (Map.Entry<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> entry : response.offsetsByShard.entrySet())
                {
                    AbstractBounds.tokenSerializer.serialize(entry.getKey().range, out, version.messagingVersion());
                    out.writeUnsignedVInt(entry.getKey().sinceEpoch);
                    offsetsMapSerializer.serialize(entry.getValue(), out, version.messagingVersion());
                }
            }
            else
            {
                CollectionSerializers.serializeMap(
                    (Map<AbstractBounds<Token>, Map<CoordinatorLogId, Offsets.Immutable>>) (Map<?, ?>) mergedByRange(response.offsetsByShard),
                    out, version.messagingVersion(), AbstractBounds.tokenSerializer, offsetsMapSerializer
                );
            }
        }

        @Override
        public MutationTrackingSyncResponse deserialize(DataInputPlus in, Version version) throws IOException
        {
            RepairJobDesc desc = RepairJobDesc.serializer.deserialize(in, version.messagingVersion());
            Map<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> offsetsByShard = new LinkedHashMap<>();
            if (version.isAtLeast(Version.V2))
            {
                int size = in.readUnsignedVInt32();
                for (int i = 0; i < size; i++)
                {
                    Range<Token> range = (Range<Token>) AbstractBounds.tokenSerializer.deserialize(in, IPartitioner.global(), version.messagingVersion());
                    long sinceEpoch = in.readUnsignedVInt();
                    offsetsByShard.put(new ShardKey(range, sinceEpoch), offsetsMapSerializer.deserialize(in, version.messagingVersion()));
                }
            }
            else
            {
                Map<AbstractBounds<Token>, Map<CoordinatorLogId, Offsets.Immutable>> raw =
                    CollectionSerializers.deserializeMap(in, version.messagingVersion(), AbstractBounds.tokenSerializer, offsetsMapSerializer);
                raw.forEach((range, offsets) -> offsetsByShard.put(new ShardKey((Range<Token>) range, Epoch.EMPTY.getEpoch()), offsets));
            }
            return new MutationTrackingSyncResponse(desc, offsetsByShard);
        }

        @Override
        public long serializedSize(MutationTrackingSyncResponse response, Version version)
        {
            long size = RepairJobDesc.serializer.serializedSize(response.desc, version.messagingVersion());
            if (version.isAtLeast(Version.V2))
            {
                size += TypeSizes.sizeofUnsignedVInt(response.offsetsByShard.size());
                for (Map.Entry<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> entry : response.offsetsByShard.entrySet())
                {
                    size += AbstractBounds.tokenSerializer.serializedSize(entry.getKey().range, version.messagingVersion());
                    size += TypeSizes.sizeofUnsignedVInt(entry.getKey().sinceEpoch);
                    size += offsetsMapSerializer.serializedSize(entry.getValue(), version.messagingVersion());
                }
            }
            else
            {
                size += CollectionSerializers.serializedMapSize(
                            (Map<AbstractBounds<Token>, Map<CoordinatorLogId, Offsets.Immutable>>) (Map<?, ?>) mergedByRange(response.offsetsByShard),
                            version.messagingVersion(), AbstractBounds.tokenSerializer, offsetsMapSerializer
                        );
            }
            return size;
        }
    };
}

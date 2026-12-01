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

package org.apache.cassandra.service.paxos;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.replication.CoordinatorLogId;
import org.apache.cassandra.replication.MutationId;
import org.apache.cassandra.utils.NullableSerializer;

import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.service.paxos.Ballot.Flag.NONE;
import static org.apache.cassandra.service.paxos.BallotGenerator.Global.atUnixMicros;
import static org.assertj.core.api.Assertions.assertThat;

public class PrepareRefreshForwardResponseTest
{
    private static final MutationId ID = new MutationId(CoordinatorLogId.asLong(7, 3), MutationId.sequenceId(11, 13));
    private static final long SHARD_EPOCH = 300L;

    private static Ballot ballot;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        ballot = atUnixMicros(1_000_000L, NONE);
    }

    @Test
    public void shardEpochRoundTrips() throws IOException
    {
        for (PrepareRefreshForwardResponse response : new PrepareRefreshForwardResponse[]{
            new PrepareRefreshForwardResponse(ID, SHARD_EPOCH),
            new PrepareRefreshForwardResponse(ID, SHARD_EPOCH, 2, ballot),
            new PrepareRefreshForwardResponse(ID, SHARD_EPOCH, 1, null) })
        {
            ByteBuffer bytes = serialize(response);
            assertThat(flags(bytes) & PrepareRefreshForwardResponse.HAS_SHARD_EPOCH).isNotZero();
            assertThat(bytes).isNotEqualTo(serialize(withoutShardEpoch(response)));

            PrepareRefreshForwardResponse decoded = deserialize(bytes);
            assertThat(decoded.mutationId).isEqualTo(ID);
            assertThat(decoded.shardEpoch).isEqualTo(SHARD_EPOCH);
            assertThat(decoded.targetIndex).isEqualTo(response.targetIndex);
            assertThat(decoded.supersededBy).isEqualTo(response.supersededBy);
        }
    }

    @Test
    public void withoutShardEpochRoundTrips() throws IOException
    {
        PrepareRefreshForwardResponse decoded = deserialize(serialize(new PrepareRefreshForwardResponse(ID, Mutation.NO_SHARD_EPOCH, 2, ballot)));
        assertThat(decoded.mutationId).isEqualTo(ID);
        assertThat(decoded.shardEpoch).isEqualTo(Mutation.NO_SHARD_EPOCH);
        assertThat(decoded.targetIndex).isEqualTo(2);
        assertThat(decoded.supersededBy).isEqualTo(ballot);

        decoded = deserialize(serialize(new PrepareRefreshForwardResponse(ID, Mutation.NO_SHARD_EPOCH)));
        assertThat(decoded.shardEpoch).isEqualTo(Mutation.NO_SHARD_EPOCH);
        assertThat(decoded.targetIndex).isNull();
        assertThat(decoded.supersededBy).isNull();
    }

    @Test
    public void withoutShardEpochMatchesPreV2Format() throws IOException
    {
        assertThat(serialize(new PrepareRefreshForwardResponse(ID, Mutation.NO_SHARD_EPOCH, 2, ballot)))
            .isEqualTo(preV2Serialize(ID, 2, ballot));
        assertThat(serialize(new PrepareRefreshForwardResponse(ID, Mutation.NO_SHARD_EPOCH, 0, null)))
            .isEqualTo(preV2Serialize(ID, 0, null));
        assertThat(serialize(new PrepareRefreshForwardResponse(ID, Mutation.NO_SHARD_EPOCH)))
            .isEqualTo(preV2Serialize(ID, null, null));
    }

    private static PrepareRefreshForwardResponse withoutShardEpoch(PrepareRefreshForwardResponse response)
    {
        return response.targetIndex == null
             ? new PrepareRefreshForwardResponse(response.mutationId, Mutation.NO_SHARD_EPOCH)
             : new PrepareRefreshForwardResponse(response.mutationId, Mutation.NO_SHARD_EPOCH, response.targetIndex, response.supersededBy);
    }

    private static int flags(ByteBuffer bytes)
    {
        return bytes.get(bytes.position() + (int) MutationId.serializer.serializedSize(ID)) & 0xff;
    }

    private static ByteBuffer serialize(PrepareRefreshForwardResponse response) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PrepareRefreshForwardResponse.serializer.serialize(response, out, current_version);
            ByteBuffer bytes = out.asNewBuffer();
            assertThat((long) bytes.remaining()).isEqualTo(PrepareRefreshForwardResponse.serializer.serializedSize(response, current_version));
            return bytes;
        }
    }

    private static PrepareRefreshForwardResponse deserialize(ByteBuffer bytes) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes.duplicate(), true))
        {
            PrepareRefreshForwardResponse response = PrepareRefreshForwardResponse.serializer.deserialize(in, current_version);
            assertThat(in.available()).isZero();
            return response;
        }
    }

    private static ByteBuffer preV2Serialize(MutationId id, Integer targetIndex, Ballot supersededBy) throws IOException
    {
        IVersionedSerializer<Ballot> nullableBallot = NullableSerializer.wrap(Ballot.Serializer.instance);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            MutationId.serializer.serialize(id, out);
            out.writeBoolean(targetIndex != null);
            if (targetIndex != null)
            {
                out.writeUnsignedVInt32(targetIndex);
                nullableBallot.serialize(supersededBy, out, current_version);
            }
            return out.asNewBuffer();
        }
    }
}

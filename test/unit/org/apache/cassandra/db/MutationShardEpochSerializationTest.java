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
package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import com.google.common.base.Strings;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.replication.CoordinatorLogId;
import org.apache.cassandra.replication.MutationId;
import org.apache.cassandra.replication.Version;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.net.MessagingService.VERSION_60;
import static org.apache.cassandra.net.MessagingService.VERSION_61;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MutationShardEpochSerializationTest
{
    private static final String KEYSPACE = "mutation_shard_epoch_ks";
    private static final String TABLE1 = "t1";
    private static final String TABLE2 = "t2";
    private static final String KEY = "key1";

    private static final MutationId ID = new MutationId(CoordinatorLogId.asLong(7, 3), MutationId.sequenceId(11, 13));
    private static final long SHARD_EPOCH = 300L;

    private Version originalClusterSafeVersion;

    @BeforeClass
    public static void setUpClass()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE2));
    }

    @Before
    public void rememberClusterSafeVersion()
    {
        originalClusterSafeVersion = Version.getClusterSafeVersion();
    }

    @After
    public void restoreClusterSafeVersion()
    {
        Version.setClusterSafeVersion(originalClusterSafeVersion);
    }

    @Test
    public void shardEpochRoundTrips() throws IOException
    {
        for (Mutation mutation : new Mutation[]{ singleTable(), multiTable() })
        {
            Mutation withEpoch = mutation.withMutationIdAndShardEpoch(ID, SHARD_EPOCH);
            ByteBuffer bytes = serialize(withEpoch, VERSION_61);
            assertThat((long) bytes.remaining()).isEqualTo(Mutation.serializer.serializedSize(withEpoch, VERSION_61));
            assertThat(bytes.get(0) & Mutation.HAS_MUTATION_ID).isEqualTo(Mutation.HAS_MUTATION_ID);
            assertThat(bytes.get(0) & Mutation.HAS_SHARD_EPOCH).isEqualTo(Mutation.HAS_SHARD_EPOCH);

            Mutation decoded = deserialize(bytes, VERSION_61);
            assertThat(decoded.id()).isEqualTo(ID);
            assertThat(decoded.hasShardEpoch()).isTrue();
            assertThat(decoded.shardEpoch()).isEqualTo(SHARD_EPOCH);
            assertThat(decoded.getTableIds()).containsExactlyInAnyOrderElementsOf(withEpoch.getTableIds());
            assertThat(serialize(decoded, VERSION_61)).isEqualTo(bytes);

            ByteBuffer withoutEpoch = serialize(mutation.withMutationIdAndShardEpoch(ID, Mutation.NO_SHARD_EPOCH), VERSION_61);
            assertThat(bytes.remaining()).isGreaterThan(withoutEpoch.remaining());
            assertThat(withoutEpoch.get(0) & Mutation.HAS_SHARD_EPOCH).isZero();
            assertThat(deserialize(withoutEpoch, VERSION_61).hasShardEpoch()).isFalse();
        }
    }

    @Test
    public void serializationIsIndependentOfClusterSafeVersion() throws IOException
    {
        Mutation base = singleTable();
        Mutation[] mutations = { base.withMutationIdAndShardEpoch(MutationId.none(), Mutation.NO_SHARD_EPOCH),
                                 base.withMutationIdAndShardEpoch(ID, Mutation.NO_SHARD_EPOCH),
                                 base.withMutationIdAndShardEpoch(ID, SHARD_EPOCH) };

        Version.setClusterSafeVersion(Version.V1);
        ByteBuffer[] onV1 = new ByteBuffer[mutations.length];
        for (int i = 0; i < mutations.length; i++)
            onV1[i] = serialize(copy(mutations[i]), VERSION_61);

        Version.setClusterSafeVersion(Version.V2);
        for (int i = 0; i < mutations.length; i++)
            assertThat(serialize(copy(mutations[i]), VERSION_61)).isEqualTo(onV1[i]);

        assertThat(onV1[2].get(0) & Mutation.HAS_SHARD_EPOCH).isEqualTo(Mutation.HAS_SHARD_EPOCH);
    }

    @Test
    public void shardEpochIsNotSerializedBeforeVersion61() throws IOException
    {
        Mutation base = singleTable();
        Mutation withEpoch = base.withMutationIdAndShardEpoch(ID, SHARD_EPOCH);
        ByteBuffer bytes = serialize(withEpoch, VERSION_60);
        assertThat((long) bytes.remaining()).isEqualTo(Mutation.serializer.serializedSize(withEpoch, VERSION_60));
        assertThat(bytes.get(0) & (Mutation.HAS_MUTATION_ID | Mutation.HAS_SHARD_EPOCH)).isZero();
        assertThat(serialize(base.withMutationIdAndShardEpoch(MutationId.none(), Mutation.NO_SHARD_EPOCH), VERSION_60)).isEqualTo(bytes);

        Mutation decoded = deserialize(bytes, VERSION_60);
        assertThat(decoded.id().isNone()).isTrue();
        assertThat(decoded.hasShardEpoch()).isFalse();
    }

    @Test
    public void partialDeserializationSkipsShardEpoch() throws IOException
    {
        Mutation withEpoch = multiTable().withMutationIdAndShardEpoch(ID, SHARD_EPOCH);
        ByteBuffer bytes = serialize(withEpoch, VERSION_61);
        assertThat(bytes.get(0) & Mutation.HAS_SHARD_EPOCH).isEqualTo(Mutation.HAS_SHARD_EPOCH);

        TableMetadata t1 = Schema.instance.getTableMetadata(KEYSPACE, TABLE1);
        TableMetadata t2 = Schema.instance.getTableMetadata(KEYSPACE, TABLE2);

        try (DataInputBuffer in = new DataInputBuffer(bytes.duplicate(), true))
        {
            assertThat(Mutation.serializer.deserializeFirstTableId(in, VERSION_61, DeserializationHelper.Flag.LOCAL))
                .isIn(t1.id, t2.id);
        }

        try (DataInputBuffer in = new DataInputBuffer(bytes.duplicate(), true))
        {
            Pair<DecoratedKey, TableMetadata> keyAndMetadata =
                Mutation.serializer.deserializeKeyAndTableMetadata(in, VERSION_61, DeserializationHelper.Flag.LOCAL);
            assertThat(keyAndMetadata.left).isEqualTo(withEpoch.key());
            assertThat(keyAndMetadata.right.id).isIn(t1.id, t2.id);
        }

        assertThat(Mutation.serializer.deserializeKeyForTable(t1.id, bytes.duplicate(), VERSION_61, DeserializationHelper.Flag.LOCAL))
            .isEqualTo(withEpoch.key());
        assertThat(Mutation.serializer.deserializeKeyForTable(t2.id, bytes.duplicate(), VERSION_61, DeserializationHelper.Flag.LOCAL))
            .isEqualTo(withEpoch.key());
    }

    @Test
    public void uncachedSerializationIsUnaffectedByClusterSafeVersionChange() throws IOException
    {
        int limit = CassandraRelevantProperties.CACHEABLE_MUTATION_SIZE_LIMIT.getInt();
        TableMetadata t1 = Schema.instance.getTableMetadata(KEYSPACE, TABLE1);
        Mutation large = new RowUpdateBuilder(t1, 0, KEY).clustering("c")
                                                         .add("val", Strings.repeat("x", limit + 1))
                                                         .build()
                                                         .withMutationIdAndShardEpoch(ID, SHARD_EPOCH);

        Version.setClusterSafeVersion(Version.V1);
        long size = Mutation.serializer.serializedSize(large, VERSION_61);
        assertThat(size).isGreaterThan(limit);

        Version.setClusterSafeVersion(Version.V2);
        ByteBuffer bytes = serialize(large, VERSION_61);
        assertThat((long) bytes.remaining()).isEqualTo(size);
        assertThat(bytes.get(0) & Mutation.HAS_SHARD_EPOCH).isEqualTo(Mutation.HAS_SHARD_EPOCH);
        assertThat(deserialize(bytes, VERSION_61).shardEpoch()).isEqualTo(SHARD_EPOCH);
    }

    @Test
    public void shardEpochIsCarriedOverByCopies()
    {
        TableMetadata t1 = Schema.instance.getTableMetadata(KEYSPACE, TABLE1);
        Mutation withEpoch = multiTable().withMutationIdAndShardEpoch(ID, SHARD_EPOCH);

        Mutation filtered = withEpoch.filter(t1.id::equals);
        assertThat(filtered).isNotSameAs(withEpoch);
        assertThat(filtered.id()).isEqualTo(ID);
        assertThat(filtered.shardEpoch()).isEqualTo(SHARD_EPOCH);

        Mutation.PartitionUpdateCollector collector =
            new Mutation.PartitionUpdateCollector(withEpoch.id(), withEpoch.shardEpoch(), KEYSPACE, withEpoch.key());
        withEpoch.getPartitionUpdates().forEach(collector::add);
        assertThat(collector.build().shardEpoch()).isEqualTo(SHARD_EPOCH);
    }

    @Test
    public void shardEpochRequiresMutationId()
    {
        PotentialTxnConflicts disallow = PotentialTxnConflicts.DISALLOW;
        Mutation mutation = singleTable();

        assertThatThrownBy(() -> mutation.withMutationIdAndShardEpoch(MutationId.none(), SHARD_EPOCH))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> mutation.withMutationIdAndShardEpoch(ID, -1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Mutation(MutationId.none(), SHARD_EPOCH, mutation.getOnlyUpdate(), disallow))
            .isInstanceOf(IllegalArgumentException.class);

        assertThat(mutation.withMutationIdAndShardEpoch(MutationId.none(), Mutation.NO_SHARD_EPOCH).hasShardEpoch()).isFalse();
        assertThat(mutation.withMutationIdAndShardEpoch(ID, Mutation.NO_SHARD_EPOCH).hasShardEpoch()).isFalse();
    }

    private static Mutation singleTable()
    {
        TableMetadata t1 = Schema.instance.getTableMetadata(KEYSPACE, TABLE1);
        return new RowUpdateBuilder(t1, 0, KEY).clustering("c").add("val", "v1").build();
    }

    private static Mutation multiTable()
    {
        TableMetadata t1 = Schema.instance.getTableMetadata(KEYSPACE, TABLE1);
        TableMetadata t2 = Schema.instance.getTableMetadata(KEYSPACE, TABLE2);
        Mutation m1 = new RowUpdateBuilder(t1, 0, KEY).clustering("c").add("val", "v1").build();
        Mutation m2 = new RowUpdateBuilder(t2, 0, KEY).clustering("c").add("val", "v2").build();
        return Mutation.merge(List.of(m1, m2));
    }

    private static Mutation copy(Mutation mutation)
    {
        return mutation.withMutationIdAndShardEpoch(mutation.id(), mutation.shardEpoch());
    }

    private static ByteBuffer serialize(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.asNewBuffer();
        }
    }

    private static Mutation deserialize(ByteBuffer bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes.duplicate(), true))
        {
            Mutation mutation = Mutation.serializer.deserialize(in, version);
            assertThat(in.available()).isZero();
            return mutation;
        }
    }
}

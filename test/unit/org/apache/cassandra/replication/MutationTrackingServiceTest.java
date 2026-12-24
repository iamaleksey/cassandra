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
package org.apache.cassandra.replication;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

import com.google.common.collect.ImmutableMap;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.UnknownShardException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.SymmetricRemoteSyncTask;
import org.apache.cassandra.repair.SyncTask;
import org.apache.cassandra.repair.SyncTasks;
import org.apache.cassandra.replication.MutationTrackingService.KeyspaceShards;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.MutationTrackingShards.ShardValue;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.replication.MutationTrackingService.TestAccess.createTestKeyspaceShards;
import static org.apache.cassandra.replication.MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class MutationTrackingServiceTest
{
    private static final String TEST_KEYSPACE = "test_ks";
    private static final String TEST_TABLE = "test_table";
    private static final InetAddressAndPort LOCAL = InetAddressAndPort.getByNameUnchecked("127.0.0.1");
    private static final InetAddressAndPort REMOTE = InetAddressAndPort.getByNameUnchecked("127.0.0.2");

    @BeforeClass
    public static void setup() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(TEST_KEYSPACE, KeyspaceParams.simple(1, ReplicationType.tracked), SchemaLoader.standardCFMD(TEST_KEYSPACE, TEST_TABLE));
    }

    @Test
    public void testAlignToShardBoundariesSingleTaskWithinSingleShard()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Create a single shard covering a-z
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "z"));
        KeyspaceShards shards =
        createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Input task completely within the shard
        List<SyncTask> inputTasks = Collections.singletonList(createSyncTask(range("d", "m")));

        Keyspace keyspace = Keyspace.open(TEST_KEYSPACE);
        SyncTasks result = service.alignToShardBoundaries(keyspace, inputTasks);

        // Should have one shard entry
        AtomicInteger entries = new AtomicInteger(0);
        result.apply((shardedTask) -> entries.incrementAndGet());
        assertEquals(1, entries.get());

        // Get all tasks from the result
        List<SyncTask> allTasks = new ArrayList<>();
        result.apply((shardedTask) -> allTasks.add(shardedTask.task));

        assertEquals(1, allTasks.size());

        SyncTask resultTask = allTasks.get(0);
        assertEquals(1, resultTask.rangesToSync.size());
        assertTrue(resultTask.rangesToSync.contains(range("d", "m")));

        // Should have a transfer ID assigned
        assertNotNull(resultTask.getTransferId());
    }

    @Test
    public void testAlignToShardBoundariesSingleTaskSpanningMultipleShards()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Create two shards
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "m"));
        shardRanges.add(range("m", "z"));
        KeyspaceShards shards =
        createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Input task spans both shards
        List<SyncTask> inputTasks = Collections.singletonList(createSyncTask(range("d", "s")));

        Keyspace keyspace = Keyspace.open(TEST_KEYSPACE);
        SyncTasks result = service.alignToShardBoundaries(keyspace, inputTasks);

        // Should be split into two shard entries
        AtomicInteger entries = new AtomicInteger(0);
        result.apply((shardedTask) -> entries.incrementAndGet());
        assertEquals(2, entries.get());

        // Collect all ranges from all tasks
        Set<Range<Token>> allRanges = new HashSet<>();
        result.apply((shardedTask) -> allRanges.addAll(shardedTask.task.rangesToSync));

        // Should contain the two split pieces
        assertEquals(2, allRanges.size());
        assertTrue(allRanges.contains(range("d", "m")));
        assertTrue(allRanges.contains(range("m", "s")));
    }

    @Test
    public void testAlignToShardBoundariesMultipleTasksAcrossMultipleShards()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Create three shards
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "h"));
        shardRanges.add(range("h", "p"));
        shardRanges.add(range("p", "z"));
        KeyspaceShards shards =
        createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Multiple tasks, some spanning shards
        List<SyncTask> inputTasks = Arrays.asList(
        createSyncTask(range("b", "e")),  // Within shard 1
        createSyncTask(range("f", "j")),  // Spans shard 1 and 2
        createSyncTask(range("q", "s"))   // Within shard 3
        );

        Keyspace keyspace = Keyspace.open(TEST_KEYSPACE);
        SyncTasks result = service.alignToShardBoundaries(keyspace, inputTasks);

        // Should have 4 entries (one per sync task)
        AtomicInteger entries = new AtomicInteger(0);
        result.apply((shardedTask) -> entries.incrementAndGet());
        assertEquals(4, entries.get());

        // Collect all ranges from all tasks
        Set<Range<Token>> allRanges = new HashSet<>();
        result.apply((shardedTask) -> allRanges.addAll(shardedTask.task.rangesToSync));

        // Should have split ranges: b-e, f-h (shard 1), h-j (shard 2), q-s (shard 3)
        assertTrue(allRanges.contains(range("b", "e")));
        assertTrue(allRanges.contains(range("f", "h")));
        assertTrue(allRanges.contains(range("h", "j")));
        assertTrue(allRanges.contains(range("q", "s")));
    }

    @Test
    public void testAlignToShardBoundariesTaskWithMultipleRangesSpanningShards()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Create two shards
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "m"));
        shardRanges.add(range("m", "z"));
        KeyspaceShards shards =
        createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Single task with multiple ranges spanning both shards
        List<Range<Token>> ranges = Arrays.asList(
        range("b", "e"),  // Shard 1
        range("f", "p")   // Spans both shards
        );

        SyncTask task = createSyncTask(ranges, LOCAL, REMOTE);
        List<SyncTask> inputTasks = Collections.singletonList(task);

        Keyspace keyspace = Keyspace.open(TEST_KEYSPACE);
        SyncTasks result = service.alignToShardBoundaries(keyspace, inputTasks);

        // Should be split into two shard entries
        AtomicInteger entries = new AtomicInteger(0);
        result.forEach((shardedTask) -> entries.incrementAndGet());
        assertEquals(2, entries.get());

        // Collect all ranges
        Set<Range<Token>> allRanges = new HashSet<>();
        result.forEach((shardedTask) -> allRanges.addAll(shardedTask.rangesToSync));

        // Should have: b-e, f-m (shard 1), m-p (shard 2)
        assertTrue(allRanges.contains(range("b", "e")));
        assertTrue(allRanges.contains(range("f", "m")));
        assertTrue(allRanges.contains(range("m", "p")));
    }

    @Test
    public void testAlignToShardBoundariesPreservesTaskType()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Create two shards
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "m"));
        shardRanges.add(range("m", "z"));
        KeyspaceShards shards =
        createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Task spanning both shards
        List<SyncTask> inputTasks = Collections.singletonList(createSyncTask(range("d", "s")));

        Keyspace keyspace = Keyspace.open(TEST_KEYSPACE);
        SyncTasks result = service.alignToShardBoundaries(keyspace, inputTasks);

        // All resulting tasks should be the same type as the input
        result.apply((shardedTask) -> assertTrue("Task should be SymmetricRemoteSyncTask", shardedTask.task instanceof SymmetricRemoteSyncTask));
    }

    @Test
    public void testAlignToShardBoundariesOnlyUsesActiveShards()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        AtomicInteger hostLogId = new AtomicInteger(0);
        LongSupplier logId = () -> CoordinatorLogId.asLong(1, hostLogId.getAndIncrement());
        Participants participants = new Participants(List.of(1));

        Shard sealed = shard(1L, range("a", "z"), participants, logId, ShardState.SEALED);
        Shard sealing = shard(2L, range("a", "m"), participants, logId, ShardState.SEALING);
        Shard disabled = shard(2L, range("m", "z"), participants, logId, ShardState.DISABLED);
        Shard activeLeft = shard(3L, range("a", "m"), participants, logId, ShardState.ACTIVE);
        Shard activeRight = shard(3L, range("m", "z"), participants, logId, ShardState.ACTIVE);

        KeyspaceShards shards = createTestKeyspaceShards(TEST_KEYSPACE, List.of(sealed, sealing, disabled, activeLeft, activeRight));
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        List<SyncTask> inputTasks = Collections.singletonList(createSyncTask(range("d", "s")));
        SyncTasks result = service.alignToShardBoundaries(Keyspace.open(TEST_KEYSPACE), inputTasks);

        List<SyncTasks.ShardedSyncTask> sharded = new ArrayList<>();
        result.apply(sharded::add);
        assertEquals(2, sharded.size());

        Set<Range<Token>> allRanges = new HashSet<>();
        for (SyncTasks.ShardedSyncTask task : sharded)
        {
            assertEquals(3L, task.sinceEpoch);
            allRanges.addAll(task.task.rangesToSync);
        }
        assertEquals(Set.of(range("d", "m"), range("m", "s")), allRanges);
    }

    private static Shard shard(long sinceEpoch, Range<Token> range, Participants participants, LongSupplier logId, ShardState state)
    {
        Shard shard = new Shard(1, TEST_KEYSPACE, sinceEpoch, range, participants, logId, (s, l) -> {});
        shard.setState(state);
        return shard;
    }

    @Test
    public void testOffsetsForAKeyspaceThatNoLongerExistsAreDropped()
    {
        String dropped = "keyspace_this_node_drops";
        SchemaLoader.createKeyspace(dropped, KeyspaceParams.simple(1, ReplicationType.tracked), SchemaLoader.standardCFMD(dropped, TEST_TABLE));

        MutationTrackingService service = MutationTrackingService.TestAccess.create();
        ClusterMetadata created = ClusterMetadata.current();
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, created);
        assertNotNull(MutationTrackingService.TestAccess.getKeyspaceShards(service, dropped));
        assertTrue(MutationTrackingService.TestAccess.countLogsFor(service, dropped) > 0);

        SchemaTestUtil.dropKeyspaceIfExist(dropped, true);
        ClusterMetadata afterDrop = ClusterMetadata.current();
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, afterDrop);

        CoordinatorLogId logId = CoordinatorLogId.fromLong(CoordinatorLogId.asLong(1, 1));
        Offsets.Immutable offsets = new Offsets.Immutable(logId, new int[]{ 1, 1 });
        Range<Token> range = range("a", "z");

        service.updateReplicatedOffsets(dropped, 1L, range, Collections.singletonList(offsets), true, REMOTE);

        assertNull(MutationTrackingService.TestAccess.getKeyspaceShards(service, dropped));
        assertEquals(0, MutationTrackingService.TestAccess.countLogsFor(service, dropped));
    }

    @Test
    public void testExistingShardFollowsTCMFromActiveToSealingToSealed()
    {
        String ks = "mirror_sealing_ks";
        Participants participants = localParticipants();
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey original = new ShardKey(range("a", "z"), e1);
        ClusterMetadata m1 = withShards(base, ks, Map.of(original, new ShardValue(participants)));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m1);

        Shard shard = shard(service, ks, original);
        assertEquals(ShardState.ACTIVE, shard.state());
        assertNotNull(shard.currentLocalLog());
        Set<CoordinatorLogId> originalLogs = logIds(shard);
        assertIndexed(service, shard);

        long e2 = m1.nextEpoch().getEpoch();
        ShardKey left = new ShardKey(range("a", "m"), e2);
        ShardKey right = new ShardKey(range("m", "z"), e2);
        ShardValue sealing = new ShardValue(participants).asSealing(e2);
        ClusterMetadata m2 = withShards(m1, ks, Map.of(original, sealing,
                                                       left, new ShardValue(participants),
                                                       right, new ShardValue(participants)));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m2);

        assertSame(shard, shard(service, ks, original));
        assertEquals(ShardState.SEALING, shard.state());
        assertTrue(shard.isDrained());
        assertEquals(originalLogs, logIds(shard));
        assertIndexed(service, shard);

        Shard leftShard = shard(service, ks, left);
        Shard rightShard = shard(service, ks, right);
        assertEquals(ShardState.ACTIVE, leftShard.state());
        assertEquals(ShardState.ACTIVE, rightShard.state());
        assertIndexed(service, leftShard);
        assertIndexed(service, rightShard);

        MutationId id = service.nextMutationId(ks, tk("c")).id;
        assertSame(leftShard, service.getShard(id.asLogId()));
        service.completeLocalWrite(id);

        long e3 = m2.nextEpoch().getEpoch();
        ClusterMetadata m3 = withShards(m2, ks, Map.of(original, sealing.asSealed(e3),
                                                       left, new ShardValue(participants),
                                                       right, new ShardValue(participants)));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m3);

        assertSame(shard, shard(service, ks, original));
        assertTrue(shard.isSealed());
        assertEquals(originalLogs, logIds(shard));
        assertIndexed(service, shard);

        assertSame(leftShard, shard(service, ks, left));
        assertSame(rightShard, shard(service, ks, right));
        assertIndexed(service, leftShard);
        assertIndexed(service, rightShard);

        assertEquals(originalLogs.size() + logIds(leftShard).size() + logIds(rightShard).size(),
                     MutationTrackingService.TestAccess.countLogsFor(service, ks));
    }

    @Test
    public void testNextMutationIdAttachesShardEpochOnlyOnV2()
    {
        String ks = "next_id_shard_epoch_ks";
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey key = new ShardKey(range("a", "z"), e1);
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, withShards(base, ks, Map.of(key, new ShardValue(localParticipants()))));

        Version original = Version.getClusterSafeVersion();
        try
        {
            Version.setClusterSafeVersion(Version.V1);
            MutationIdAndShardEpoch onV1 = service.nextMutationId(ks, tk("c"));
            service.completeLocalWrite(onV1.id);
            assertEquals(Epoch.EMPTY, onV1.epoch);

            Version.setClusterSafeVersion(Version.V2);
            MutationIdAndShardEpoch onV2 = service.nextMutationId(ks, tk("c"));
            service.completeLocalWrite(onV2.id);
            assertEquals(Epoch.create(e1), onV2.epoch);
        }
        finally
        {
            Version.setClusterSafeVersion(original);
        }
    }

    @Test
    public void testPrepareWriteResolvesUnknownLogByShardEpoch()
    {
        int localId = ClusterMetadata.current().myNodeId().id();
        int remoteId = localId + 1;
        Participants participants = new Participants(List.of(localId, remoteId));
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        long e2 = e1 + 1;
        ShardKey older = new ShardKey(range("a", "z"), e1);
        ShardKey newer = new ShardKey(range("a", "m"), e2);
        ClusterMetadata m = withShards(base, TEST_KEYSPACE, Map.of(older, new ShardValue(participants),
                                                                    newer, new ShardValue(participants)));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m);
        Shard olderShard = shard(service, TEST_KEYSPACE, older);
        Shard newerShard = shard(service, TEST_KEYSPACE, newer);

        MutationId olderId = remoteMutationId(remoteId, 1);
        Mutation toOlder = mutation("c").withMutationIdAndShardEpoch(olderId, Epoch.create(e1));
        MutationTrackingService.TrackedWrite write = service.prepareWrite(toOlder);
        assertTrue(write.start());
        write.finish();
        assertSame(olderShard, service.getShard(olderId.asLogId()));
        assertTrue(logIds(olderShard).contains(olderId.asLogId()));
        assertFalse(logIds(newerShard).contains(olderId.asLogId()));

        MutationId newerId = remoteMutationId(remoteId, 2);
        Mutation toNewer = mutation("c").withMutationIdAndShardEpoch(newerId, Epoch.create(e2));
        write = service.prepareWrite(toNewer);
        assertTrue(write.start());
        write.finish();
        assertSame(newerShard, service.getShard(newerId.asLogId()));

        MutationId knownLog = new MutationId(olderId.logId(), MutationId.sequenceId(2, 0));
        write = service.prepareWrite(mutation("c").withMutationIdAndShardEpoch(knownLog, Epoch.EMPTY));
        assertTrue(write.start());
        write.finish();
        assertSame(olderShard, service.getShard(knownLog.asLogId()));
    }

    @Test
    public void testPrepareWriteRejectsUnresolvableUnknownLog()
    {
        int localId = ClusterMetadata.current().myNodeId().id();
        int remoteId = localId + 1;
        Participants participants = new Participants(List.of(localId, remoteId));
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey key = new ShardKey(range("a", "m"), e1);
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, withShards(base, TEST_KEYSPACE, Map.of(key, new ShardValue(participants))));
        Shard shard = shard(service, TEST_KEYSPACE, key);
        Set<CoordinatorLogId> logsBefore = logIds(shard);

        Mutation withoutEpoch = mutation("c").withMutationIdAndShardEpoch(remoteMutationId(remoteId, 1), Epoch.EMPTY);
        assertThatThrownBy(() -> service.prepareWrite(withoutEpoch)).isInstanceOf(UnknownShardException.class);

        Mutation unknownEpoch = mutation("c").withMutationIdAndShardEpoch(remoteMutationId(remoteId, 2), Epoch.create(e1 + 1));
        assertThatThrownBy(() -> service.prepareWrite(unknownEpoch)).isInstanceOf(UnknownShardException.class);

        Mutation outsideRange = mutation("p").withMutationIdAndShardEpoch(remoteMutationId(remoteId, 3), Epoch.create(e1));
        assertThatThrownBy(() -> service.prepareWrite(outsideRange)).isInstanceOf(UnknownShardException.class);

        assertEquals(logsBefore, logIds(shard));
    }

    @Test
    public void testPrepareReplayResolvesUnknownLogByShardEpoch()
    {
        int localId = ClusterMetadata.current().myNodeId().id();
        int remoteId = localId + 1;
        Participants participants = new Participants(List.of(localId, remoteId));
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey key = new ShardKey(range("a", "m"), e1);
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, withShards(base, TEST_KEYSPACE, Map.of(key, new ShardValue(participants))));
        Shard shard = shard(service, TEST_KEYSPACE, key);

        assertNull(service.prepareReplay(mutation("c").withMutationIdAndShardEpoch(remoteMutationId(remoteId, 1), Epoch.EMPTY)));
        assertNull(service.prepareReplay(mutation("c").withMutationIdAndShardEpoch(remoteMutationId(remoteId, 2), Epoch.create(e1 + 1))));

        MutationId id = remoteMutationId(remoteId, 3);
        MutationTrackingService.TrackedWrite write = service.prepareReplay(mutation("c").withMutationIdAndShardEpoch(id, Epoch.create(e1)));
        assertNotNull(write);
        assertTrue(write.start());
        write.finish();
        assertSame(shard, service.getShard(id.asLogId()));
    }

    @Test
    public void testUnknownLogDoesNotOutliveShardDroppedBetweenPrepareAndStart()
    {
        int localId = ClusterMetadata.current().myNodeId().id();
        int remoteId = localId + 1;
        Participants participants = new Participants(List.of(localId, remoteId));
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey key = new ShardKey(range("a", "m"), e1);
        ClusterMetadata m1 = withShards(base, TEST_KEYSPACE, Map.of(key, new ShardValue(participants)));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m1);
        Shard shard = shard(service, TEST_KEYSPACE, key);

        MutationId id = remoteMutationId(remoteId, 1);
        MutationTrackingService.TrackedWrite write = service.prepareWrite(mutation("c").withMutationIdAndShardEpoch(id, Epoch.create(e1)));
        assertSame(shard, service.getShard(id.asLogId()));

        MutationTrackingShards dropped = new MutationTrackingShards(m1.mutationTrackingShards.lastModified, ImmutableMap.of());
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m1.transformer().with(dropped).build().metadata);
        assertNull(MutationTrackingService.TestAccess.getKeyspaceShards(service, TEST_KEYSPACE));
        assertEquals(0, MutationTrackingService.TestAccess.countLogsFor(service, TEST_KEYSPACE));

        assertTrue(write.start());
        write.finish();
        assertEquals(0, MutationTrackingService.TestAccess.countLogsFor(service, TEST_KEYSPACE));
    }

    @Test
    public void testHasAppliedShardsAcrossEpochsThatDoNotChangeShards()
    {
        String ks = "mirror_applied_ks";
        Participants participants = localParticipants();
        MutationTrackingService service = startedService();

        ClusterMetadata base = ClusterMetadata.current();
        ShardKey key = new ShardKey(range("a", "z"), base.nextEpoch().getEpoch());
        ClusterMetadata m1 = withShards(base, ks, Map.of(key, new ShardValue(participants)));
        assertEquals(m1.epoch, m1.mutationTrackingShards.lastModified);

        assertFalse(service.hasAppliedShards(m1.epoch));
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m1);
        assertTrue(service.hasAppliedShards(m1.epoch));

        KeyspaceShards applied = MutationTrackingService.TestAccess.getKeyspaceShards(service, ks);
        int hostLogId = MutationTrackingService.TestAccess.getPrevHostLogId(service);

        ClusterMetadata m2 = m1.transformer().build().metadata;
        ClusterMetadata m3 = m2.transformer().build().metadata;
        assertSame(m1.mutationTrackingShards, m3.mutationTrackingShards);

        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m2);
        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m3);
        assertTrue(service.hasAppliedShards(m1.epoch));
        assertSame(applied, MutationTrackingService.TestAccess.getKeyspaceShards(service, ks));
        assertEquals(hostLogId, MutationTrackingService.TestAccess.getPrevHostLogId(service));

        ClusterMetadata m4 = withShards(m3, ks, Map.of(key, new ShardValue(participants).asSealing(m3.nextEpoch().getEpoch())));
        assertEquals(m4.epoch, m4.mutationTrackingShards.lastModified);
        assertFalse(service.hasAppliedShards(m4.epoch));

        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m4);
        assertTrue(service.hasAppliedShards(m1.epoch));
        assertTrue(service.hasAppliedShards(m4.epoch));
        assertEquals(ShardState.SEALING, shard(service, ks, key).state());

        MutationTrackingService.TestAccess.onNewClusterMetadata(service, m1);
        assertTrue(service.hasAppliedShards(m4.epoch));
        assertEquals(ShardState.SEALING, shard(service, ks, key).state());
    }

    @Test
    public void testRestartRebuildsNonActiveShardsFromTCMWithoutPrimaryLogs()
    {
        String ks = "mirror_restart_ks";
        Participants participants = localParticipants();
        ShardValue active = new ShardValue(participants);

        ClusterMetadata base = ClusterMetadata.current();
        long e1 = base.nextEpoch().getEpoch();
        ShardKey toSeal = new ShardKey(range("a", "f"), e1);
        ShardKey toBeSealing = new ShardKey(range("f", "l"), e1);
        ShardKey toDisable = new ShardKey(range("l", "r"), e1);
        ShardKey stillActive = new ShardKey(range("r", "z"), e1);
        List<ShardKey> keys = List.of(toSeal, toBeSealing, toDisable, stillActive);

        MutationTrackingService beforeRestart = startedService();
        ClusterMetadata m1 = withShards(base, ks, Map.of(toSeal, active, toBeSealing, active, toDisable, active, stillActive, active));
        MutationTrackingService.TestAccess.onNewClusterMetadata(beforeRestart, m1);

        Map<ShardKey, Set<CoordinatorLogId>> persistedLogs = new HashMap<>();
        for (ShardKey key : keys)
        {
            Shard shard = shard(beforeRestart, ks, key);
            assertNotNull(shard.currentLocalLog());
            persistedLogs.put(key, logIds(shard));
        }

        long e2 = m1.nextEpoch().getEpoch();
        ClusterMetadata m2 = withShards(m1, ks, Map.of(toSeal, active.asSealing(e2),
                                                       toBeSealing, active,
                                                       toDisable, active,
                                                       stillActive, active));
        long e3 = m2.nextEpoch().getEpoch();
        ClusterMetadata m3 = withShards(m2, ks, Map.of(toSeal, active.asSealing(e2).asSealed(e3),
                                                       toBeSealing, active.asSealing(e3),
                                                       toDisable, active.asDisabled(),
                                                       stillActive, active));

        MutationTrackingService afterRestart = startedService();
        int hostLogIdAtRestart = MutationTrackingService.TestAccess.getPrevHostLogId(afterRestart);
        MutationTrackingService.TestAccess.onNewClusterMetadata(afterRestart, m3);
        assertTrue(afterRestart.hasAppliedShards(m3.epoch));

        Map<ShardKey, ShardState> expectedStates = Map.of(toSeal, ShardState.SEALED,
                                                          toBeSealing, ShardState.SEALING,
                                                          toDisable, ShardState.DISABLED);
        expectedStates.forEach((key, state) -> {
            Shard shard = shard(afterRestart, ks, key);
            assertEquals(state, shard.state());
            assertNull(shard.currentLocalLog());
            assertEquals(persistedLogs.get(key), logIds(shard));
            assertIndexed(afterRestart, shard);
        });

        Shard activeShard = shard(afterRestart, ks, stillActive);
        assertEquals(ShardState.ACTIVE, activeShard.state());
        assertNotNull(activeShard.currentLocalLog());
        assertEquals(hostLogIdAtRestart + 1, activeShard.currentLocalLog().logId.hostLogId);
        Set<CoordinatorLogId> expectedActiveLogs = new HashSet<>(persistedLogs.get(stillActive));
        expectedActiveLogs.add(activeShard.currentLocalLog().logId);
        assertEquals(expectedActiveLogs, logIds(activeShard));
        assertIndexed(afterRestart, activeShard);

        // only the ACTIVE shard allocated a new local log
        assertEquals(hostLogIdAtRestart + 1, MutationTrackingService.TestAccess.getPrevHostLogId(afterRestart));
    }

    /**
     * Replicas treat unknown coordinator logs in received summaries as locally missing.
     */
    @Test
    public void testUnknownShardSummaryTreatedAsLocallyMissing()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Shard 1 covers range a-m replicated by node 1.
        Set<Range<Token>> shardRanges = Collections.singleton(range("a", "m"));
        KeyspaceShards shards = createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Foreign coordinator log belongs to host 2 on a foreign shard that node 1 does not replicate.
        CoordinatorLogId foreignLogId = new CoordinatorLogId(2, 1);
        TableId tableId = Keyspace.open(TEST_KEYSPACE).getColumnFamilyStore(TEST_TABLE).metadata().id;

        MutationSummary.Builder summaryBuilder = new MutationSummary.Builder(tableId);
        summaryBuilder.builderForLog(foreignLogId).unreconciled.add(10, 20);
        MutationSummary fullRemoteSummary = summaryBuilder.build();

        Log2OffsetsMap.Mutable missingMutations = new Log2OffsetsMap.Mutable();
        service.collectLocallyMissingMutations(fullRemoteSummary, missingMutations);
        assertTrue(missingMutations.contains(new ShortMutationId(foreignLogId, 10)));
        assertTrue(missingMutations.contains(new ShortMutationId(foreignLogId, 20)));

        try
        {
            service.validateSummaryForParticipant(fullRemoteSummary, 1);
            Assert.fail("Expected IllegalStateException when validating summary with foreign shard for node 1");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not replicated by node 1"));
        }
    }

    /**
     * Replicas reject pushing missing mutations to non-participating nodes.
     */
    @Test
    public void testNonParticipantCollectRemotelyMissingThrowsException()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        Set<Range<Token>> shardRanges = Collections.singleton(range("a", "m"));
        KeyspaceShards shards = createTestKeyspaceShards(TEST_KEYSPACE, shardRanges);
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);

        // Shard was created with localNodeId 1 as participant. Node 2 is not a participant.
        Shard shard = shards.get(range("a", "m"), Epoch.FIRST.getEpoch());
        CoordinatorLog log = shard.currentLocalLog();
        Offsets offsets = new Offsets.Mutable(log.logId);

        Node2OffsetsMap into = new Node2OffsetsMap();
        org.agrona.collections.IntArrayList remoteNodes = new org.agrona.collections.IntArrayList();
        remoteNodes.addInt(2); // node 2 is not a participant
        try
        {
            service.collectRemotelyMissingMutations(offsets, remoteNodes, into);
            Assert.fail("Expected IllegalStateException when pushing to non-participating host");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not a participant of shard"));
        }
    }

    /**
     * Summaries that include foreign shards fail validation for non-participating nodes.
     */
    @Test
    public void testSummaryValidationFailsForNonParticipatingShards()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();

        // Shard 1 covers range a-m with participant 1 only.
        // Shard 2 covers range m-z with participant 2 only.
        AtomicInteger hostLogId = new AtomicInteger(0);
        LongSupplier logId1 = () -> CoordinatorLogId.asLong(1, hostLogId.getAndIncrement());
        LongSupplier logId2 = () -> CoordinatorLogId.asLong(2, hostLogId.getAndIncrement());

        Range<Token> range1 = range("a", "m");
        Shard shard1 = new Shard(1, TEST_KEYSPACE, 1L, range1, new Participants(List.of(1)), logId1, (s, l) -> {});
        shard1.currentLocalLog().reconciledOffsets.add(1);

        Range<Token> range2 = range("m", "z");
        Shard shard2 = new Shard(2, TEST_KEYSPACE, 1L, range2, new Participants(List.of(2)), logId2, (s, l) -> {});
        shard2.currentLocalLog().reconciledOffsets.add(2);

        KeyspaceShards keyspaceShards = createTestKeyspaceShards(TEST_KEYSPACE, List.of(shard1, shard2));
        setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, keyspaceShards);

        TableId tableId = Keyspace.open(TEST_KEYSPACE).getColumnFamilyStore(TEST_TABLE).metadata().id;
        AbstractBounds<PartitionPosition> fullRange = Range.makeRowRange(range("a", "z"));

        MutationSummary summaryCoveringBothShards = service.createSummaryForRange(fullRange, tableId, false);
        assertEquals(2, summaryCoveringBothShards.size());

        // Verify validation fails when sending summary to node 1 with foreign shard 2
        try
        {
            service.validateSummaryForParticipant(summaryCoveringBothShards, 1);
            Assert.fail("Expected IllegalStateException for node 1");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not replicated by node 1"));
        }

        // Verify validation fails when sending summary to node 2 with foreign shard 1
        try
        {
            service.validateSummaryForParticipant(summaryCoveringBothShards, 2);
            Assert.fail("Expected IllegalStateException for node 2");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not replicated by node 2"));
        }

        // Sub-range for shard 1 validates for participant 1, but fails for participant 2
        MutationSummary shard1Summary = service.createSummaryForRange(Range.makeRowRange(range1), tableId, false);
        assertEquals(1, shard1Summary.size());
        assertEquals(shard1.currentLocalLog().logId, shard1Summary.get(0).logId());
        service.validateSummaryForParticipant(shard1Summary, 1);
        try
        {
            service.validateSummaryForParticipant(shard1Summary, 2);
            Assert.fail("Expected IllegalStateException for node 2 on shard 1 summary");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not replicated by node 2"));
        }

        // Sub-range for shard 2 validates for participant 2, but fails for participant 1
        MutationSummary shard2Summary = service.createSummaryForRange(Range.makeRowRange(range2), tableId, false);
        assertEquals(1, shard2Summary.size());
        assertEquals(shard2.currentLocalLog().logId, shard2Summary.get(0).logId());
        service.validateSummaryForParticipant(shard2Summary, 2);
        try
        {
            service.validateSummaryForParticipant(shard2Summary, 1);
            Assert.fail("Expected IllegalStateException for node 1 on shard 2 summary");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("is not replicated by node 1"));
        }
    }

    @Test
    public void testNextHostLogIdFailsBeforeLoaded()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.createUnloaded();
        try
        {
            MutationTrackingService.TestAccess.nextHostLogId(service);
            Assert.fail("Expected IllegalStateException when allocating log ID before counter is loaded");
        }
        catch (IllegalStateException e)
        {
            assertTrue(e.getMessage().contains("Host log id counter has not been loaded"));
        }
    }

    @Test
    public void testStartupGuardBumpsRegressedCounter()
    {
        QueryProcessor.executeInternal(String.format("INSERT INTO %s.%s (keyspace_name, range_start, range_end, since_epoch, host_id, host_log_id) VALUES (?, ?, ?, ?, ?, ?)",
                                                     SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.COORDINATOR_LOGS),
                                       "test_ks", "a", "z", 1L, 1, 56);
        QueryProcessor.executeInternal(String.format("INSERT INTO %s.%s (keyspace_name, range_start, range_end, since_epoch, host_id, host_log_id) VALUES (?, ?, ?, ?, ?, ?)",
                                                     SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.COORDINATOR_LOGS),
                                       "test_ks", "a", "z", 1L, 2000, 100);

        assertEquals(56, MutationTrackingService.loadMaxCoordinatorLogIdFromSystemTable(1));
        assertEquals(100, MutationTrackingService.loadMaxCoordinatorLogIdFromSystemTable(2000));

        // Stored counter is 6 (regressed compared to 56)
        MutationTrackingService.persistHostLogIdToSystemTable(6);
        assertEquals(6, MutationTrackingService.loadHostLogIdFromSystemTable());

        MutationTrackingService service = MutationTrackingService.TestAccess.createUnloaded();
        ClusterMetadata metadata = ClusterMetadata.current();
        MutationTrackingService.TestAccess.initHostLogId(service, metadata);

        // Counter bumped to 56 and persisted
        assertEquals(56, MutationTrackingService.TestAccess.getPrevHostLogId(service));
        assertEquals(56, MutationTrackingService.loadHostLogIdFromSystemTable());

        // When stored is higher, counter does not regress
        MutationTrackingService.persistHostLogIdToSystemTable(70);
        MutationTrackingService service2 = MutationTrackingService.TestAccess.createUnloaded();
        MutationTrackingService.TestAccess.initHostLogId(service2, metadata);
        assertEquals(70, MutationTrackingService.TestAccess.getPrevHostLogId(service2));
        assertEquals(70, MutationTrackingService.loadHostLogIdFromSystemTable());
    }

    private static Mutation mutation(String key)
    {
        return new RowUpdateBuilder(Schema.instance.getTableMetadata(TEST_KEYSPACE, TEST_TABLE), 0, key)
               .clustering("c")
               .add("val", "v")
               .build();
    }

    private static MutationId remoteMutationId(int hostId, int hostLogId)
    {
        return new MutationId(CoordinatorLogId.asLong(hostId, hostLogId), MutationId.sequenceId(1, 0));
    }

    private static Token tk(String key)
    {
        return new ByteOrderedPartitioner.BytesToken(ByteBufferUtil.bytes(key));
    }

    private static MutationTrackingService startedService()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.createUnloaded();
        MutationTrackingService.TestAccess.initHostLogId(service, ClusterMetadata.current());
        return service;
    }

    private static Participants localParticipants()
    {
        return new Participants(List.of(ClusterMetadata.current().myNodeId().id()));
    }

    private static ClusterMetadata withShards(ClusterMetadata prev, String keyspace, Map<ShardKey, ShardValue> shards)
    {
        MutationTrackingShards updated =
            new MutationTrackingShards(prev.mutationTrackingShards.lastModified, ImmutableMap.of(keyspace, ImmutableMap.copyOf(shards)));
        return prev.transformer().with(updated).build().metadata;
    }

    private static Shard shard(MutationTrackingService service, String keyspace, ShardKey key)
    {
        KeyspaceShards shards = MutationTrackingService.TestAccess.getKeyspaceShards(service, keyspace);
        assertNotNull(shards);
        Shard shard = shards.get(key.range, key.sinceEpoch);
        assertNotNull("missing shard " + key, shard);
        return shard;
    }

    private static Set<CoordinatorLogId> logIds(Shard shard)
    {
        Set<CoordinatorLogId> ids = new HashSet<>();
        shard.forEachLog(log -> ids.add(log.logId));
        return ids;
    }

    private static void assertIndexed(MutationTrackingService service, Shard shard)
    {
        assertFalse(logIds(shard).isEmpty());
        for (CoordinatorLogId logId : logIds(shard))
            assertSame("log " + logId + " should resolve to " + shard, shard, service.getShard(logId));
    }

    private static Range<Token> range(String left, String right)
    {
        return new Range<>(tk(left), tk(right));
    }

    private static SyncTask createSyncTask(Range<Token> range)
    {
        return createSyncTask(Collections.singletonList(range), LOCAL, REMOTE);
    }

    private static SyncTask createSyncTask(List<Range<Token>> ranges, InetAddressAndPort local, InetAddressAndPort remote)
    {
        SharedContext ctx = SharedContext.Global.instance;
        TimeUUID sessionId = TimeUUID.Generator.nextTimeUUID();
        RepairJobDesc desc = new RepairJobDesc(sessionId, TimeUUID.Generator.nextTimeUUID(),TEST_KEYSPACE, TEST_TABLE, ranges);
        return new SymmetricRemoteSyncTask(ctx, desc, local, remote, ranges, PreviewKind.NONE, null);
    }
}

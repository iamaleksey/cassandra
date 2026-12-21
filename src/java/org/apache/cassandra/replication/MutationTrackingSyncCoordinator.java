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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.CommonRange;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.MutationTrackingSyncRequest;
import org.apache.cassandra.repair.messages.MutationTrackingSyncResponse;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.cassandra.config.DatabaseDescriptor.getMutationTrackingSyncTimeout;

public class MutationTrackingSyncCoordinator
{
    private static final Logger logger = LoggerFactory.getLogger(MutationTrackingSyncCoordinator.class);

    private final SharedContext ctx;
    private final RepairJobDesc desc;
    private final String keyspace;
    private final Range<Token> range;
    private final Set<InetAddressAndPort> participants;
    private final AsyncPromise<Void> completionFuture = new AsyncPromise<>();

    // Per-shard state: tracks what each node has reported for that shard.
    private ImmutableMap<ShardKey, ShardSyncState> shardStates;

    // Host IDs of participants for scoped offset collection/completion.
    // Null means all shard participants (no filtering).
    private final Set<Integer> liveHostIds;

    private final AtomicBoolean started = new AtomicBoolean(false);

    // Remote participants we are waiting for sync responses from. Completion is
    // not possible until all responses have been received, since remote nodes may
    // report targets that the local node doesn't know about yet.
    private final Set<InetAddressAndPort> pendingSyncResponses = ConcurrentHashMap.newKeySet();

    /**
     * @param ctx shared context
     * @param desc repair job descriptor
     * @param participants the set of remote endpoints that should participate in this sync,
     *                     as determined by the repair options (force, specific hosts).
     *                     Only these endpoints will receive sync requests. If null,
     *                     all remote replicas for overlapping shards will participate.
     * @param metadata the snapshotted cluster metadata used to resolve endpoint-to-host-ID mappings
     */
    public MutationTrackingSyncCoordinator(SharedContext ctx, RepairJobDesc desc, Set<InetAddressAndPort> participants, ClusterMetadata metadata)
    {
        this.ctx = ctx;
        this.desc = desc;
        this.keyspace = desc.keyspace;
        this.range = Iterables.getOnlyElement(desc.ranges);
        this.participants = participants;

        // Convert participant endpoints to host IDs for scoped completion checks.
        // If participants is null (no filtering), all shard participants are live.
        if (participants != null)
        {
            ImmutableSet.Builder<Integer> builder = ImmutableSet.builder();
            for (InetAddressAndPort ep : participants)
            {
                builder.add(metadata.directory.peerId(ep).id());
            }
            // Always include the local node
            builder.add(metadata.directory.peerId(ctx.broadcastAddressAndPort()).id());
            liveHostIds = builder.build();
        }
        else
        {
            liveHostIds = null;
        }
    }

    public void start()
    {
        if (!started.compareAndSet(false, true))
            throw new IllegalStateException("Sync coordinator already started");

        List<Shard> overlappingShards = new ArrayList<>();
        for (Shard shard : currentOverlappingShards().values())
            if (!shard.isSealed())
                overlappingShards.add(shard);

        checkState(!overlappingShards.isEmpty(), "No intersecting shards found for keyspace %s range %s", keyspace, range);

        ImmutableMap.Builder<ShardKey, ShardSyncState> builder = ImmutableMap.builder();
        for (Shard shard : overlappingShards)
        {
            ShardSyncState state = new ShardSyncState(shard, liveHostIds);
            builder.put(new ShardKey(shard.range, shard.sinceEpoch), state);
        }
        shardStates = builder.build();

        // Register to receive offset updates
        MutationTrackingService.instance().registerSyncCoordinator(this);

        // Capture local targets
        captureTargets();

        logger.info("Sync coordinator started for keyspace {} range {}, tracking {} shards",
                   keyspace, range, overlappingShards.size());

        // Send sync requests to all remote participants
        sendSyncRequests();

        // Check if already complete (e.g. single node, no targets)
        checkIfReadyToComplete();
    }

    private void complete()
    {
        if (completionFuture.trySuccess(null))
            MutationTrackingService.instance().unregisterSyncCoordinator(this);
    }

    private void sendSyncRequests()
    {
        MutationTrackingSyncRequest request = new MutationTrackingSyncRequest(desc, liveHostIds);
        // Collect remote replicas, filtering to only allowed participants if specified.
        // This respects --force (which excludes dead nodes) and --hosts (which
        // restricts to specific nodes).
        Set<InetAddressAndPort> remoteParticipants = ConcurrentHashMap.newKeySet();
        for (ShardSyncState state : shardStates.values())
            remoteParticipants.addAll(state.shard.remoteReplicas());

        if (participants != null)
            remoteParticipants.retainAll(participants);

        pendingSyncResponses.addAll(remoteParticipants);

        for (InetAddressAndPort participant : remoteParticipants)
        {
            logger.debug("Sending mutation tracking sync request to {} for {}", participant, desc);

            RepairMessage.sendMessageWithRetries(ctx,
                                                 RepairMessage.notDone(completionFuture),
                                                 request,
                                                 Verb.MT_SYNC_REQ,
                                                 participant,
                                                 new RequestCallback<MutationTrackingSyncResponse>()
                                                 {
                                                     @Override
                                                     public void onResponse(Message<MutationTrackingSyncResponse> msg)
                                                     {
                                                         onSyncResponse(msg.from(), msg.payload);
                                                     }

                                                     @Override
                                                     public void onFailure(InetAddressAndPort from, RequestFailure failure)
                                                     {
                                                         fail(new RuntimeException(
                                                             String.format("Mutation tracking sync failed: participant %s returned failure %s", from, failure.reason)));
                                                     }

                                                     @Override
                                                     public boolean invokeOnFailure()
                                                     {
                                                         return true;
                                                     }
                                                 });
        }
    }

    private void captureTargets()
    {
        checkState(!completionFuture.isDone());
        checkForTopologyChange();

        for (ShardSyncState state : shardStates.values())
        {
            state.captureTargets();
        }
    }

    /**
     * Checks if any of the shards we're tracking have changed due to topology updates: a tracked shard is no longer
     * present, or a new unsealed shard intersecting the range has appeared. A tracked shard becoming SEALED is not a
     * change. If a change is detected, fails the repair via {@link #fail(Throwable)}.
     */
    private void checkForTopologyChange()
    {
        Map<ShardKey, Shard> current = currentOverlappingShards();

        for (Map.Entry<ShardKey, ShardSyncState> entry : shardStates.entrySet())
        {
            if (current.get(entry.getKey()) != entry.getValue().shard)
            {
                fail(new RuntimeException("Repair failed: topology changed during sync"));
                return;
            }
        }

        for (Map.Entry<ShardKey, Shard> entry : current.entrySet())
        {
            if (!entry.getValue().isSealed() && !shardStates.containsKey(entry.getKey()))
            {
                fail(new RuntimeException("Repair failed: topology changed during sync"));
                return;
            }
        }
    }

    private Map<ShardKey, Shard> currentOverlappingShards()
    {
        Map<ShardKey, Shard> shards = new HashMap<>();
        MutationTrackingService.instance().forEachShardInKeyspace(keyspace, shard -> {
            if (shard.range.intersects(range))
                shards.put(new ShardKey(shard.range, shard.sinceEpoch), shard);
        });
        return shards;
    }

    private void fail(Throwable cause)
    {
        if (completionFuture.tryFailure(cause))
        {
            MutationTrackingService.instance().unregisterSyncCoordinator(this);
            logger.warn("Sync coordinator for keyspace {} range {} failed: {}",
                        keyspace, range, cause.getMessage());
        }
    }

    /**
     * Check if all targets are reconciled across all shards.
     */
    private void checkIfReadyToComplete()
    {
        if (completionFuture.isDone())
            return;
        checkForTopologyChange();

        if (checkIfComplete())
        {
            logger.info("Sync coordinator completed for keyspace {} range {}", keyspace, range);
            complete();
        }
    }

    private boolean checkIfComplete()
    {
        if (completionFuture.isDone())
            return true;

        if (!pendingSyncResponses.isEmpty())
            return false;

        for (ShardSyncState state : shardStates.values())
        {
            if (!state.isComplete())
                return false;
        }
        return true;
    }

    /**
     * Called when offset updates are received from a participant.
     */
    public void onOffsetsReceived()
    {
        if (completionFuture.isDone())
            return;

        checkIfReadyToComplete();
    }

    /**
     * Called when a sync response is received from a participant in response to a
     * MutationTrackingSyncRequest. Updates the shard targets with the offsets from the
     * response, establishing a happens-before relationship with the repair start.
     *
     * @param from the participant that sent the response
     * @param response the sync response from a participant
     */
    public void onSyncResponse(InetAddressAndPort from, MutationTrackingSyncResponse response)
    {
        if (completionFuture.isDone())
            return;

        // Deduplicate: retries of MT_SYNC_REQ can produce multiple responses from the
        // same participant. Only process the first one.
        if (!pendingSyncResponses.remove(from))
            return;

        // Update shard targets with the offsets received from the participant
        for (Map.Entry<ShardKey, Map<CoordinatorLogId, Offsets.Immutable>> entry : response.offsetsByShard.entrySet())
        {
            ShardKey key = entry.getKey();
            ShardSyncState state;
            if (key.sinceEpoch != Epoch.EMPTY.getEpoch())
            {
                state = shardStates.get(key);
            }
            else
            {
                // TODO (expected): get rid of this and related compat logic once dev clusters are all on V2
                List<ShardSyncState> matching = new ArrayList<>(1);
                shardStates.forEach((k, s) -> {
                    if (k.range.equals(key.range))
                        matching.add(s);
                });

                if (matching.size() > 1)
                {
                    fail(new RuntimeException(String.format("Mutation tracking sync failed: participant %s identified shards of range %s by range only, " +
                                                            "which is ambiguous with %d shard generations; mutation tracking cluster safe version must be at least %s",
                                                            from, key.range, matching.size(), Version.V2)));
                    return;
                }
                state = matching.isEmpty() ? null : matching.get(0);
            }

            if (state != null)
                entry.getValue().forEach((logId, offsets) -> state.targets.merge(logId, offsets, Offsets.Immutable::union));
        }

        logger.trace("Sync coordinator received sync response from {}", from);

        checkIfReadyToComplete();
    }

    public String getKeyspace()
    {
        return keyspace;
    }

    public Range<Token> getRange()
    {
        return range;
    }

    /**
     * Return the union of captured targets across all shards this coordinator managed, as a flat map keyed by 
     * globally unique {@link CoordinatorLogId}. Intended for consumers that need the offset IR waited for every
     * live replica to reach.
     * <p>
     * Callers should only invoke this after the completion future resolves successfully. Targets are captured before 
     * sync requests dispatch (see {@link #captureTargets}), but the caller usually wants the post-IR state.
     */
    public Map<CoordinatorLogId, Offsets.Immutable> getCapturedTargets()
    {
        Map<CoordinatorLogId, Offsets.Immutable> merged = new HashMap<>();
        for (ShardSyncState state : shardStates.values())
            merged.putAll(state.targets);
        return merged;
    }

    public void awaitCompletion() throws Exception
    {
        completionFuture.get();
    }

    public void cancel()
    {
        if (completionFuture.tryFailure(new RuntimeException("Sync cancelled")))
            MutationTrackingService.instance().unregisterSyncCoordinator(this);
    }

    public void timeout()
    {
        if (completionFuture.tryFailure(new TimeoutException("Mutation tracking sync timed out")))
            MutationTrackingService.instance().unregisterSyncCoordinator(this);
    }

    public static Future<List<MutationTrackingSyncCoordinator>> sync(SharedContext ctx,
                                                                     TimeUUID parentSession,
                                                                     String keyspace,
                                                                     List<CommonRange> commonRanges,
                                                                     ClusterMetadata metadata,
                                                                     ExecutorPlus executor)
    {
        checkState(!commonRanges.isEmpty(), "No ranges to sync");

        List<MutationTrackingSyncCoordinator> syncCoordinators = new ArrayList<>();
        try
        {
            for (CommonRange commonRange : commonRanges)
            {
                for (Range<Token> range : commonRange.ranges)
                {
                    RepairJobDesc desc = new RepairJobDesc(parentSession, TimeUUID.Generator.nextTimeUUID(),
                                                           keyspace, "Mutation Tracking Sync", List.of(range));
                    MutationTrackingSyncCoordinator syncCoordinator =
                        new MutationTrackingSyncCoordinator(ctx, desc, commonRange.endpoints, metadata);
                    syncCoordinators.add(syncCoordinator);
                    syncCoordinator.start();
                    logger.info("Started mutation tracking sync for range {}", range);
                }
            }
        }
        catch (Throwable t)
        {
            for (MutationTrackingSyncCoordinator syncCoordinator : syncCoordinators)
            {
                try
                {
                    syncCoordinator.cancel();
                }
                catch (Throwable t2)
                {
                    t.addSuppressed(t2);
                }
            }
            throw t;
        }

        AsyncPromise<List<MutationTrackingSyncCoordinator>> resultPromise = new AsyncPromise<>();

        executor.execute(() -> {
            try
            {
                waitForSyncCompletion(ctx, keyspace, syncCoordinators, resultPromise);
            }
            catch (InterruptedException e)
            {
                try
                {
                    resultPromise.tryFailure(new RuntimeException("Interrupted waiting for Mutation Tracking sync coordinators to finish", e));
                }
                finally
                {
                    Thread.currentThread().interrupt();
                }
            }
            catch (Exception e)
            {
                logger.error("Error during mutation tracking repair", e);
                resultPromise.tryFailure(e);
            }
        });

        return resultPromise;
    }

    private static void waitForSyncCompletion(SharedContext ctx,
                                             String keyspace,
                                             List<MutationTrackingSyncCoordinator> syncCoordinators,
                                             AsyncPromise<List<MutationTrackingSyncCoordinator>> resultPromise) throws Exception
    {
        long deadlineNanos = ctx.clock().nanoTime() + TimeUnit.MILLISECONDS.toNanos(
            getMutationTrackingSyncTimeout(TimeUnit.MILLISECONDS));
        ctx.scheduledTasks().schedule(() -> {
            for (MutationTrackingSyncCoordinator syncCoordinator : syncCoordinators)
            {
                try
                {
                    syncCoordinator.timeout();
                }
                catch (Exception e)
                {
                    logger.error("Exception cancelling mutation tracking sync coordinator", e);
                }
            }
        }, deadlineNanos - ctx.clock().nanoTime(), TimeUnit.NANOSECONDS);

        Exception error = null;
        for (MutationTrackingSyncCoordinator syncCoordinator : syncCoordinators)
        {
            try
            {
                syncCoordinator.awaitCompletion();
            }
            catch (InterruptedException e)
            {
                if (error != null)
                    e.addSuppressed(error);
                for (MutationTrackingSyncCoordinator c : syncCoordinators)
                {
                    try
                    {
                        c.cancel();
                    }
                    catch (Exception e2)
                    {
                        e.addSuppressed(e2);
                    }
                }
                throw e;
            }
            catch (Exception e)
            {
                error = Throwables.merge(error, e);
            }
        }

        if (error != null)
        {
            logger.warn("Mutation tracking sync failed for keyspace {}", keyspace, error);
            throw error;
        }

        resultPromise.trySuccess(syncCoordinators);
    }

    /**
     * Tracks sync state for a single shard.
     * Completion is scoped to only the live participant host IDs when provided,
     * so that dead/excluded nodes don't block sync completion.
     */
    private static class ShardSyncState
    {
        private final Shard shard;

        // If non-null, only these host IDs are considered for union/intersection.
        // If null, all shard participants are used (equivalent to no filtering).
        private final Set<Integer> liveHostIds;

        // Target offsets: LogId -> the offsets we're waiting for live nodes to have
        private final Map<CoordinatorLogId, Offsets.Immutable> targets = new ConcurrentHashMap<>();

        ShardSyncState(Shard shard, Set<Integer> liveHostIds)
        {
            this.shard = shard;
            this.liveHostIds = liveHostIds;
        }

        void captureTargets()
        {
            Map<CoordinatorLogId, Offsets.Immutable> unionOffsets = shard.collectUnionOfWitnessedOffsetsPerLog(liveHostIds);
            targets.putAll(unionOffsets);
        }

        boolean isComplete()
        {
            if (shard.isSealed())
                return true;

            Map<CoordinatorLogId, Offsets.Immutable> currentReconciled = shard.collectReconciledOffsetsPerLog(liveHostIds);

            for (Map.Entry<CoordinatorLogId, Offsets.Immutable> entry : targets.entrySet())
            {
                CoordinatorLogId logId = entry.getKey();
                Offsets.Immutable target = entry.getValue();

                Offsets.Immutable reconciled = currentReconciled.get(logId);
                if (reconciled == null)
                    return false;

                if (!containsAll(reconciled, target))
                    return false;
            }
            return true;
        }

        private boolean containsAll(Offsets reconciled, Offsets target)
        {
            for (ShortMutationId id : target)
            {
                if (!reconciled.contains(id.offset()))
                    return false;
            }
            return true;
        }
    }
}

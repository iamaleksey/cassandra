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

/**
 * 4 possible shard states:
 * - ACTIVE: allocating new mutation ids and participates in read reconciliations
 * - DISABLED: keyspace switched from tracked to untracked (instantly); shard no longer allocates mutation
 *     ids or serves tracked reads, and is only retained so that the coordinator logs of data written while
 *     the keyspace was tracked keep resolving and can finish reconciling
 * - SEALING: a shard that is being sealed; doesn't allocate new mutation ids, but participates
 *     in read reconciliations
 * - SEALED: a shard that was fully sealed; no new mutation ids get allocated for it, and it doesn't
 *     get included into mutation summaries.
 * <p>
 * See {@link SealingCoordinator} for more context.
 */
public enum ShardState
{
    ACTIVE(0), DISABLED(1), SEALING(2), SEALED(4);

    public final int id;

    ShardState(int id)
    {
        this.id = id;
    }

    public static ShardState fromId(int id)
    {
        switch (id)
        {
            case 0: return ACTIVE;
            case 1: return DISABLED;
            case 2: return SEALING;
            case 4: return SEALED;
            default: throw new IllegalArgumentException("Unknown shard state id " + id);
        }
    }
}

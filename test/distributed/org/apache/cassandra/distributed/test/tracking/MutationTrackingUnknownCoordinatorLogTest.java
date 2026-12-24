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
package org.apache.cassandra.distributed.test.tracking;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.Version;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class MutationTrackingUnknownCoordinatorLogTest extends TestBaseImpl
{
    @BeforeClass
    public static void setUpClusterSafeVersion()
    {
        CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(Version.V2.version());
    }

    @AfterClass
    public static void tearDownClusterSafeVersion()
    {
        CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
    }

    @Test
    public void replicasResolveUnknownCoordinatorLogsByShardEpoch() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3).withConfig(config -> config.with(NETWORK, GOSSIP)).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3} " +
                                              "AND replication_type='tracked'"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));

            for (IInvokableInstance instance : cluster)
                instance.runOnInstance(() -> MutationTrackingService.instance().pauseOffsetBroadcast(true));

            long[] marks = new long[cluster.size() + 1];
            for (int node = 1; node <= cluster.size(); node++)
                marks[node] = cluster.get(node).logs().mark();

            for (int node = 1; node <= cluster.size(); node++)
            {
                cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"),
                                                  ConsistencyLevel.ALL, node, node);
                cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?) IF NOT EXISTS"),
                                                  ConsistencyLevel.ALL, 100 + node, node);
            }

            for (IInvokableInstance instance : cluster)
            {
                for (int node = 1; node <= cluster.size(); node++)
                {
                    assertRows(instance.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), node), row(node, node));
                    assertRows(instance.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), 100 + node), row(100 + node, node));
                }
            }

            for (int node = 1; node <= cluster.size(); node++)
                assertThat(cluster.get(node).logs().grep(marks[node], "Could not find shard for coordinator log").getResult()).isEmpty();
        }
    }
}

/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.replication.task.index

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import org.junit.After
import org.junit.Assert
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import org.opensearch.Version
import org.opensearch.cluster.ClusterName
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.cluster.node.DiscoveryNode
import org.opensearch.cluster.node.DiscoveryNodeRole
import org.opensearch.cluster.node.DiscoveryNodes
import org.opensearch.common.settings.SettingsModule
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.index.Index
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.persistent.PersistentTaskParams
import org.opensearch.persistent.PersistentTasksCustomMetadata
import org.opensearch.replication.ReplicationSettings
import org.opensearch.replication.metadata.ReplicationMetadataManager
import org.opensearch.replication.metadata.store.ReplicationMetadataStore
import org.opensearch.test.ClusterServiceUtils
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.TestThreadPool
import org.opensearch.threadpool.ThreadPool
import java.util.concurrent.TimeUnit

/**
 * The index replication task opens a remote cluster client in its constructor, so it can only be
 * assigned to a node holding the remote_cluster_client role. Persistent task placement does not go
 * through the shard allocation deciders, so without an explicit filter the core default picks any
 * data node - including search-only nodes, which can never hold that role.
 */
@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class IndexReplicationExecutorTests : OpenSearchTestCase() {

    companion object {
        const val LEADER_ALIAS = "remote-cluster"
        const val FOLLOWER_INDEX = "follower-index"
    }

    private lateinit var indexReplicationExecutor: IndexReplicationExecutor

    private val threadPool = TestThreadPool("IndexReplicationExecutorTests")
    private val clusterService = ClusterServiceUtils.createClusterService(threadPool)

    @Before
    fun setup() {
        val spyClient = Mockito.spy(NoOpClient("testName"))
        val replicationMetadataManager = ReplicationMetadataManager(
            clusterService, spyClient,
            ReplicationMetadataStore(spyClient, clusterService, NamedXContentRegistry.EMPTY)
        )
        val replicationSettings = Mockito.mock(ReplicationSettings::class.java)
        replicationSettings.metadataSyncInterval = TimeValue(100, TimeUnit.MILLISECONDS)

        indexReplicationExecutor = IndexReplicationExecutor(
            "test_executor",
            clusterService,
            threadPool,
            spyClient,
            replicationMetadataManager,
            replicationSettings,
            Mockito.mock(SettingsModule::class.java)
        )
    }

    @After
    fun teardown() {
        clusterService.close()
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS)
    }

    @Test
    fun `getAssignment should not pick a search only node`() {
        val clusterState = clusterStateWithNodes(
            searchNode("search-1"),
            remoteClientDataNode("data-1")
        )

        val assignment = indexReplicationExecutor.getAssignment(params(), clusterState)

        Assert.assertEquals("data-1", assignment.executorNode)
    }

    @Test
    fun `getAssignment should not pick a data node without the remote cluster client role`() {
        val clusterState = clusterStateWithNodes(
            dataOnlyNode("data-no-rcc"),
            remoteClientDataNode("data-1")
        )

        val assignment = indexReplicationExecutor.getAssignment(params(), clusterState)

        Assert.assertEquals("data-1", assignment.executorNode)
    }

    @Test
    fun `getAssignment should return no node when every data node is a search node`() {
        val clusterState = clusterStateWithNodes(
            searchNode("search-1"),
            searchNode("search-2")
        )

        val assignment = indexReplicationExecutor.getAssignment(params(), clusterState)

        Assert.assertNull(assignment.executorNode)
        Assert.assertTrue(
            "explanation should name the missing role, was [${assignment.explanation}]",
            assignment.explanation.contains(DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE.roleName())
        )
    }

    @Test
    fun `getAssignment should still pick the least loaded eligible node`() {
        val tasks = PersistentTasksCustomMetadata.builder()
        tasks.addTask<PersistentTaskParams>(
            "replication:already-running",
            IndexReplicationExecutor.TASK_NAME,
            params("other-index"),
            PersistentTasksCustomMetadata.Assignment("data-1", "")
        )
        val clusterState = clusterStateWithNodes(
            listOf(remoteClientDataNode("data-1"), remoteClientDataNode("data-2")),
            tasks.build()
        )

        val assignment = indexReplicationExecutor.getAssignment(params(), clusterState)

        Assert.assertEquals("data-2", assignment.executorNode)
    }

    private fun params(followerIndex: String = FOLLOWER_INDEX) =
        IndexReplicationParams(LEADER_ALIAS, Index(followerIndex, "_na_"), followerIndex)

    private fun searchNode(id: String) = node(id, DiscoveryNodeRole.SEARCH_ROLE)

    private fun dataOnlyNode(id: String) = node(id, DiscoveryNodeRole.DATA_ROLE)

    private fun remoteClientDataNode(id: String) =
        node(id, DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE)

    private fun node(id: String, vararg roles: DiscoveryNodeRole) = DiscoveryNode(
        id, id, buildNewFakeTransportAddress(), emptyMap(), roles.toSet(), Version.CURRENT
    )

    private fun clusterStateWithNodes(vararg nodes: DiscoveryNode) =
        clusterStateWithNodes(nodes.toList(), null)

    private fun clusterStateWithNodes(
        nodes: List<DiscoveryNode>,
        tasks: PersistentTasksCustomMetadata?
    ): ClusterState {
        val nodesBuilder = DiscoveryNodes.builder()
        nodes.forEach { nodesBuilder.add(it) }
        val metadataBuilder = Metadata.builder()
        if (tasks != null) {
            metadataBuilder.putCustom(PersistentTasksCustomMetadata.TYPE, tasks)
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodesBuilder)
            .metadata(metadataBuilder)
            .build()
    }
}

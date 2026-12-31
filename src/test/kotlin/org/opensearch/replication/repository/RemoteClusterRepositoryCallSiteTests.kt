/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.replication.repository

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.mockito.Mockito
import org.opensearch.OpenSearchTimeoutException
import org.opensearch.Version
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.cluster.metadata.RepositoryMetadata
import org.opensearch.cluster.node.DiscoveryNode
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.commons.ConfigConstants
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.index.shard.ShardId
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indices.recovery.RecoverySettings
import org.opensearch.replication.ReplicationSettings
import org.opensearch.replication.action.repository.ReleaseLeaderResourcesAction
import org.opensearch.replication.metadata.ReplicationMetadataManager
import org.opensearch.replication.metadata.ReplicationOverallState
import org.opensearch.replication.metadata.store.ReplicationContext
import org.opensearch.replication.metadata.store.ReplicationMetadata
import org.opensearch.replication.metadata.store.ReplicationMetadataStore
import org.opensearch.replication.metadata.store.ReplicationStoreMetadataType
import org.opensearch.replication.util.SecurityContext
import org.opensearch.replication.util.toInjectedRoles
import org.opensearch.test.ClusterServiceUtils
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.test.client.NoOpClient
import org.opensearch.threadpool.TestThreadPool
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import java.util.Collections
import java.util.concurrent.TimeUnit

/** The repository's restore helpers, run through their real call sites with a client that never answers. */
@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class RemoteClusterRepositoryCallSiteTests : OpenSearchTestCase() {

    private lateinit var threadPool: ThreadPool
    private lateinit var clusterService: ClusterService
    private val sent: MutableList<String> = Collections.synchronizedList(mutableListOf())

    override fun setUp() {
        super.setUp()
        threadPool = TestThreadPool(javaClass.simpleName)
        clusterService = ClusterServiceUtils.createClusterService(threadPool)
    }

    override fun tearDown() {
        clusterService.close()
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS)
        super.tearDown()
    }

    fun testTheLeaderReleaseIsSentWithTheInjectedRolesAndDoesNotWait() {
        val repository = repository(SilentClient(threadPool))
        val node = DiscoveryNode("leader-node", buildNewFakeTransportAddress(), Version.CURRENT)

        val caller = Thread {
            repository.releaseLeaderResources("restore", node, ShardId("leader", "_na_", 0),
                ShardId("follower", "_na_", 0), metadata())
        }
        caller.start()
        caller.join(5_000)

        assertFalse("the release returns without waiting for the leader", caller.isAlive)
        assertEquals(listOf("${ReleaseLeaderResourcesAction.NAME} with roles ${SecurityContext.ADMIN_USER.toInjectedRoles()}"), sent)
    }

    fun testTheMetadataReadFailsAfterItsTimeLimit() {
        ClusterServiceUtils.setState(clusterService, stateWithStore())
        val repository = repository(SilentClient(threadPool))

        val failure = runBlocking {
            // A guard for the test itself: without the time limit the read would wait for ever
            withTimeout(10_000) {
                try {
                    repository.getReplicationMetadata("follower", timeoutMillis = 200)
                    null
                } catch (e: OpenSearchTimeoutException) {
                    e
                }
            }
        }
        assertNotNull("the read fails with a timeout", failure)
    }

    private fun repository(client: Client): RemoteClusterRepository {
        val store = ReplicationMetadataStore(client, clusterService, NamedXContentRegistry.EMPTY)
        val manager = ReplicationMetadataManager(clusterService, client, store)
        val recoverySettings = RecoverySettings(Settings.EMPTY, ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
        return RemoteClusterRepository(RepositoryMetadata(REMOTE_REPOSITORY_PREFIX + "leader", REMOTE_REPOSITORY_TYPE, Settings.EMPTY),
            client, clusterService, recoverySettings, manager, Mockito.mock(ReplicationSettings::class.java))
    }

    private fun metadata() = ReplicationMetadata("leader", ReplicationStoreMetadataType.INDEX.name,
        ReplicationOverallState.RUNNING.name, "reason", ReplicationContext("follower"), ReplicationContext("leader"), Settings.EMPTY)

    private fun stateWithStore(): ClusterState {
        val index = IndexMetadata.builder(ReplicationMetadataStore.REPLICATION_CONFIG_SYSTEM_INDEX)
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build()
        return ClusterState.builder(clusterService.state())
            .metadata(Metadata.builder(clusterService.state().metadata()).put(index, false))
            .routingTable(RoutingTable.builder().addAsNew(index).build())
            .build()
    }

    /** Records each request with the injected roles in context, and never answers, as a slow leader would not. */
    private inner class SilentClient(threadPool: ThreadPool) : NoOpClient(threadPool) {
        override fun getRemoteClusterClient(clusterAlias: String): Client = this

        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>
        ) {
            sent.add("${action.name()} with roles ${threadPool().threadContext.getTransient<String>(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES)}")
        }
    }
}

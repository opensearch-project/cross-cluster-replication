/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.replication.metadata

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.mockito.Mockito
import org.opensearch.Version
import org.opensearch.action.ActionRequest
import org.opensearch.action.DocWriteResponse
import org.opensearch.action.ActionType
import org.opensearch.action.admin.cluster.health.ClusterHealthAction
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse
import org.opensearch.action.admin.indices.mapping.put.PutMappingAction
import org.opensearch.action.index.IndexAction
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.health.ClusterHealthStatus
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.CheckedRunnable
import org.opensearch.common.settings.Settings
import org.opensearch.commons.ConfigConstants
import org.opensearch.commons.authuser.User
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.identity.NamedPrincipal
import org.opensearch.identity.PluginSubject
import org.opensearch.replication.action.pause.PauseIndexReplicationAction
import org.opensearch.replication.action.pause.PauseIndexReplicationRequest
import org.opensearch.replication.action.replicationstatedetails.UpdateReplicationStateAction
import org.opensearch.replication.metadata.store.ReplicationContext
import org.opensearch.replication.metadata.store.ReplicationMetadata
import org.opensearch.replication.metadata.store.ReplicationMetadataStore
import org.opensearch.replication.metadata.store.ReplicationStoreMetadataType
import org.opensearch.replication.util.PluginClient
import org.opensearch.replication.util.coroutineContext
import org.opensearch.replication.util.suspendExecute
import org.opensearch.replication.util.toInjectedRoles
import org.opensearch.test.ClusterServiceUtils
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.test.client.NoOpClient
import org.opensearch.threadpool.TestThreadPool
import org.opensearch.threadpool.ThreadPool
import java.security.Principal
import java.util.Collections
import java.util.concurrent.TimeUnit

/**
 * The manager's own requests run as the plugin subject, and a request with injected roles sent before or after them in
 * the same coroutine still carries its roles, while the plugin subject's requests carry none.
 */
@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class ReplicationMetadataManagerPluginSubjectTests : OpenSearchTestCase() {

    companion object {
        private const val IDENTITY = "identity"
        private const val CALLER = "caller"
        private const val SUBJECT = "plugin"
        private const val INDEX = ReplicationMetadataStore.REPLICATION_CONFIG_SYSTEM_INDEX
        private val FOLLOWER_USER = User("follower", listOf("backend"), listOf("follower_role"), listOf())
    }

    private lateinit var threadPool: ThreadPool
    private lateinit var clusterService: ClusterService
    private val calls: MutableList<String> = Collections.synchronizedList(mutableListOf())

    override fun setUp() {
        super.setUp()
        threadPool = TestThreadPool(javaClass.simpleName)
        clusterService = ClusterServiceUtils.createClusterService(threadPool)
        ClusterServiceUtils.setState(clusterService, stateWithStore())
        threadPool.threadContext.putTransient(IDENTITY, CALLER)
    }

    override fun tearDown() {
        clusterService.close()
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS)
        super.tearDown()
    }

    fun testInjectedRolesReachOnlyTheirOwnRequestsAroundPluginSubjectRequests() {
        val nodeClient = RecordingClient(threadPool)
        val pluginClient = PluginClient(RecordingClient(threadPool))
        pluginClient.setSubject(MarkingSubject(threadPool))
        val manager = ReplicationMetadataManager(clusterService, pluginClient,
            ReplicationMetadataStore(pluginClient, clusterService, NamedXContentRegistry.EMPTY))
        val replicationMetadata = metadata()

        runBlocking {
            withContext(threadPool.coroutineContext(ThreadPool.Names.GENERIC)) {
                nodeClient.suspendExecute(replicationMetadata, PauseIndexReplicationAction.INSTANCE,
                    PauseIndexReplicationRequest("follower", "before"))
                manager.addIndexReplicationMetadata("follower", "conn", "leader", ReplicationOverallState.RUNNING,
                    FOLLOWER_USER, null, null, Settings.EMPTY)
                nodeClient.suspendExecute(replicationMetadata, PauseIndexReplicationAction.INSTANCE,
                    PauseIndexReplicationRequest("follower", "after"))
            }
        }

        val pause = PauseIndexReplicationAction.NAME
        val roles = FOLLOWER_USER.toInjectedRoles()
        assertEquals(
            listOf(
                "$pause as null with roles $roles",
                "${ClusterHealthAction.NAME} as $SUBJECT with roles null",
                "${PutMappingAction.NAME} as $SUBJECT with roles null",
                "${IndexAction.NAME} as $SUBJECT with roles null",
                "${UpdateReplicationStateAction.NAME} as $SUBJECT with roles null",
                "$pause as null with roles $roles"
            ),
            calls
        )
    }

    fun testRolesOnTheCallerAreNotSentWithThePluginSubjectRequests() {
        val pluginClient = PluginClient(RecordingClient(threadPool))
        pluginClient.setSubject(MarkingSubject(threadPool))
        val manager = ReplicationMetadataManager(clusterService, pluginClient,
            ReplicationMetadataStore(pluginClient, clusterService, NamedXContentRegistry.EMPTY))
        val roles = FOLLOWER_USER.toInjectedRoles()
        val threadContext = threadPool.threadContext

        val after = runBlocking {
            // The caller runs with injected roles in its context while it calls the manager
            threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES, roles)
            manager.addIndexReplicationMetadata("follower", "conn", "leader", ReplicationOverallState.RUNNING,
                FOLLOWER_USER, null, null, Settings.EMPTY)
            threadContext.getTransient<String>(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES)
        }

        assertEquals(
            listOf(ClusterHealthAction.NAME, PutMappingAction.NAME, IndexAction.NAME, UpdateReplicationStateAction.NAME)
                .map { "$it as $SUBJECT with roles null" },
            calls
        )
        assertEquals("the caller's roles are back after the manager call", roles, after)
    }

    private fun metadata(): ReplicationMetadata = ReplicationMetadata(
        "conn", ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason",
        ReplicationContext("follower", FOLLOWER_USER), ReplicationContext("leader", FOLLOWER_USER), Settings.EMPTY
    )

    private fun stateWithStore(): ClusterState {
        val index = IndexMetadata.builder(INDEX)
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build()
        return ClusterState.builder(clusterService.state())
            .metadata(Metadata.builder(clusterService.state().metadata()).put(index, false))
            .routingTable(RoutingTable.builder().addAsNew(index).build())
            .build()
    }

    /** A plugin subject that marks the context it runs in, the way the security plugin's subject replaces the user. */
    private class MarkingSubject(private val threadPool: ThreadPool) : PluginSubject {
        override fun getPrincipal(): Principal = NamedPrincipal(SUBJECT)

        override fun <E : Exception> runAs(r: CheckedRunnable<E>) {
            threadPool.threadContext.stashContext().use {
                threadPool.threadContext.putTransient(IDENTITY, SUBJECT)
                r.run()
            }
        }
    }

    /** Records each action with the identity and injected roles in context, and answers it. */
    private inner class RecordingClient(threadPool: ThreadPool) : NoOpClient(threadPool) {
        @Suppress("UNCHECKED_CAST")
        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>
        ) {
            val context = threadPool().threadContext
            calls.add("${action.name()} as ${context.getTransient<String>(IDENTITY)} with roles " +
                context.getTransient<String>(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES))
            val response: ActionResponse = when (action.name()) {
                ClusterHealthAction.NAME -> Mockito.mock(ClusterHealthResponse::class.java).also {
                    Mockito.`when`(it.status).thenReturn(ClusterHealthStatus.GREEN)
                }
                IndexAction.NAME -> Mockito.mock(IndexResponse::class.java).also {
                    Mockito.`when`(it.result).thenReturn(DocWriteResponse.Result.CREATED)
                }
                PutMappingAction.NAME, UpdateReplicationStateAction.NAME, PauseIndexReplicationAction.NAME -> AcknowledgedResponse(true)
                else -> throw AssertionError("unexpected action ${action.name()}")
            }
            listener.onResponse(response as Response)
        }
    }
}

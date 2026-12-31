/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.replication.util

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.commons.authuser.User
import org.opensearch.commons.ConfigConstants
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.replication.action.repository.ReleaseLeaderResourcesAction
import org.opensearch.replication.action.repository.ReleaseLeaderResourcesRequest
import org.opensearch.replication.metadata.store.ReplicationContext
import org.opensearch.replication.metadata.store.ReplicationMetadata
import org.opensearch.replication.metadata.store.ReplicationStoreMetadataType
import org.opensearch.replication.metadata.ReplicationOverallState
import org.opensearch.common.settings.Settings
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.test.client.NoOpClient
import org.opensearch.threadpool.TestThreadPool
import org.opensearch.threadpool.ThreadPool
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/** The asynchronous [execute] with a replication context: what the request carries, and what the caller keeps. */
@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class ExecuteWithReplicationContextTests : OpenSearchTestCase() {

    private lateinit var threadPool: TestThreadPool

    override fun setUp() {
        super.setUp()
        threadPool = TestThreadPool("ExecuteWithReplicationContextTests")
    }

    override fun tearDown() {
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS)
        super.tearDown()
    }

    fun `test the request carries the injected roles and the caller keeps its own context`() {
        val pending = AtomicReference<ActionListener<AcknowledgedResponse>>()
        val dispatchedRoles = AtomicReference<String?>()
        val dispatchedCaller = AtomicReference<String?>()
        val client = object : NoOpClient(threadPool) {
            @Suppress("UNCHECKED_CAST")
            override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
                action: ActionType<Response>,
                request: Request,
                listener: ActionListener<Response>
            ) {
                dispatchedRoles.set(threadPool.threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES))
                dispatchedCaller.set(threadPool.threadContext.getTransient(CALLER))
                pending.set(listener as ActionListener<AcknowledgedResponse>)
            }
        }
        val threadContext = threadPool.threadContext
        threadContext.putTransient(CALLER, "caller")

        val answeredCaller = AtomicReference<String?>("unset")
        val answeredRoles = AtomicReference<String?>("unset")
        val answered = CountDownLatch(1)
        client.execute(replicationMetadata(), ReleaseLeaderResourcesAction.INSTANCE, releaseRequest(),
            object : ActionListener<AcknowledgedResponse> {
                override fun onResponse(response: AcknowledgedResponse) {
                    answeredCaller.set(threadContext.getTransient(CALLER))
                    answeredRoles.set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES))
                    answered.countDown()
                }

                override fun onFailure(e: Exception) {
                    answered.countDown()
                }
            })

        // The call returns before any response.
        assertNotNull("the request was sent", pending.get())
        assertEquals(1L, answered.count)
        // The request carried the injected roles and none of the caller's context.
        assertEquals(SecurityContext.ADMIN_USER.toInjectedRoles(), dispatchedRoles.get())
        assertNull(dispatchedCaller.get())
        // The caller's thread has its own context back, without the injected roles.
        assertEquals("caller", threadContext.getTransient<String>(CALLER))
        assertNull(threadContext.getTransient<String>(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES))

        // The response arrives on another thread, which holds no context of its own.
        // The executor keeps the submitting thread's context, so submit from an empty one.
        threadContext.stashContext().use {
            threadPool.generic().execute { pending.get().onResponse(AcknowledgedResponse(true)) }
        }
        assertTrue(answered.await(10, TimeUnit.SECONDS))
        assertEquals("the listener runs in the caller's context", "caller", answeredCaller.get())
        assertNull("the listener does not see the injected roles", answeredRoles.get())
    }

    private fun replicationMetadata(): ReplicationMetadata {
        val user = User("follower", listOf("backend"), listOf("follower_role"), listOf())
        return ReplicationMetadata("connection", ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name,
            "reason", ReplicationContext("follower", user), ReplicationContext("leader", user), Settings.EMPTY)
    }

    private fun releaseRequest(): ReleaseLeaderResourcesRequest {
        val node = org.opensearch.cluster.node.DiscoveryNode("leader", buildNewFakeTransportAddress(), org.opensearch.Version.CURRENT)
        val shardId = org.opensearch.core.index.shard.ShardId("leader", "_na_", 0)
        return ReleaseLeaderResourcesRequest("restore", node, shardId, "follower-cluster", org.opensearch.core.index.shard.ShardId("follower", "_na_", 0))
    }

    private companion object {
        const val CALLER = "test-caller"
    }
}

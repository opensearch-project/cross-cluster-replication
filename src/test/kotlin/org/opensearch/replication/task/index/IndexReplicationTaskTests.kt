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
import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.spy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.async
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.withTimeout
import org.opensearch.commons.ConfigConstants
import org.opensearch.commons.replication.action.ReplicationActions
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.assertj.core.api.Assertions.assertThat
import org.junit.Before
import org.mockito.Mockito
import org.opensearch.OpenSearchException
import org.opensearch.ResourceAlreadyExistsException
import org.opensearch.Version
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.replication.action.pause.PauseIndexReplicationAction
import org.opensearch.replication.action.pause.PauseIndexReplicationRequest
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.ClusterStateObserver
import org.opensearch.cluster.RestoreInProgress
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.cluster.node.DiscoveryNode
import org.opensearch.cluster.node.DiscoveryNodeRole
import org.opensearch.cluster.node.DiscoveryNodes
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.cluster.routing.RecoverySource
import org.opensearch.cluster.routing.ShardRouting
import org.opensearch.cluster.routing.UnassignedInfo
import org.opensearch.repositories.IndexId
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest
import org.opensearch.cluster.routing.IndexRoutingTable
import org.opensearch.cluster.routing.ShardRoutingState
import org.opensearch.cluster.routing.TestShardRouting
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.settings.SettingsModule
import org.opensearch.core.common.unit.ByteSizeUnit
import org.opensearch.core.common.unit.ByteSizeValue
import org.opensearch.index.IndexSettings
import org.opensearch.common.settings.IndexScopedSettings
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.persistent.PersistentTaskParams
import org.opensearch.persistent.PersistentTasksCustomMetadata
import org.opensearch.persistent.PersistentTasksService
import org.opensearch.replication.ReplicationPlugin
import org.opensearch.replication.ReplicationSettings
import org.opensearch.replication.metadata.ReplicationMetadataManager
import org.opensearch.replication.metadata.ReplicationOverallState
import org.opensearch.replication.metadata.store.ReplicationContext
import org.opensearch.replication.metadata.store.ReplicationMetadata
import org.opensearch.replication.metadata.store.ReplicationMetadataStore
import org.opensearch.replication.metadata.store.ReplicationMetadataStore.Companion.REPLICATION_CONFIG_SYSTEM_INDEX
import org.opensearch.replication.metadata.store.ReplicationStoreMetadataType
import org.opensearch.replication.repository.REMOTE_REPOSITORY_PREFIX
import org.opensearch.replication.task.CrossClusterReplicationTask
import org.opensearch.replication.task.ReplicationState
import org.opensearch.replication.task.shard.ShardReplicationExecutor
import org.opensearch.replication.task.shard.ShardReplicationParams
import org.opensearch.snapshots.Snapshot
import org.opensearch.snapshots.SnapshotId
import org.opensearch.core.tasks.TaskId.EMPTY_TASK_ID
import org.opensearch.tasks.TaskManager
import org.opensearch.test.ClusterServiceUtils
import org.opensearch.test.ClusterServiceUtils.setState
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.TestThreadPool
import org.opensearch.transport.RemoteTransportException
import java.util.*
import java.util.concurrent.TimeUnit

@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class IndexReplicationTaskTests : OpenSearchTestCase()  {

    companion object {
        var currentTaskState :IndexReplicationState = InitialState
        var stateChanges :Int = 0
        var restoreNotNull = false
        var restoreFails = false
        var primaryRecovering = false
        var leaderUnreachable = false
        var followerIndexMissing = false
        var deleteFailures = 0
        var deleteHangs = false
        var failNextFailedStateUpdate = false
        var onRestoreCall: (() -> Unit)? = null
        var onDelete: (() -> Unit)? = null

        // Recorded by NoOpClient so cleanup()'s effects can be asserted.
        val deletedIndices :MutableList<String> = mutableListOf()
        var removedRetentionLeases :Int = 0
        val cleanupActions :MutableList<String> = mutableListOf()

        var followerIndex = "follower-index"
        var connectionName = "leader-cluster"
        var remoteCluster = "remote-cluster"

        var leaderTranslogGenerationThresholdSize: ByteSizeValue =
                ReplicationPlugin.REPLICATION_FOLLOWER_LEADER_TRANSLOG_GENERATION_THRESHOLD_SIZE.getDefault(Settings.EMPTY)
        val leaderSettingsUpdates: MutableList<UpdateSettingsRequest> = Collections.synchronizedList(ArrayList())
    }

    @Before
    fun resetLeaderTranslogSettingsCapture() {
        leaderTranslogGenerationThresholdSize =
                ReplicationPlugin.REPLICATION_FOLLOWER_LEADER_TRANSLOG_GENERATION_THRESHOLD_SIZE.getDefault(Settings.EMPTY)
        leaderSettingsUpdates.clear()
    }

    var threadPool = TestThreadPool("ReplicationPluginTest")
    var clusterService  = ClusterServiceUtils.createClusterService(threadPool)

    fun testExecute() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        var taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        var rc = ReplicationContext(followerIndex)
        var rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        //Update ClusterState to say restore started
        val state: ClusterState = clusterService.state()

        var newClusterState: ClusterState

        // Updating cluster state
        var builder: ClusterState.Builder
        val indices: MutableList<String> = ArrayList()
        indices.add(followerIndex)
        val snapshot = Snapshot("$REMOTE_REPOSITORY_PREFIX$connectionName", SnapshotId("randomAlphaOfLength", "randomAlphaOfLength"))
        val restoreEntry = RestoreInProgress.Entry("restoreUUID", snapshot, RestoreInProgress.State.INIT, Collections.unmodifiableList(ArrayList<String>(indices)),
                null)

        // Update metadata store index as well
        var metaBuilder = Metadata.builder()
        metaBuilder.put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
        var metadata = metaBuilder.build()
        var routingTableBuilder = RoutingTable.builder()
        routingTableBuilder.addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
        var routingTable = routingTableBuilder.build()

        builder = ClusterState.builder(state).routingTable(routingTable)
        builder.putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder(
                state.custom(RestoreInProgress.TYPE, RestoreInProgress.EMPTY)).add(restoreEntry).build())

        newClusterState = builder.build()
        setState(clusterService, newClusterState)

        val job = this.launch{
            replicationTask.execute(this, InitialState)
        }

        // Delay to let task execute
        delay(1000)

        // Assert we move to RESTORING .. This is blocking and won't let the test run
        assertBusy({
            assertThat(currentTaskState == RestoreState).isTrue()
        },  1, TimeUnit.SECONDS)

        assertLeaderTranslogSettingsPushed(ByteSizeValue(32, ByteSizeUnit.MB))


        //Complete the Restore
        metaBuilder = Metadata.builder()
        metaBuilder.put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
        metadata = metaBuilder.build()
        routingTableBuilder = RoutingTable.builder()
        routingTableBuilder.addAsNew(metadata.index(followerIndex))
        routingTable = routingTableBuilder.build()

        builder = ClusterState.builder(state).routingTable(routingTable)
        builder.putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder(
                state.custom(RestoreInProgress.TYPE, RestoreInProgress.EMPTY)).build())

        newClusterState = builder.build()
        setState(clusterService, newClusterState)

        delay(1000)

        assertBusy {
            assertThat(currentTaskState == MonitoringState).isTrue()
        }

        job.cancel()

    }

    fun testLeaderTranslogGenerationThresholdSizeOverrideIsPushedToLeader() = runBlocking {
        leaderTranslogGenerationThresholdSize = ByteSizeValue(2, ByteSizeUnit.MB)
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        val taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        val rc = ReplicationContext(followerIndex)
        val rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        val state: ClusterState = clusterService.state()
        val metadata = Metadata.builder()
                .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
                .build()
        val routingTable = RoutingTable.builder().addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX)).build()
        setState(clusterService, ClusterState.builder(state).routingTable(routingTable)
                .putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder(RestoreInProgress.EMPTY).build()).build())

        val job = this.launch {
            replicationTask.execute(this, InitialState)
        }

        // runBlocking is single-threaded: yield to the task instead of blocking in assertBusy
        var attempts = 0
        while (pushedLeaderTranslogSettingsUpdates().isEmpty() && attempts++ < 50) {
            delay(100)
        }
        assertLeaderTranslogSettingsPushed(ByteSizeValue(2, ByteSizeUnit.MB))

        job.cancel()
    }

    private fun pushedLeaderTranslogSettingsUpdates(): List<UpdateSettingsRequest> {
        // leader and follower share a name here, so identify the leader update by the pruning key
        return leaderSettingsUpdates.filter {
            it.indices().contains(followerIndex) && it.settings().hasValue(ReplicationPlugin.REPLICATION_INDEX_TRANSLOG_PRUNING_ENABLED_SETTING.key)
        }
    }

    private fun assertLeaderTranslogSettingsPushed(expectedGenerationThresholdSize: ByteSizeValue) {
        val pushed = pushedLeaderTranslogSettingsUpdates()
        assertThat(pushed).describedAs("translog settings update on the leader index").isNotEmpty
        val settings = pushed.last().settings()
        assertThat(settings.getAsBoolean(ReplicationPlugin.REPLICATION_INDEX_TRANSLOG_PRUNING_ENABLED_SETTING.key, false)).isTrue()
        assertThat(settings.getAsBytesSize(IndexSettings.INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING.key, null))
                .isEqualTo(expectedGenerationThresholdSize)
    }

    fun testStartNewShardTasks() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        var taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        var rc = ReplicationContext(followerIndex)
        var rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        // Build cluster state
        val indices: MutableList<String> = ArrayList()
        indices.add(followerIndex)
        var metadata = Metadata.builder()
            .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(2).numberOfReplicas(0))
            .build()
        var routingTableBuilder = RoutingTable.builder()
            .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
            .addAsNew(metadata.index(followerIndex))
        var newClusterState = ClusterState.builder(clusterService.state()).routingTable(routingTableBuilder.build()).build()
        setState(clusterService, newClusterState)

        // Try starting shard tasks
        val shardTasks = replicationTask.startNewOrMissingShardTasks()
        assertThat(shardTasks.size == 2).isTrue
    }


    fun testStartMissingShardTasks() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        var taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        var rc = ReplicationContext(followerIndex)
        var rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        // Build cluster state
        val indices: MutableList<String> = ArrayList()
        indices.add(followerIndex)

        val tasks = PersistentTasksCustomMetadata.builder()
        var sId = ShardId(Index(followerIndex, "_na_"), 0)
        tasks.addTask<PersistentTaskParams>( "replication:0", ShardReplicationExecutor.TASK_NAME, ShardReplicationParams("remoteCluster", sId,  sId),
            PersistentTasksCustomMetadata.Assignment("other_node_", "test assignment on other node"))

        var metadata = Metadata.builder()
            .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(2).numberOfReplicas(0))
            .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
            .build()
        var routingTableBuilder = RoutingTable.builder()
            .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
            .addAsNew(metadata.index(followerIndex))
        var newClusterState = ClusterState.builder(clusterService.state()).routingTable(routingTableBuilder.build()).build()
        setState(clusterService, newClusterState)

        // Try starting shard tasks
        val shardTasks = replicationTask.startNewOrMissingShardTasks()
        assertThat(shardTasks.size == 2).isTrue
    }

    fun testIsTrackingTaskForIndex() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        var taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        var rc = ReplicationContext(followerIndex)
        var rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        // when index replication task is valid
        var tasks = PersistentTasksCustomMetadata.builder()
        var leaderIndex = Index(followerIndex, "_na_")
        tasks.addTask<PersistentTaskParams>( "replication:0", IndexReplicationExecutor.TASK_NAME, IndexReplicationParams("remoteCluster", leaderIndex,  followerIndex),
                PersistentTasksCustomMetadata.Assignment("same_node", "test assignment on other node"))

        var metadata = Metadata.builder()
                .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
                .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(2).numberOfReplicas(0))
                .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                .build()
        var routingTableBuilder = RoutingTable.builder()
                .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
                .addAsNew(metadata.index(followerIndex))
        var discoveryNodesBuilder = DiscoveryNodes.Builder()
                .localNodeId("same_node")
        var newClusterState = ClusterState.builder(clusterService.state())
                .metadata(metadata)
                .routingTable(routingTableBuilder.build())
                .nodes(discoveryNodesBuilder.build()).build()
        setState(clusterService, newClusterState)
        assertThat(replicationTask.isTrackingTaskForIndex()).isTrue

        // when index replication task is not valid
        tasks = PersistentTasksCustomMetadata.builder()
        leaderIndex = Index(followerIndex, "_na_")
        tasks.addTask<PersistentTaskParams>( "replication:0", IndexReplicationExecutor.TASK_NAME, IndexReplicationParams("remoteCluster", leaderIndex,  followerIndex),
                PersistentTasksCustomMetadata.Assignment("other_node", "test assignment on other node"))

        metadata = Metadata.builder()
                .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
                .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(2).numberOfReplicas(0))
                .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                .build()
        routingTableBuilder = RoutingTable.builder()
                .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
                .addAsNew(metadata.index(followerIndex))
        discoveryNodesBuilder = DiscoveryNodes.Builder()
                .localNodeId("same_node")
        newClusterState = ClusterState.builder(clusterService.state())
                .metadata(metadata)
                .routingTable(routingTableBuilder.build())
                .nodes(discoveryNodesBuilder.build()).build()
        setState(clusterService, newClusterState)
        assertThat(replicationTask.isTrackingTaskForIndex()).isFalse
    }

    /**
     * Several shard tasks fail together. The first auto-pause is accepted by the cluster manager, but this node has
     * not applied the PAUSED cluster state yet, so the index task still sees the failed shard tasks and pauses again.
     * The second pause answers "already paused". That must not move the replication to FAILED.
     */
    fun testRepeatedAutoPauseAfterShardFailuresDoesNotFailReplication() = runBlocking {
        val client = PauseClient("testName") { attempt, request ->
            if (attempt == 1) null else ResourceAlreadyExistsException("Index ${request.indexName} is already paused")
        }
        val replicationTask = runAutoPause(client, expectedPauses = 2)

        assertThat(client.pauseRequests.size).describedAs("auto-pause requests").isGreaterThanOrEqualTo(2)
        assertThat(client.pauseRequests[0].reason).startsWith(IndexReplicationTask.AUTOPAUSED_REASON_PREFIX)
        assertThat(currentTaskState).describedAs("index task state after repeated auto-pause").isNotInstanceOf(FailedState::class.java)
        assertThat(isTaskScopeActive(replicationTask)).describedAs("index task scope after auto-pause").isFalse()
    }

    /**
     * The "already paused" answer comes back from the cluster manager wrapped in a transport exception. It must still
     * count as a completed auto-pause: no FAILED state, and the index task ends.
     */
    fun testAutoPauseAnsweredWithWrappedAlreadyPausedDoesNotFailReplication() = runBlocking {
        val client = PauseClient("testName") { _, request ->
            RemoteTransportException("[cluster-manager][cluster:admin/plugins/replication/index/pause]",
                    ResourceAlreadyExistsException("Index ${request.indexName} is already paused"))
        }
        val replicationTask = runAutoPause(client, expectedPauses = 1)

        assertThat(client.pauseRequests).describedAs("auto-pause requests").isNotEmpty
        assertThat(currentTaskState).describedAs("index task state after already-paused answer").isNotInstanceOf(FailedState::class.java)
        assertThat(isTaskScopeActive(replicationTask)).describedAs("index task scope after auto-pause").isFalse()
    }

    /**
     * The stop after the leader index is deleted is sent with no user and does not hold the coroutine's thread while
     * it waits for the answer.
     */
    fun testStopAfterLeaderDeletionIsSentWithNoUserAndDoesNotBlock() {
        val client = StopClient("testName")
        val replicationTask = createIndexReplicationTask(client)
        val dispatcher = java.util.concurrent.Executors.newSingleThreadExecutor().asCoroutineDispatcher()
        try {
            runBlocking {
                val stop = async(dispatcher) {
                    client.threadPool().threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, "caller|role")
                    replicationTask.stopReplication(FailedState(emptyMap(), "leader index deleted"))
                }
                assertBusy { assertEquals("the stop was sent", 1, client.stopUsers.size) }
                // The single thread of the dispatcher is free while the stop waits, so other work runs on it.
                val ran = java.util.concurrent.CountDownLatch(1)
                dispatcher.executor.execute { ran.countDown() }
                val other = if (ran.await(2, TimeUnit.SECONDS)) "ran" else null
                // Answer before asserting, so a blocked thread is released and the test ends
                client.answer()
                val result = withTimeout(5_000) { stop.await() }

                assertEquals("the stop does not hold the coroutine's thread", "ran", other)
                assertEquals("the stop carries no user", listOf<String?>(null), client.stopUsers)
                assertEquals(CompletedState, result)
            }
        } finally {
            dispatcher.close()
        }
    }

    /**
     * A pause that fails for any reason other than "already paused" leaves the index unpaused, so the index task must
     * still report the failure and keep the original shard failure in the message.
     */
    fun testAutoPauseFailureOtherThanAlreadyPausedFailsReplication() = runBlocking {
        val client = PauseClient("testName") { _, _ -> IllegalStateException("Cannot pause when in FAILED state") }
        val replicationTask = runAutoPause(client, expectedPauses = 1)

        assertThat(client.pauseRequests).describedAs("auto-pause requests").isNotEmpty
        assertThat(currentTaskState).describedAs("index task state after a failed pause").isInstanceOf(FailedState::class.java)
        val errorMsg = (currentTaskState as FailedState).errorMsg
        assertThat(errorMsg).startsWith("Pause failed with \"Cannot pause when in FAILED state\"")
        assertThat(errorMsg).contains("shard 0 failed").contains("shard 1 failed")
        assertThat(isTaskScopeActive(replicationTask)).describedAs("index task scope after a failed pause").isTrue()
    }

    /**
     * Puts two shard tasks of the follower index in FailedState in this node's cluster state, runs the index task from
     * FOLLOWING, and waits until it has sent [expectedPauses] pause requests or persisted a FailedState.
     */
    private suspend fun CoroutineScope.runAutoPause(client: PauseClient, expectedPauses: Int): IndexReplicationTask {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask(client))
        replicationTask.setPersistent(Mockito.mock(TaskManager::class.java))
        val rc = ReplicationContext(followerIndex)
        replicationTask.setReplicationMetadata(ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name,
                ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY))

        val tasks = PersistentTasksCustomMetadata.builder()
        for (shard in 0..1) {
            val sId = ShardId(Index(followerIndex, "_na_"), shard)
            val taskId = "replication:$shard"
            tasks.addTask<PersistentTaskParams>(taskId, ShardReplicationExecutor.TASK_NAME, ShardReplicationParams(remoteCluster, sId, sId),
                    PersistentTasksCustomMetadata.Assignment("other_node_", "test assignment on other node"))
            tasks.updateTaskState(taskId, org.opensearch.replication.task.shard.FailedState(OpenSearchException("shard $shard failed")))
        }
        val metadata = Metadata.builder()
                .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(2).numberOfReplicas(0))
                .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                .build()
        val routingTable = RoutingTable.builder().addAsNew(metadata.index(followerIndex)).build()
        setState(clusterService, ClusterState.builder(clusterService.state()).metadata(metadata).routingTable(routingTable).build())

        currentTaskState = FollowingState(emptyMap())
        val job = launch {
            replicationTask.execute(this, FollowingState(emptyMap()))
        }

        var attempts = 0
        while (client.pauseRequests.size < expectedPauses && currentTaskState !is FailedState && attempts++ < 150) {
            delay(100)
        }
        delay(500)
        job.cancel()
        return replicationTask
    }

    // The task's own coroutine scope is what cancelTask() cancels; it is private to CrossClusterReplicationTask.
    private fun isTaskScopeActive(task: IndexReplicationTask): Boolean {
        val field = CrossClusterReplicationTask::class.java.getDeclaredField("overallTaskScope")
        field.isAccessible = true
        return (field.get(task) as CoroutineScope).isActive
    }


    /** A bootstrap that fails out of RESTORING removes the partial restore before FAILED is persisted. */
    fun testBootstrapFailureRemovesPartialRestore() = runBlocking {
        val replicationTask = newTask()
        val localNodeId = clusterService.state().nodes.localNodeId

        // The follower index is deliberately absent from the routing table, otherwise the task treats this
        // as a resume and skips the restore entirely.
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(metadataWithAssignedIndexTask(localNodeId))
                .routingTable(RoutingTable.builder()
                        .addAsNew(storeIndexMetadata())
                        .build())
                .putCustom(RestoreInProgress.TYPE, restoreEntry(RestoreInProgress.State.INIT))
                .build())

        val job = this.launch { replicationTask.execute(this, InitialState) }
        awaitTaskState(RestoreState)

        // The restore created the follower index and then failed, which is what leaves the half restored
        // index behind.
        setState(clusterService, failedRestoreState())

        withTimeout(30000) { job.join() }

        assertThat(currentTaskState).isInstanceOf(FailedState::class.java)
        assertThat(deletedIndices).containsExactly(followerIndex)
        assertThat(removedRetentionLeases)
                .`as`("leader side retention leases taken during bootstrap must be released")
                .isEqualTo(1)
        assertThat(cleanupActions)
                .`as`("leases go first: once the index is gone a retried _start can take the same lease ID")
                .containsExactly("lease", "delete")

        replicationTask.runCleanup()
        assertThat(cleanupActions).`as`("cleanup() has nothing left to remove").containsExactly("lease", "delete")
    }

    /** An unreachable leader must not stop the delete that clears the RED index. */
    fun testCancelRestoreDeletesWhenLeaderUnreachable() = runBlocking {
        val replicationTask = newTask()
        leaderUnreachable = true
        replicationTask.cancelRestoreLeaseTimeoutMs = 100
        runFailedRestore(replicationTask)
        assertThat(deletedIndices).containsExactly(followerIndex)
        assertThat(removedRetentionLeases).isEqualTo(0)
    }

    /** The restore can fail before the follower index exists; there is nothing to remove. */
    fun testRestoreFailureWithoutFollowerIndexFails() = runBlocking {
        runFailedRestore(newTask(), followerPresent = false)
        assertThat(cleanupActions).isEmpty()
        assertThat((currentTaskState as FailedState).errorMsg).isEqualTo("restore failed")
    }

    /** The index can disappear between the ownership check and the delete; the failure is still persisted. */
    fun testCancelRestoreToleratesMissingFollowerIndex() = runBlocking {
        followerIndexMissing = true
        runFailedRestore(newTask())
        assertThat(cleanupActions).containsExactly("lease", "delete")
        assertThat((currentTaskState as FailedState).errorMsg).isEqualTo("restore failed")
    }

    /** A retry must not delete an index created under the follower name after the first attempt. */
    fun testRestoreFailureKeepsIndexReplacedBetweenAttempts() = runBlocking {
        val replicationTask = newTask()
        replicationTask.cancelRestoreRetryDelayMs = 1
        deleteFailures = 1
        onDelete = {
            onDelete = null
            val replacement = IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)
                    .put(ReplicationPlugin.REPLICATED_INDEX_SETTING.key, "leader-index")
                    .put(IndexMetadata.SETTING_INDEX_UUID, "replaced-uuid")).numberOfShards(1).numberOfReplicas(0)
            setState(clusterService, ClusterState.builder(clusterService.state())
                    .metadata(Metadata.builder(clusterService.state().metadata).put(replacement)).build())
        }
        runFailedRestore(replicationTask)
        assertThat(cleanupActions.count { it == "delete" }).isEqualTo(1)
        assertThat(deletedIndices).isEmpty()
        assertThat((currentTaskState as FailedState).errorMsg).isEqualTo("restore failed")
    }

    /** If persisting FAILED fails, the same failure is persisted again; the teardown doesn't run twice. */
    fun testFailedPersistRetriesSameFailure() = runBlocking {
        failNextFailedStateUpdate = true
        runFailedRestore(newTask())
        assertThat(cleanupActions.count { it == "delete" }).isEqualTo(1)
        assertThat((currentTaskState as FailedState).errorMsg).isEqualTo("restore failed")
    }

    /** A failed delete is retried, and the leases are only removed once. */
    fun testRestoreFailureRetriesDelete() = runBlocking {
        val replicationTask = newTask()
        replicationTask.cancelRestoreRetryDelayMs = 1
        deleteFailures = 2
        runFailedRestore(replicationTask)
        assertThat(cleanupActions).containsExactly("lease", "delete", "delete", "delete")
        assertThat(deletedIndices).containsExactly(followerIndex)
        assertThat((currentTaskState as FailedState).errorMsg).isEqualTo("restore failed")
    }

    /** When every delete fails, FAILED is still persisted and tells the user how to clean up. */
    fun testRestoreFailureReportsIndexItCouldNotRemove() = runBlocking {
        val replicationTask = newTask()
        replicationTask.cancelRestoreRetryDelayMs = 1
        deleteFailures = IndexReplicationTask.CANCEL_RESTORE_DELETE_ATTEMPTS + 1
        runFailedRestore(replicationTask)
        assertThat(cleanupActions.count { it == "delete" }).isEqualTo(IndexReplicationTask.CANCEL_RESTORE_DELETE_ATTEMPTS)
        assertThat(deletedIndices).isEmpty()
        assertThat((currentTaskState as FailedState).errorMsg)
                .startsWith("restore failed")
                .contains("could not be removed; delete it, then retry _start")
    }

    /** _stop or a reassignment during the teardown must not persist FAILED; cleanup() takes over. */
    fun testCancelDuringRestoreTeardownDoesNotPersistFailure() = runBlocking {
        val replicationTask = newTask()
        replicationTask.cancelRestoreRetryDelayMs = 1
        // Cancel while the last attempt is in flight, the one case the backoff delay doesn't already cover.
        deleteFailures = IndexReplicationTask.CANCEL_RESTORE_DELETE_ATTEMPTS - 1
        deleteHangs = true
        setState(clusterService, failedRestoreState())
        val job = this.launch { replicationTask.execute(this, RestoreState) }
        withTimeout(10000) {
            while (cleanupActions.count { it == "delete" } < IndexReplicationTask.CANCEL_RESTORE_DELETE_ATTEMPTS) delay(10)
        }
        job.cancel()
        job.join()
        assertThat(currentTaskState).isNotInstanceOf(FailedState::class.java)
    }

    /** A new task for the index on this node (a retried _start) is not ours; its restore must survive. */
    fun testCleanupKeepsRestoreOfNewTaskOnSameNode() = runBlocking {
        val replicationTask = newTask(allocationId = 2)
        val localNodeId = clusterService.state().nodes.localNodeId
        val followerMetadata = Metadata.builder(metadataWithAssignedIndexTask(localNodeId)).put(followerIndexMetadata()).build()
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(RoutingTable.builder().addAsNew(storeIndexMetadata())
                        .addAsNew(followerMetadata.index(followerIndex)).build())
                .putCustom(RestoreInProgress.TYPE, restoreEntry(RestoreInProgress.State.INIT))
                .build())
        val job = this.launch { replicationTask.execute(this, RestoreState) }
        delay(100)
        job.cancel()

        replicationTask.runCleanup()

        assertThat(deletedIndices).isEmpty()
    }

    /** Setup can fail before execute() sets the task state; cleanup() must still run safely. */
    fun testCleanupBeforeExecuteDoesNotThrow() = runBlocking {
        newTask().runCleanup()
        assertThat(deletedIndices).isEmpty()
    }

    /** The same, while this node is the one tracking the task: there is no restore to remove. */
    fun testCleanupBeforeExecuteWhileTrackingKeepsFollowerIndex() = runBlocking {
        val replicationTask = newTask()
        val metadata = Metadata.builder(metadataWithAssignedIndexTask(clusterService.state().nodes.localNodeId))
                .put(followerIndexMetadata())
                .build()
        setState(clusterService, ClusterState.builder(clusterService.state()).metadata(metadata).build())
        assertThat(replicationTask.isTrackingTaskForIndex()).isTrue()

        replicationTask.runCleanup()

        assertThat(cleanupActions).isEmpty()
    }

    /** A vanished restore entry with a primary that failed to restore is torn down. */
    fun testVanishedRestoreWithFailedPrimaryRemovesPartialRestore() = runBlocking {
        failureAfterRestoreEntryVanishes { snapshotPrimary(it) }
        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** Validation also fails while a restored primary relocates; that index must not be removed. */
    fun testVanishedRestoreWithRelocatingPrimaryKeepsFollowerIndex() = runBlocking {
        failureAfterRestoreEntryVanishes {
            TestShardRouting.newShardRouting(it, clusterService.state().nodes.localNodeId, "other-node", true,
                    ShardRoutingState.RELOCATING)
        }
        assertThat(cleanupActions).isEmpty()
    }

    /** A primary lost after the restore completed recovers from its own store; that index must not be removed. */
    fun testVanishedRestoreWithLostRestoredPrimaryKeepsFollowerIndex() = runBlocking {
        failureAfterRestoreEntryVanishes {
            ShardRouting.newUnassigned(it, true, RecoverySource.ExistingStoreRecoverySource.INSTANCE,
                    UnassignedInfo(UnassignedInfo.Reason.NODE_LEFT, "node left"))
        }
        assertThat(cleanupActions).isEmpty()
    }

    /** A vanished restore entry with no follower index in the routing table fails with nothing to remove. */
    fun testVanishedRestoreWithoutFollowerIndexFails() = runBlocking {
        failureAfterRestoreEntryVanishes(primary = null)
        assertThat(cleanupActions).isEmpty()
    }

    /** Runs a task from RESTORING after the restore entry is gone, with the follower primary routed as [primary]. */
    private suspend fun failureAfterRestoreEntryVanishes(primary: ((ShardId) -> ShardRouting)?): FailedState {
        val replicationTask = newTask()
        // A primary recovery is in flight, so doesValidIndexExists() fails whatever the routing says.
        primaryRecovering = true
        setState(clusterService, followerState(primary))
        withTimeout(30000) { replicationTask.execute(this, RestoreState) }
        return currentTaskState as FailedState
    }

    /** INIT with our restore still running waits for it instead of resuming onto it or starting another. */
    fun testInitWithRestoreInProgressWaitsForIt() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({ snapshotPrimary(it) }, RestoreInProgress.State.INIT))
        val job = this.launch { replicationTask.execute(this, InitialState) }
        awaitTaskState(RestoreState)
        job.cancel()
        assertThat(cleanupActions).isEmpty()
    }

    /** INIT over a restore that failed (a reassigned task, or a failed teardown) removes it and fails. */
    fun testInitWithPartialRestoreRemovesIt() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({ snapshotPrimary(it) }))
        withTimeout(30000) { replicationTask.execute(this, InitialState) }
        assertThat(currentTaskState).isInstanceOf(FailedState::class.java)
        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** INIT over a follower index whose primaries have started is a resume. */
    fun testInitWithStartedFollowerIndexResumes() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({
            TestShardRouting.newShardRouting(it, clusterService.state().nodes.localNodeId, true, ShardRoutingState.STARTED)
        }))
        val job = this.launch { replicationTask.execute(this, InitialState) }
        // It moves on past INIT_FOLLOW quickly, so wait for any state on the resume path.
        val resumed = setOf(ReplicationState.INIT_FOLLOW, ReplicationState.FOLLOWING, ReplicationState.MONITORING)
        withTimeout(10000) { while (currentTaskState.state !in resumed) delay(10) }
        job.cancel()
        assertThat(cleanupActions).isEmpty()
    }

    /** cleanup() removes a failed restore that left no RESTORING state, such as a failure in INIT. */
    fun testCleanupRemovesPartialRestoreWithoutRestoringState() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({ snapshotPrimary(it) }))
        replicationTask.runCleanup()
        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** A partial restore is removed by the task that owns it, not by a stale or replaced one. */
    fun testCleanupOfOtherTaskKeepsPartialRestore() = runBlocking {
        val replicationTask = newTask(allocationId = 2)
        setState(clusterService, followerState({ snapshotPrimary(it) }))
        replicationTask.runCleanup()
        assertThat(cleanupActions).isEmpty()
    }

    /** A healthy restore whose primaries are still waiting to be allocated is not a partial restore. */
    fun testCleanupKeepsRestoreStillInProgress() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({ snapshotPrimary(it) }, RestoreInProgress.State.INIT))
        replicationTask.runCleanup()
        assertThat(cleanupActions).isEmpty()
    }

    /** A primary still initializing from the snapshot is not torn down. */
    fun testCleanupKeepsPrimaryStillRecovering() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({
            snapshotPrimary(it).initialize(clusterService.state().nodes.localNodeId, null, 0)
        }))
        replicationTask.runCleanup()
        assertThat(cleanupActions).isEmpty()
    }

    /** Only a restore from our leader's repository is ours to undo. */
    fun testCleanupKeepsIndexRestoredFromAnotherRepository() = runBlocking {
        val replicationTask = newTask()
        setState(clusterService, followerState({ snapshotPrimary(it, repository = "user-repository") }))
        replicationTask.runCleanup()
        assertThat(cleanupActions).isEmpty()
    }

    /** A failure after the restore completed must never delete the follower index. */
    fun testCleanupKeepsFollowerIndexOnFailureAfterRestore() = runBlocking {
        runFailedTaskThenCleanup(FailedState(emptyMap(), "shard task failed"))
        assertThat(deletedIndices).isEmpty()
    }

    /** An index that took the follower's name before the restore ran is not ours to delete. */
    fun testRestoreFailureKeepsIndexNotCreatedByReplication() = runBlocking {
        runFailedRestore(newTask(), replicated = false)
        assertThat(cleanupActions).isEmpty()
        assertThat(currentTaskState).isInstanceOf(FailedState::class.java)
    }

    /** _stop strips the replicated setting before cancelling the task, so a cancel in RESTORING must not need it. */
    fun testStopDuringRestoreRemovesPartialRestore() = runBlocking {
        val replicationTask = newTask()
        val localNodeId = clusterService.state().nodes.localNodeId
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(metadataWithAssignedIndexTask(localNodeId))
                .routingTable(RoutingTable.builder().addAsNew(storeIndexMetadata()).build())
                .putCustom(RestoreInProgress.TYPE, restoreEntry(RestoreInProgress.State.INIT))
                .build())

        val job = this.launch { replicationTask.execute(this, InitialState) }
        awaitTaskState(RestoreState)

        // The restore is still running and _stop has already stripped the setting.
        val followerMetadata = Metadata.builder(metadataWithAssignedIndexTask(localNodeId))
                .put(followerIndexMetadata(replicated = false))
                .build()
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(RoutingTable.builder()
                        .addAsNew(storeIndexMetadata())
                        .addAsNew(followerMetadata.index(followerIndex))
                        .build())
                .build())
        job.cancel()

        replicationTask.runCleanup()

        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** The restore call can fail after our restore started; that restore is removed before FAILED. */
    fun testRestoreCallFailureRemovesPartialRestore() = runBlocking {
        restoreCallFailsLeaving { followerState({ snapshotPrimary(it) }, RestoreInProgress.State.INIT) }
        assertThat(currentTaskState).isInstanceOf(FailedState::class.java)
        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** Our restore can also have failed and been cleaned up by the time the call returns. */
    fun testRestoreCallFailureRemovesRestoreThatAlreadyFailed() = runBlocking {
        restoreCallFailsLeaving { followerState({ snapshotPrimary(it) }) }
        assertThat(deletedIndices).containsExactly(followerIndex)
    }

    /** The call also fails when another index took the name first, even one carrying the replicated setting. */
    fun testRestoreCallFailureKeepsIndexItDidNotRestore() = runBlocking {
        restoreCallFailsLeaving { followerState({
            TestShardRouting.newShardRouting(it, clusterService.state().nodes.localNodeId, true, ShardRoutingState.STARTED)
        }) }
        assertThat(currentTaskState).isInstanceOf(FailedState::class.java)
        assertThat(cleanupActions).isEmpty()
    }

    /** Starts a bootstrap whose restore call fails after the cluster state becomes [after]. */
    private suspend fun restoreCallFailsLeaving(after: () -> ClusterState) {
        val replicationTask = newTask()
        restoreFails = true
        onRestoreCall = { setState(clusterService, after()) }
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(metadataWithAssignedIndexTask(clusterService.state().nodes.localNodeId))
                .routingTable(RoutingTable.builder().addAsNew(storeIndexMetadata()).build())
                .build())
        withTimeout(30000) { replicationTask.execute(this, InitialState) }
    }

    private suspend fun runFailedTaskThenCleanup(initialState: FailedState) {
        val replicationTask = newTask()
        val followerMetadata = Metadata.builder(metadataWithAssignedIndexTask(clusterService.state().nodes.localNodeId))
                .put(followerIndexMetadata()).build()
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(RoutingTable.builder().addAsNew(storeIndexMetadata())
                        .addAsNew(followerMetadata.index(followerIndex)).build())
                .build())

        withTimeout(30000) { replicationTask.execute(this, initialState) }
        replicationTask.runCleanup()
    }

    /** Runs [task] from RESTORING into a restore entry that has failed. */
    private suspend fun runFailedRestore(task: IndexReplicationTask, replicated: Boolean = true,
                                         followerPresent: Boolean = true) {
        setState(clusterService, failedRestoreState(replicated, followerPresent))
        withTimeout(30000) { task.execute(this, RestoreState) }
    }

    private fun failedRestoreState(replicated: Boolean = true, followerPresent: Boolean = true): ClusterState {
        val localNodeId = clusterService.state().nodes.localNodeId
        val metadata = Metadata.builder(metadataWithAssignedIndexTask(localNodeId))
        if (followerPresent) metadata.put(followerIndexMetadata(replicated))
        val followerMetadata = metadata.build()
        val routing = RoutingTable.builder().addAsNew(storeIndexMetadata())
        if (followerPresent) routing.addAsNew(followerMetadata.index(followerIndex))
        val failedShard = ShardId(Index(followerIndex, "_na_"), 0)
        return ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(routing.build())
                .putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder()
                        .add(RestoreInProgress.Entry("restoreUUID", ourSnapshot(), RestoreInProgress.State.FAILURE,
                                listOf(followerIndex), mapOf(failedShard to RestoreInProgress.ShardRestoreStatus(localNodeId,
                                        RestoreInProgress.State.FAILURE, "restore failed"))))
                        .build())
                .build()
    }

    /** The follower index with its one primary routed as [primary] (absent if null), plus an optional restore entry. */
    private fun followerState(primary: ((ShardId) -> ShardRouting)?, restore: RestoreInProgress.State? = null): ClusterState {
        val localNodeId = clusterService.state().nodes.localNodeId
        val followerMetadata = Metadata.builder(metadataWithAssignedIndexTask(localNodeId)).put(followerIndexMetadata()).build()
        val routing = RoutingTable.builder().addAsNew(storeIndexMetadata())
        if (primary != null) {
            val index = followerMetadata.index(followerIndex).index
            routing.add(IndexRoutingTable.builder(index).addShard(primary(ShardId(index, 0))))
        }
        return ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(routing.build())
                .putCustom(RestoreInProgress.TYPE,
                        if (restore == null) RestoreInProgress.Builder().build() else restoreEntry(restore))
                .build()
    }

    private fun restoreEntry(state: RestoreInProgress.State): RestoreInProgress = RestoreInProgress.Builder()
            .add(RestoreInProgress.Entry("restoreUUID", ourSnapshot(), state, listOf(followerIndex), null))
            .build()

    private fun ourSnapshot() = Snapshot("$REMOTE_REPOSITORY_PREFIX$connectionName", SnapshotId("snapshotName", "snapshotUUID"))

    /** An unassigned primary that has not started since being restored from [repository]. */
    private fun snapshotPrimary(shardId: ShardId, repository: String = "$REMOTE_REPOSITORY_PREFIX$connectionName") =
            ShardRouting.newUnassigned(shardId, true,
                    RecoverySource.SnapshotRecoverySource("restoreUUID", Snapshot(repository, SnapshotId("snapshotName", "snapshotUUID")),
                            Version.CURRENT, IndexId("leader-index", "leaderIndexUUID")),
                    UnassignedInfo(UnassignedInfo.Reason.NEW_INDEX_RESTORED, "restore"))

    private suspend fun newTask(allocationId: Long = 1): IndexReplicationTask {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        replicationTask.setPersistent(Mockito.mock(TaskManager::class.java), allocationId)
        val rc = ReplicationContext(followerIndex)
        replicationTask.setReplicationMetadata(ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name,
                ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY))
        return replicationTask
    }

    /** Follower index as the restore creates it: [replicated] controls the setting the restore adds. */
    private fun followerIndexMetadata(replicated: Boolean = true): IndexMetadata.Builder {
        val settings = settings(Version.CURRENT)
        if (replicated) settings.put(ReplicationPlugin.REPLICATED_INDEX_SETTING.key, "leader-index")
        return IndexMetadata.builder(followerIndex).settings(settings).numberOfShards(1).numberOfReplicas(0)
    }

    /** Polls without blocking the thread: the task runs on the same runBlocking dispatcher. */
    private suspend fun awaitTaskState(expected: IndexReplicationState) {
        withTimeout(10000) {
            while (currentTaskState != expected) delay(50)
        }
    }

    /**
     * The mirror of the test above: once the restore has finished, cleanup() must leave the follower index
     * alone. Deleting it here would destroy a live replicated index.
     */
    fun testCleanupKeepsFollowerIndexAfterRestoreCompletes() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        replicationTask.setPersistent(Mockito.mock(TaskManager::class.java))
        val rc = ReplicationContext(followerIndex)
        replicationTask.setReplicationMetadata(ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name,
                ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY))

        val snapshot = Snapshot("$REMOTE_REPOSITORY_PREFIX$connectionName", SnapshotId("snapshotName", "snapshotUUID"))
        val localNodeId = clusterService.state().nodes.localNodeId

        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(metadataWithAssignedIndexTask(localNodeId))
                .routingTable(RoutingTable.builder()
                        .addAsNew(storeIndexMetadata())
                        .build())
                .putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder()
                        .add(RestoreInProgress.Entry("restoreUUID", snapshot, RestoreInProgress.State.INIT,
                                listOf(followerIndex), null))
                        .build())
                .build())

        val job = this.launch { replicationTask.execute(this, InitialState) }
        awaitTaskState(RestoreState)

        // Restore finished: the entry is gone from cluster state and the follower index is in place.
        val followerMetadata = Metadata.builder(metadataWithAssignedIndexTask(localNodeId))
                .put(followerIndexMetadata())
                .build()
        setState(clusterService, ClusterState.builder(clusterService.state())
                .metadata(followerMetadata)
                .routingTable(RoutingTable.builder()
                        .addAsNew(storeIndexMetadata())
                        .addAsNew(followerMetadata.index(followerIndex))
                        .build())
                .putCustom(RestoreInProgress.TYPE, RestoreInProgress.Builder().build())
                .build())

        awaitTaskState(MonitoringState)
        job.cancel()

        replicationTask.runCleanup()

        assertThat(deletedIndices)
                .`as`("a fully restored follower index must never be removed by cleanup()")
                .isEmpty()
    }

    /** Metadata carrying an index replication task for [followerIndex] assigned to this node. */
    private fun metadataWithAssignedIndexTask(localNodeId: String): Metadata {
        val tasks = PersistentTasksCustomMetadata.builder()
        tasks.addTask<PersistentTaskParams>("replication:index:$followerIndex", IndexReplicationExecutor.TASK_NAME,
                IndexReplicationParams(connectionName, Index(followerIndex, "0"), followerIndex),
                PersistentTasksCustomMetadata.Assignment(localNodeId, "assigned to this node"))
        return Metadata.builder()
                .put(IndexMetadata.builder(storeIndexMetadata()))
                .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                .build()
    }

    private fun storeIndexMetadata(): IndexMetadata =
            IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT))
                    .numberOfShards(1).numberOfReplicas(0).build()

    private fun createIndexReplicationTask(client: NoOpClient = NoOpClient("testName")) : IndexReplicationTask {
        deletedIndices.clear()
        cleanupActions.clear()
        // awaitTaskState() polls this, so a value left by the previous test would satisfy it early.
        currentTaskState = InitialState
        restoreFails = false
        primaryRecovering = false
        leaderUnreachable = false
        followerIndexMissing = false
        deleteFailures = 0
        deleteHangs = false
        failNextFailedStateUpdate = false
        onRestoreCall = null
        onDelete = null
        removedRetentionLeases = 0
        var threadPool = TestThreadPool("IndexReplicationTask")
        //Hack Alert : Though it is meant to force rejection , this is to make overallTaskScope not null
        threadPool.startForcingRejections()
        // cleanup() reads REPLICATION_REPLICATE_INDEX_DELETION, which throws unless it is registered.
        val clusterSettings = ClusterSettings(Settings.EMPTY,
                ClusterSettings.BUILT_IN_CLUSTER_SETTINGS + ReplicationPlugin.REPLICATION_REPLICATE_INDEX_DELETION)
        val localNode = DiscoveryNode("node", buildNewFakeTransportAddress(), emptyMap(),
                DiscoveryNodeRole.BUILT_IN_ROLES, Version.CURRENT)
        clusterService = ClusterServiceUtils.createClusterService(threadPool, localNode, clusterSettings)
        val settingsModule = Mockito.mock(SettingsModule::class.java)
        val spyClient = Mockito.spy<NoOpClient>(client)

        val replicationMetadataManager = ReplicationMetadataManager(clusterService, spyClient,
                ReplicationMetadataStore(spyClient, clusterService, NamedXContentRegistry.EMPTY))
        var persist = PersistentTasksService(clusterService, threadPool, spyClient)
        val state: ClusterState = clusterService.state()
        val tasks = PersistentTasksCustomMetadata.builder()
        var sId = ShardId(Index(followerIndex, "_na_"), 0)
        tasks.addTask<PersistentTaskParams>( "replication:0", ShardReplicationExecutor.TASK_NAME, ShardReplicationParams("remoteCluster", sId,  sId),
                PersistentTasksCustomMetadata.Assignment("other_node_", "test assignment on other node"))

        val metadata = Metadata.builder(state.metadata())
        metadata.putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
        val newClusterState: ClusterState = ClusterState.builder(state).metadata(metadata).build()

        setState(clusterService, newClusterState)

        doAnswer{  invocation -> spyClient }.`when`(spyClient).getRemoteClusterClient(any())
        assert(spyClient.getRemoteClusterClient(remoteCluster) == spyClient)

        val replicationSettings = Mockito.mock(ReplicationSettings::class.java)
        replicationSettings.metadataSyncInterval = TimeValue(100, TimeUnit.MILLISECONDS)
        replicationSettings.leaderTranslogGenerationThresholdSize = leaderTranslogGenerationThresholdSize
        val cso = ClusterStateObserver(clusterService, logger, threadPool.threadContext)
        val indexReplicationTask = IndexReplicationTask(1, "type", "action", "description" , EMPTY_TASK_ID,
                ReplicationPlugin.REPLICATION_EXECUTOR_NAME_FOLLOWER, clusterService , threadPool, spyClient, IndexReplicationParams(connectionName, Index(followerIndex, "0"), followerIndex),
                persist, replicationMetadataManager, replicationSettings, settingsModule,cso)

        return indexReplicationTask
    }

    fun testConditionallyOpenIndex() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        val taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        val rc = ReplicationContext(followerIndex)
        val rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        // Test case 1: Index is closed - should trigger open operation
        var metadata = Metadata.builder()
            .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0).state(IndexMetadata.State.CLOSE))
            .build()
        var routingTableBuilder = RoutingTable.builder()
            .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
        var newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).routingTable(routingTableBuilder.build()).build()
        setState(clusterService, newClusterState)

        // Test with closed index - should return true
        val isClosedResult = replicationTask.isIndexClosed(followerIndex)
        assertThat(isClosedResult).isTrue()

        // Test case 2: Index is open - should return false
        metadata = Metadata.builder()
            .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0).state(IndexMetadata.State.OPEN))
            .build()
        routingTableBuilder = RoutingTable.builder()
            .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
        newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).routingTable(routingTableBuilder.build()).build()
        setState(clusterService, newClusterState)

        val isOpenResult = replicationTask.isIndexClosed(followerIndex)
        assertThat(isOpenResult).isFalse()
        
        // Test case 3: Index metadata not found - should default to true (safe fallback)
        metadata = Metadata.builder()
            .put(IndexMetadata.builder(REPLICATION_CONFIG_SYSTEM_INDEX).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0))
            .build()
        routingTableBuilder = RoutingTable.builder()
            .addAsNew(metadata.index(REPLICATION_CONFIG_SYSTEM_INDEX))
        newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).routingTable(routingTableBuilder.build()).build()
        setState(clusterService, newClusterState)

        val isMissingResult = replicationTask.isIndexClosed("non-existent-index")
        assertThat(isMissingResult).isTrue() // Should default to true for safety
    }

    fun testIsIndexClosedMethod() = runBlocking {
        val replicationTask: IndexReplicationTask = spy(createIndexReplicationTask())
        val taskManager = Mockito.mock(TaskManager::class.java)
        replicationTask.setPersistent(taskManager)
        val rc = ReplicationContext(followerIndex)
        val rm = ReplicationMetadata(connectionName, ReplicationStoreMetadataType.INDEX.name, ReplicationOverallState.RUNNING.name, "reason", rc, rc, Settings.EMPTY)
        replicationTask.setReplicationMetadata(rm)

        // Test case 1: Index is closed
        var metadata = Metadata.builder()
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0).state(IndexMetadata.State.CLOSE))
            .build()
        var newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).build()
        setState(clusterService, newClusterState)

        val isClosedResult = replicationTask.isIndexClosed(followerIndex)
        assertThat(isClosedResult).isTrue()

        // Test case 2: Index is open
        metadata = Metadata.builder()
            .put(IndexMetadata.builder(followerIndex).settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0).state(IndexMetadata.State.OPEN))
            .build()
        newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).build()
        setState(clusterService, newClusterState)

        val isOpenResult = replicationTask.isIndexClosed(followerIndex)
        assertThat(isOpenResult).isFalse()

        // Test case 3: Index metadata not found - should return true (safe fallback)
        metadata = Metadata.builder().build()
        newClusterState = ClusterState.builder(clusterService.state()).metadata(metadata).build()
        setState(clusterService, newClusterState)

        val isMissingResult = replicationTask.isIndexClosed("non-existent-index")
        assertThat(isMissingResult).isTrue() // Should default to true for safety
    }

    fun testShouldSkipNumberOfReplicasWhenAutoExpandIsActive() {
        // auto_expand_replicas = "0-all" → should skip number_of_replicas
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-all")
            .build()
        assertThat(IndexReplicationTask.shouldSkipSettingSync(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, followerSettings)).isTrue()
    }

    fun testShouldSkipNumberOfReplicasWhenAutoExpandIsRange() {
        // auto_expand_replicas = "0-5" → should skip number_of_replicas
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-5")
            .build()
        assertThat(IndexReplicationTask.shouldSkipSettingSync(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, followerSettings)).isTrue()
    }

    fun testShouldNotSkipNumberOfReplicasWhenAutoExpandIsFalse() {
        // auto_expand_replicas = "false" → should NOT skip number_of_replicas
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "false")
            .build()
        assertThat(IndexReplicationTask.shouldSkipSettingSync(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, followerSettings)).isFalse()
    }

    fun testShouldNotSkipNumberOfReplicasWhenAutoExpandIsAbsent() {
        // auto_expand_replicas not set → should NOT skip number_of_replicas
        val followerSettings = Settings.builder().build()
        assertThat(IndexReplicationTask.shouldSkipSettingSync(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, followerSettings)).isFalse()
    }

    fun testShouldNotSkipOtherSettingsWhenAutoExpandIsActive() {
        // auto_expand_replicas is active, but the key is NOT number_of_replicas → should NOT skip
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-all")
            .build()
        assertThat(IndexReplicationTask.shouldSkipSettingSync(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.key, followerSettings)).isFalse()
    }

    fun testFollowerSettingNotRemovedWhenAutoExpandActive() {
        // Regression for issue #1661: with auto_expand_replicas active on the follower,
        // number_of_replicas is intentionally excluded from desiredSettings. The remove loop
        // must NOT strip it, otherwise it would be removed on every metadata-sync cycle,
        // fighting auto_expand_replicas and causing replica churn.
        val indexScopedSettings = IndexScopedSettings.DEFAULT_SCOPED_SETTINGS
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-all")
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .build()
        val desiredSettings = Settings.EMPTY
        val setting = indexScopedSettings[IndexMetadata.SETTING_NUMBER_OF_REPLICAS]
        assertThat(
            IndexReplicationTask.shouldRemoveFollowerSetting(
                IndexMetadata.SETTING_NUMBER_OF_REPLICAS, setting, desiredSettings, followerSettings
            )
        ).isFalse()
    }

    fun testFollowerOnlySettingRemovedWhenNoAutoExpand() {
        // Normal reconciliation: without auto_expand_replicas, a follower-only setting absent
        // from desiredSettings should still be removed.
        val indexScopedSettings = IndexScopedSettings.DEFAULT_SCOPED_SETTINGS
        val followerSettings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .build()
        val desiredSettings = Settings.EMPTY
        val setting = indexScopedSettings[IndexMetadata.SETTING_NUMBER_OF_REPLICAS]
        assertThat(
            IndexReplicationTask.shouldRemoveFollowerSetting(
                IndexMetadata.SETTING_NUMBER_OF_REPLICAS, setting, desiredSettings, followerSettings
            )
        ).isTrue()
    }
}

/** Holds the internal stop request until [answer], and records the user it was sent with. */
open class StopClient(testName: String) : NoOpClient(testName) {
    val stopUsers: MutableList<String?> = Collections.synchronizedList(ArrayList())
    // A val, so the spy the test task wraps around this client shares it
    private val pending = java.util.concurrent.atomic.AtomicReference<ActionListener<AcknowledgedResponse>>()

    @Suppress("UNCHECKED_CAST")
    override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>?, request: Request?, listener: ActionListener<Response>) {
        if (action?.name() == ReplicationActions.INTERNAL_STOP_REPLICATION_ACTION_NAME) {
            stopUsers.add(threadPool().threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT))
            pending.set(listener as ActionListener<AcknowledgedResponse>)
        } else {
            super.doExecute(action, request, listener)
        }
    }

    fun answer() {
        pending.get().onResponse(AcknowledgedResponse(true))
    }
}

/**
 * Answers each pause request with [failureFor]: null accepts the pause, an exception rejects it. Attempts count from 1.
 */
open class PauseClient(testName: String,
                       private val failureFor: (Int, PauseIndexReplicationRequest) -> Exception?) : NoOpClient(testName) {
    val pauseRequests: MutableList<PauseIndexReplicationRequest> = Collections.synchronizedList(ArrayList())

    override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>?, request: Request?, listener: ActionListener<Response>) {
        if (action == PauseIndexReplicationAction.INSTANCE) {
            val pauseRequest = request as PauseIndexReplicationRequest
            pauseRequests.add(pauseRequest)
            val failure = failureFor(pauseRequests.size, pauseRequest)
            if (failure == null) {
                listener.onResponse(AcknowledgedResponse(true) as Response)
            } else {
                listener.onFailure(failure)
            }
        } else {
            super.doExecute(action, request, listener)
        }
    }
}

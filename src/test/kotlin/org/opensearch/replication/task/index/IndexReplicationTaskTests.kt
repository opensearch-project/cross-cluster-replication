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
import org.opensearch.cluster.node.DiscoveryNodes
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest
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
     * A pause that fails for any reason other than "already paused" leaves the index unpaused, so the index task must
     * still report the failure and keep the original shard failure in the message.
     */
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

    private fun createIndexReplicationTask(client: NoOpClient = NoOpClient("testName")) : IndexReplicationTask {
        var threadPool = TestThreadPool("IndexReplicationTask")
        //Hack Alert : Though it is meant to force rejection , this is to make overallTaskScope not null
        threadPool.startForcingRejections()
        clusterService = ClusterServiceUtils.createClusterService(threadPool)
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

/**
 * Answers each pause request with [failureFor]: null accepts the pause, an exception rejects it. Attempts count from 1.
 */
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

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

import com.nhaarman.mockitokotlin2.doReturn
import org.mockito.Mockito
import org.opensearch.core.action.ActionListener
import org.opensearch.action.ActionRequest
import org.opensearch.core.action.ActionResponse
import org.opensearch.action.ActionType
import org.opensearch.action.admin.cluster.health.ClusterHealthAction
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotAction
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse
import org.opensearch.action.admin.indices.delete.DeleteIndexAction
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest
import org.opensearch.action.admin.indices.mapping.put.PutMappingAction
import org.opensearch.action.admin.indices.recovery.RecoveryAction
import org.opensearch.action.admin.indices.recovery.RecoveryResponse
import org.opensearch.action.admin.indices.settings.get.GetSettingsAction
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsAction
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest
import org.opensearch.action.get.GetAction
import org.opensearch.action.get.GetResponse
import org.opensearch.action.index.IndexAction
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.common.UUIDs
import org.opensearch.core.common.bytes.BytesReference
import org.opensearch.common.settings.Settings
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.core.index.Index
import org.opensearch.cluster.metadata.ProcessClusterEventTimeoutException
import org.opensearch.common.unit.TimeValue
import org.opensearch.index.IndexNotFoundException
import org.opensearch.index.get.GetResult
import org.opensearch.index.seqno.RetentionLeaseActions
import org.opensearch.core.index.shard.ShardId
import org.opensearch.indices.recovery.RecoveryState
import org.opensearch.persistent.PersistentTaskResponse
import org.opensearch.persistent.PersistentTasksCustomMetadata
import org.opensearch.persistent.StartPersistentTaskAction
import org.opensearch.persistent.UpdatePersistentTaskStatusAction
import org.opensearch.replication.ReplicationPlugin
import org.opensearch.replication.action.index.block.UpdateIndexBlockAction
import org.opensearch.replication.action.replicationstatedetails.UpdateReplicationStateAction
import org.opensearch.replication.metadata.ReplicationMetadataManager
import org.opensearch.replication.metadata.store.ReplicationContext
import org.opensearch.replication.metadata.store.ReplicationMetadata
import org.opensearch.replication.metadata.store.ReplicationMetadataStore
import org.opensearch.replication.metadata.store.ReplicationStoreMetadataType
import org.opensearch.replication.task.shard.ShardReplicationExecutor
import org.opensearch.replication.task.shard.ShardReplicationParams
import org.opensearch.snapshots.RestoreInfo
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.test.client.NoOpNodeClient
import java.lang.reflect.Field
import java.util.*

open class NoOpClient(testName :String) : NoOpNodeClient(testName) {
    @Override
    override fun <Request : ActionRequest, Response : ActionResponse> doExecute(action: ActionType<Response>?, request: Request?, listener: ActionListener<Response>) {
        if (action == UpdateSettingsAction.INSTANCE) {
            //Update setting to prevent pruning on leader
            val updateRequest = request as UpdateSettingsRequest
            IndexReplicationTaskTests.leaderSettingsUpdates.add(updateRequest)
            var settingResponse = AcknowledgedResponse(true)
            listener.onResponse(settingResponse as Response)
        } else if (action == RestoreSnapshotAction.INSTANCE) {
            if (IndexReplicationTaskTests.restoreFails) {
                IndexReplicationTaskTests.onRestoreCall?.invoke()
                listener.onFailure(IllegalStateException("restore failed"))
                return
            }
            //begin snapshot operation
            var snapResponse = RestoreSnapshotResponse(null as RestoreInfo?)
            if (IndexReplicationTaskTests.restoreNotNull) {
                snapResponse = RestoreSnapshotResponse(RestoreInfo("name", emptyList(), 1, 1))
            }
            listener.onResponse(snapResponse as Response)
        } else if (action == UpdatePersistentTaskStatusAction.INSTANCE) {
            // update status of index replication task
            var r = request as UpdatePersistentTaskStatusAction.Request
            val obj: Class<*> = r.javaClass
            // access the private variable "state"
            val field: Field = obj.getDeclaredField("state")
            field.setAccessible(true)
            val taskState = field.get(r) as IndexReplicationState
            if (taskState is FailedState && IndexReplicationTaskTests.failNextFailedStateUpdate) {
                IndexReplicationTaskTests.failNextFailedStateUpdate = false
                listener.onFailure(ProcessClusterEventTimeoutException(TimeValue.timeValueSeconds(30), "update-task-state"))
                return
            }

            IndexReplicationTaskTests.currentTaskState = taskState
            IndexReplicationTaskTests.stateChanges++

            var t = Mockito.mock(PersistentTasksCustomMetadata.PersistentTask::class.java)
            var t1 = Mockito.mock(PersistentTaskResponse::class.java)
            doReturn(t).`when`(t1).task
            doReturn(taskState).`when`(t).getState()
            //var settingResponse = PersistentTaskResponse(true)
            listener.onResponse(t1 as Response)
        } else if (action == UpdateIndexBlockAction.INSTANCE) {
            // applies index block
            var settingResponse = AcknowledgedResponse(true)
            listener.onResponse(settingResponse as Response)
        }  else if (action == StartPersistentTaskAction.INSTANCE) {
            var sId = ShardId(Index(IndexReplicationTaskTests.followerIndex, "_na_"), 0)
            var t1 = PersistentTaskResponse(
                    PersistentTasksCustomMetadata.PersistentTask<ShardReplicationParams>(UUIDs.base64UUID(), ShardReplicationExecutor.TASK_NAME,
                            ShardReplicationParams(IndexReplicationTaskTests.remoteCluster, sId, sId),
                            OpenSearchTestCase.randomLong(), PersistentTasksCustomMetadata.INITIAL_ASSIGNMENT))

            listener.onResponse(t1 as Response)
        } else if (action == GetSettingsAction.INSTANCE) {
            //called in doesValidIndexExists after restore is complete
            val desiredSettingsBuilder = Settings.builder()
            desiredSettingsBuilder.put(ReplicationPlugin.REPLICATED_INDEX_SETTING.key, "true")

            val indexToSettings = HashMap<String, Settings>()
            indexToSettings[IndexReplicationTaskTests.followerIndex] =  desiredSettingsBuilder.build()
            var settingResponse = GetSettingsResponse(indexToSettings, indexToSettings)
            listener.onResponse(settingResponse as Response)
        } else if (action == RecoveryAction.INSTANCE) {
            val shardRecoveryStates: MutableMap<String, List<RecoveryState>> = HashMap()
            val recoveryStates: MutableList<RecoveryState> = ArrayList()
            val recovery = Mockito.mock(RecoveryState::class.java)
            if (IndexReplicationTaskTests.primaryRecovering) {
                doReturn(true).`when`(recovery).primary
                doReturn(RecoveryState.Stage.INDEX).`when`(recovery).stage
            }
            recoveryStates.add(recovery)
            shardRecoveryStates.put("follower-index", recoveryStates)
            var recoveryResponse = RecoveryResponse(1,1, 1, shardRecoveryStates, listOf())
            listener.onResponse(recoveryResponse as Response)
        } else if (action == GetAction.INSTANCE) {
            // Replication Metadata store
            val replicationMetadata = ReplicationMetadata(IndexReplicationTaskTests.connectionName,
                    ReplicationStoreMetadataType.INDEX.name, "overallState.name", ReplicationMetadataManager.CUSTOMER_INITIATED_ACTION,
                    ReplicationContext(IndexReplicationTaskTests.followerIndex, null),
                    ReplicationContext(IndexReplicationTaskTests.followerIndex, null), Settings.EMPTY)

            var bytesReference  = replicationMetadata.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)
            var by = BytesReference.bytes(bytesReference)
            var result = GetResult(ReplicationMetadataStore.REPLICATION_CONFIG_SYSTEM_INDEX, IndexReplicationTaskTests.followerIndex, 1, 1, 1, true, by, null, null)
            var getResponse = GetResponse(result)
            listener.onResponse(getResponse as Response)
        } else if (action == ClusterHealthAction.INSTANCE) {
            // Store health response
            val replicationStoreResponse = ClusterHealthResponse()
            listener.onResponse(replicationStoreResponse as Response)
        } else if (action == DeleteIndexAction.INSTANCE) {
            // cancelRestore() removing a partial restore
            IndexReplicationTaskTests.cleanupActions.add("delete")
            IndexReplicationTaskTests.onDelete?.invoke()
            if (IndexReplicationTaskTests.followerIndexMissing) {
                listener.onFailure(IndexNotFoundException(IndexReplicationTaskTests.followerIndex))
                return
            }
            if (IndexReplicationTaskTests.deleteFailures > 0) {
                IndexReplicationTaskTests.deleteFailures--
                listener.onFailure(ProcessClusterEventTimeoutException(TimeValue.timeValueSeconds(30), "delete-index"))
                return
            }
            // Never answering keeps the delete in flight.
            if (IndexReplicationTaskTests.deleteHangs) return
            IndexReplicationTaskTests.deletedIndices.addAll((request as DeleteIndexRequest).indices())
            listener.onResponse(AcknowledgedResponse(true) as Response)
        } else if (action == RetentionLeaseActions.Remove.INSTANCE) {
            // cancelRestore() releasing the leader side retention leases
            IndexReplicationTaskTests.cleanupActions.add("lease")
            // Never answering stands in for an unreachable leader.
            if (IndexReplicationTaskTests.leaderUnreachable) return
            IndexReplicationTaskTests.removedRetentionLeases++
            listener.onResponse(RetentionLeaseActions.Response() as Response)
        } else if (action == PutMappingAction.INSTANCE) {
            // Replication metadata store bringing its mapping up to date before a write
            listener.onResponse(AcknowledgedResponse(true) as Response)
        } else if (action == IndexAction.INSTANCE) {
            // Replication metadata store persisting the updated metadata document
            val shardId = ShardId(Index(ReplicationMetadataStore.REPLICATION_CONFIG_SYSTEM_INDEX, "_na_"), 0)
            listener.onResponse(IndexResponse(shardId, (request as IndexRequest).id(), 1, 1, 1, false) as Response)
        } else if (action == UpdateReplicationStateAction.INSTANCE) {
            // Replication state details written into cluster state
            listener.onResponse(AcknowledgedResponse(true) as Response)
        }
    }
}

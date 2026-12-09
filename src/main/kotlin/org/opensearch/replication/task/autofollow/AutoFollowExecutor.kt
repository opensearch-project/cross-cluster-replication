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

package org.opensearch.replication.task.autofollow

import org.opensearch.replication.ReplicationSettings
import org.opensearch.replication.metadata.ReplicationMetadataManager
import org.opensearch.replication.util.NO_REMOTE_CLUSTER_CLIENT_NODE
import org.opensearch.replication.util.REPLICATION_CONTROL_TASK_NODE_FILTER
import org.opensearch.transport.client.Client
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.service.ClusterService
import org.opensearch.persistent.AllocatedPersistentTask
import org.opensearch.persistent.PersistentTaskState
import org.opensearch.persistent.PersistentTasksCustomMetadata.Assignment
import org.opensearch.persistent.PersistentTasksCustomMetadata.PersistentTask
import org.opensearch.persistent.PersistentTasksExecutor
import org.opensearch.core.tasks.TaskId
import org.opensearch.threadpool.ThreadPool

class AutoFollowExecutor(executor: String, private val clusterService: ClusterService,
                         private val threadPool: ThreadPool, private val client: Client,
                         private val replicationMetadataManager: ReplicationMetadataManager,
                         private val replicationSettings: ReplicationSettings) :
    PersistentTasksExecutor<AutoFollowParams>(TASK_NAME, executor) {

    companion object {
        const val TASK_NAME = "cluster:admin/plugins/replication/autofollow"
    }

    /**
     * The auto follow task polls the leader through a remote cluster client, so it can only run on a
     * node holding the remote_cluster_client role. The default implementation selects any data node,
     * which includes search-only nodes that can never hold that role.
     */
    override fun getAssignment(params: AutoFollowParams, clusterState: ClusterState): Assignment {
        val node = selectLeastLoadedNode(clusterState, REPLICATION_CONTROL_TASK_NODE_FILTER)
                ?: return NO_REMOTE_CLUSTER_CLIENT_NODE
        return Assignment(node.id, "")
    }

    override fun nodeOperation(task: AllocatedPersistentTask, params: AutoFollowParams, state: PersistentTaskState?) {
        if (task is AutoFollowTask) {
            task.run()
        } else {
            task.markAsFailed(IllegalArgumentException("unknown task type : ${task::class.java}"))
        }
    }

    override fun createTask(id: Long, type: String, action: String, parentTaskId: TaskId,
                            taskInProgress: PersistentTask<AutoFollowParams>,
                            headers: Map<String, String>): AllocatedPersistentTask {
        return AutoFollowTask(id, type, action, getDescription(taskInProgress),
                parentTaskId, headers, executor, clusterService, threadPool, client,
                replicationMetadataManager, taskInProgress.params!!, replicationSettings)
    }

    override fun getDescription(taskInProgress: PersistentTask<AutoFollowParams>): String {
        return "replication auto follow task for leader cluster: ${taskInProgress.params?.leaderCluster} with pattern " +
                "${taskInProgress.params?.patternName}"
    }
}
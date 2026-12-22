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

package org.opensearch.replication.integ.rest

import org.assertj.core.api.Assertions.assertThat
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest
import org.opensearch.client.RequestOptions
import org.opensearch.client.RestHighLevelClient
import org.opensearch.client.indices.CreateIndexRequest
import org.opensearch.client.indices.GetIndexRequest
import org.opensearch.cluster.health.ClusterHealthStatus
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.index.mapper.MapperService
import org.opensearch.replication.IndexUtil
import org.opensearch.replication.MultiClusterAnnotations
import org.opensearch.replication.MultiClusterRestTestCase
import org.opensearch.replication.StartReplicationRequest
import org.opensearch.replication.getIndexReplicationTask
import org.opensearch.replication.replicationStatus
import org.opensearch.replication.startReplication
import org.opensearch.replication.stopReplication
import org.opensearch.test.OpenSearchTestCase.assertBusy
import java.util.concurrent.TimeUnit

/**
 * Covers the cleanup of a bootstrap that fails before the follower index is ready to follow: the partial
 * restore must be removed rather than left behind holding the cluster RED.
 *
 * The failure is made deterministic by holding the restore: the follower throttles primary recoveries to 0, so
 * no shard restores until the leader index is deleted and the throttle is lifted. Every shard then fails against
 * the missing leader. It must be a throttle: core fails a restore shard whose allocation decision is NO
 * (RestoreService), so allocation.enable or allocation filters fail the restore at once.
 */
@MultiClusterAnnotations.ClusterConfigurations(
    MultiClusterAnnotations.ClusterConfiguration(clusterName = LEADER),
    MultiClusterAnnotations.ClusterConfiguration(clusterName = FOLLOWER)
)
class BootstrapFailureIT : MultiClusterRestTestCase() {

    private val leaderIndexName = "bootstrap_failure_leader"
    private val followerIndexName = "bootstrap_failure_follower"

    fun `test failed bootstrap removes the partial restore and leaves the cluster healthy`() {
        val followerClient = getClientForCluster(FOLLOWER)
        val leaderClient = getClientForCluster(LEADER)
        createConnectionBetweenClusters(FOLLOWER, LEADER)

        try {
            // A throw-away replication creates the metadata store index, which the throttle below would block.
            val warmup = "bootstrap_failure_warmup"
            leaderClient.indices().create(CreateIndexRequest(warmup).settings(Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)), RequestOptions.DEFAULT)
            followerClient.startReplication(StartReplicationRequest("source", warmup, warmup), waitForRestore = true)
            followerClient.stopReplication(warmup)
            followerClient.indices().delete(DeleteIndexRequest(warmup), RequestOptions.DEFAULT)
            leaderClient.indices().delete(DeleteIndexRequest(warmup), RequestOptions.DEFAULT)

            val leaderSettings = Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 20)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.key, Long.MAX_VALUE)
                .build()
            assertThat(
                leaderClient.indices()
                    .create(CreateIndexRequest(leaderIndexName).settings(leaderSettings), RequestOptions.DEFAULT)
                    .isAcknowledged
            ).isTrue()
            // Real data, so each shard restore is an actual multi-chunk file transfer. An empty store takes a
            // different, non-representative shortcut in RemoteClusterRepository.
            IndexUtil.fillIndex(leaderClient, leaderIndexName, 2000, 500, 200)

            followerClient.setPrimaryRecoveries(0)
            // wait_for_restore=false -> _start returns once the task reaches RESTORING. The hold keeps every
            // shard from restoring until it is lifted below.
            followerClient.startReplication(
                StartReplicationRequest("source", leaderIndexName, followerIndexName),
                TimeValue.timeValueSeconds(60),
                waitForShardsInit = false,
                waitForRestore = false
            )

            // The restore creates the follower index before _start returns, and with no shard restoring nothing
            // can fail and remove it yet.
            assertThat(
                followerClient.indices().exists(GetIndexRequest(followerIndexName), RequestOptions.DEFAULT)
            ).withFailMessage("follower index was never created by the restore").isTrue()

            assertThat(
                leaderClient.indices().delete(DeleteIndexRequest(leaderIndexName), RequestOptions.DEFAULT)
                    .isAcknowledged
            ).isTrue()

            // Lift the hold: each shard now restores from a leader index that no longer exists.
            followerClient.setPrimaryRecoveries(null)

            // The bootstrap fails and markAsFailed() ends the state machine, so the task goes away.
            assertBusy({
                assertThat(followerClient.getIndexReplicationTask(followerIndexName))
                    .withFailMessage("index replication task is still present - the bootstrap has not failed")
                    .isEmpty()
            }, 240, TimeUnit.SECONDS)

            // FAILED is reported only once the teardown has worked.
            val status = followerClient.replicationStatus(followerIndexName)
            assertThat(status["status"]).isEqualTo("FAILED")
            assertThat(status["reason"].toString()).doesNotContain("could not be removed")

            // The partial restore is removed before FAILED is persisted. Without that, the half-restored index
            // survives with unassigned primaries and holds the cluster RED until an operator deletes it.
            assertBusy({
                assertThat(
                    followerClient.indices().exists(GetIndexRequest(followerIndexName), RequestOptions.DEFAULT)
                )
                    .withFailMessage("the partially restored follower index was not removed after the bootstrap failed")
                    .isFalse()
            }, 120, TimeUnit.SECONDS)

            // With nothing orphaned, the follower cluster recovers on its own.
            assertBusy({
                val health = followerClient.cluster().health(ClusterHealthRequest(), RequestOptions.DEFAULT)
                logger.info(
                    "follower health: status=${health.status}, unassigned=${health.unassignedShards}, " +
                            "active=${health.activeShards}"
                )
                assertThat(health.status)
                    .withFailMessage("follower cluster did not recover after the bootstrap failure")
                    .isNotEqualTo(ClusterHealthStatus.RED)
            }, 120, TimeUnit.SECONDS)

            // _stop clears the FAILED replication even though its index is gone.
            followerClient.stopReplication(followerIndexName)
            assertThat(followerClient.replicationStatus(followerIndexName)["status"]).isEqualTo("REPLICATION NOT IN PROGRESS")

            // And _start works again with no manual delete. Previously the orphaned index tripped the
            // "Cant use same index again for replication" guard and the retry failed with a 400.
            assertThat(
                leaderClient.indices()
                    .create(CreateIndexRequest(leaderIndexName).settings(leaderSettings), RequestOptions.DEFAULT)
                    .isAcknowledged
            ).isTrue()

            followerClient.startReplication(
                StartReplicationRequest("source", leaderIndexName, followerIndexName),
                TimeValue.timeValueSeconds(60),
                waitForShardsInit = false,
                waitForRestore = false
            )
        } finally {
            // Clean up so a failure here does not cascade into later tests. The retry above leaves replication
            // running, so stop it before removing the indices.
            runCatching { followerClient.setPrimaryRecoveries(null) }
            runCatching { followerClient.stopReplication(followerIndexName) }
            runCatching {
                followerClient.indices().delete(DeleteIndexRequest(followerIndexName), RequestOptions.DEFAULT)
            }
            runCatching {
                leaderClient.indices().delete(DeleteIndexRequest(leaderIndexName), RequestOptions.DEFAULT)
            }
        }
    }

    /** Throttles primary recoveries (THROTTLE, not NO, so core keeps the restore waiting); null resets it. */
    private fun RestHighLevelClient.setPrimaryRecoveries(limit: Int?) {
        val key = "cluster.routing.allocation.node_initial_primaries_recoveries"
        val settings = if (limit == null) Settings.builder().putNull(key) else Settings.builder().put(key, limit)
        assertThat(cluster().putSettings(ClusterUpdateSettingsRequest()
                .transientSettings(settings), RequestOptions.DEFAULT).isAcknowledged).isTrue()
    }
}

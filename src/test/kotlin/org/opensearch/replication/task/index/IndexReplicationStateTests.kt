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

import org.assertj.core.api.Assertions.assertThat
import org.opensearch.Version
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.test.OpenSearchTestCase

class IndexReplicationStateTests : OpenSearchTestCase() {

    private val errorMessage = "index [follower-index] replication failed: leader shard unavailable"

    /**
     * Tests same-version serialization: errorMsg must survive a round-trip between current nodes unchanged.
     */
    fun testFailedStateErrorMsgSerialized() {
        val original = FailedState(emptyMap(), errorMessage)
        BytesStreamOutput().use { out ->
            out.version = Version.CURRENT
            original.writeTo(out)
            val input = out.bytes().streamInput()
            input.version = Version.CURRENT
            val roundtripped = IndexReplicationState.reader(input) as FailedState
            assertThat(roundtripped.errorMsg).isEqualTo(errorMessage)
        }
    }

    /**
     * Tests backward compatibility: the errorMsg field is version-gated on 3.8,
     * so a current node must neither write nor read it when the peer is older. The field defaults to
     * "" on the receiving side and the stream must round-trip without corruption.
     */
    fun testFailedStateErrorMsgNotSerialized() {
        val original = FailedState(emptyMap(), errorMessage)
        BytesStreamOutput().use { out ->
            out.version = Version.V_2_19_0
            original.writeTo(out)
            val input = out.bytes().streamInput()
            input.version = Version.V_2_19_0
            val roundtripped = IndexReplicationState.reader(input) as FailedState
            assertThat(roundtripped.errorMsg).isEqualTo("")
        }
    }

    /**
     * Tests the first version that has errorMsg on the wire: a 3.8 peer writes and reads it.
     */
    fun testFailedStateErrorMsgSerializedFor38() {
        val original = FailedState(emptyMap(), errorMessage)
        BytesStreamOutput().use { out ->
            out.version = Version.V_3_8_0
            original.writeTo(out)
            val input = out.bytes().streamInput()
            input.version = Version.V_3_8_0
            val roundtripped = IndexReplicationState.reader(input) as FailedState
            assertThat(roundtripped.errorMsg).isEqualTo(errorMessage)
        }
    }

    /**
     * Tests the wire format shared with 3.7, which never sent errorMsg: the field must be left
     * out, and whatever follows FailedState in the stream must still be read correctly.
     */
    fun testFailedStateErrorMsgNotSerializedFor37() {
        val original = FailedState(emptyMap(), errorMessage)
        val trailer = "next-field"
        BytesStreamOutput().use { out ->
            out.version = Version.V_3_7_0
            original.writeTo(out)
            out.writeString(trailer)
            val input = out.bytes().streamInput()
            input.version = Version.V_3_7_0
            val roundtripped = IndexReplicationState.reader(input) as FailedState
            assertThat(roundtripped.errorMsg).isEqualTo("")
            assertThat(input.readString()).isEqualTo(trailer)
            assertThat(input.available()).isEqualTo(0)
        }
    }
}

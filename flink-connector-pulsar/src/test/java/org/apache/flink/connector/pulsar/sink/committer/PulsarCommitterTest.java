/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.pulsar.sink.committer;

import org.apache.flink.api.connector.sink2.Committer.CommitRequest;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState;
import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.CoordinatorNotFoundException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.InvalidTxnStatusException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.MetaStoreHandlerNotExistsException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_ADMIN_URL;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_SERVICE_URL;
import static org.apache.flink.connector.pulsar.sink.PulsarSinkOptions.PULSAR_MAX_RECOMMIT_TIMES;
import static org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState.ABORTED;
import static org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState.BROKER_UNSUPPORTED;
import static org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState.COMMITTED;
import static org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState.ONGOING;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Tests the transaction state checks used to make commit recovery idempotent. */
class PulsarCommitterTest {

    private static final String TOPIC = "persistent://public/default/topic";
    private static final TxnID TXN_ID = new TxnID(1L, 2L);
    private static final MessageIdPojo MESSAGE_ID = new MessageIdPojo(10L, 20L, 1, 0, -1);

    private PulsarTransactionAdmin pulsarAdmin;
    private TransactionCoordinatorClient coordinatorClient;

    @BeforeEach
    void setUp() {
        pulsarAdmin = mock(PulsarTransactionAdmin.class);
        coordinatorClient = mock(TransactionCoordinatorClient.class);
    }

    @Test
    void successfulFreshCommitSkipsAdmin() throws Exception {
        PulsarCommitter committer = committer();
        committer.commit(Collections.singletonList(request()));
        verify(coordinatorClient).commit(TXN_ID);
        verifyNoInteractions(pulsarAdmin);
    }

    @Test
    void verifiesPreviouslyCommittedCheckpointOnlyOnRetry() throws Exception {
        PulsarCommitter committer = committer(1);
        PulsarCommittableSerializer serializer = new PulsarCommittableSerializer();
        byte[] checkpoint = serializer.serialize(committable(TXN_ID));
        CommitRequest<PulsarCommittable> restored =
                request(serializer.deserialize(serializer.getVersion(), checkpoint));
        doThrow(new TransactionNotFoundException("transaction already committed"))
                .when(coordinatorClient)
                .commit(TXN_ID);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(restored));
        verify(restored).retryLater();
        verifyNoInteractions(pulsarAdmin);

        when(restored.getNumberOfRetries()).thenReturn(1);
        committer.commit(Collections.singletonList(restored));

        verify(pulsarAdmin).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(restored).signalAlreadyCommitted();
        verify(coordinatorClient).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void verifiesAnAmbiguousFirstCommitEvenWithNoRetries(
            TransactionCoordinatorClientException failure) throws Exception {
        PulsarCommitter committer = committer(0);
        CommitRequest<PulsarCommittable> first = request();
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(first));

        InOrder order = inOrder(coordinatorClient, pulsarAdmin, first);
        order.verify(coordinatorClient).commit(TXN_ID);
        order.verify(pulsarAdmin).getTransactionState(TXN_ID, TOPIC, 10L);
        order.verify(first).signalAlreadyCommitted();
        verify(first, never()).retryLater();
    }

    @Test
    void rechecksBeforeRetryingAnUnconfirmedFirstCommit() throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> first = request();
        doThrow(new TransactionCoordinatorClientException("response lost"))
                .doNothing()
                .when(coordinatorClient)
                .commit(TXN_ID);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);

        committer.commit(Collections.singletonList(first));
        verify(first).retryLater();
        verifyNoInteractions(pulsarAdmin);
        when(first.getNumberOfRetries()).thenReturn(1);
        committer.commit(Collections.singletonList(first));

        InOrder order = inOrder(coordinatorClient, pulsarAdmin);
        order.verify(coordinatorClient).commit(TXN_ID);
        order.verify(pulsarAdmin).getTransactionState(TXN_ID, TOPIC, 10L);
        order.verify(coordinatorClient).commit(TXN_ID);
    }

    @Test
    void handlesOriginalCommitFailureOnOldBrokerWithoutSendingASecondCommit() throws Exception {
        PulsarCommitter committer = committer(0);
        CommitRequest<PulsarCommittable> first = request();
        TransactionNotFoundException failure = new TransactionNotFoundException("not found");
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(BROKER_UNSUPPORTED);

        committer.commit(Collections.singletonList(first));

        verify(coordinatorClient).commit(TXN_ID);
        verify(first).signalFailedWithKnownReason(failure);
        verify(pulsarAdmin).getTransactionState(TXN_ID, TOPIC, 10L);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void olderBrokersUseDirectCommitAndLegacyRecovery(int retries) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> first = request();
        TxnID secondId = new TxnID(3L, 4L);
        CommitRequest<PulsarCommittable> second = request(committable(secondId));
        when(pulsarAdmin.getTransactionState(secondId, TOPIC, 10L)).thenReturn(BROKER_UNSUPPORTED);
        when(second.getNumberOfRetries()).thenReturn(retries);
        TransactionNotFoundException failure = new TransactionNotFoundException("already ended");
        doThrow(failure).when(coordinatorClient).commit(secondId);

        committer.commit(Arrays.asList(first, second));

        verify(coordinatorClient).commit(TXN_ID);
        verify(coordinatorClient).commit(secondId);
        if (retries == 0) {
            verify(second).retryLater();
            verifyNoInteractions(pulsarAdmin);
        } else {
            verify(pulsarAdmin).getTransactionState(secondId, TOPIC, 10L);
            verify(second).signalAlreadyCommitted();
        }
    }

    @Test
    void detectsBrokerSupportFromEachResponseDuringAnUpgrade() throws Exception {
        PulsarCommitter committer = committer();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L))
                .thenReturn(BROKER_UNSUPPORTED, COMMITTED);
        committer.commit(Collections.singletonList(request(1)));

        CommitRequest<PulsarCommittable> restored = request(1);
        committer.commit(Collections.singletonList(restored));

        verify(coordinatorClient).commit(TXN_ID);
        verify(pulsarAdmin, times(2)).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(restored).signalAlreadyCommitted();
    }

    @ParameterizedTest
    @EnumSource(
            value = TransactionState.class,
            names = {"BUFFER_INITIALIZING", "BUFFER_CLOSED", "UNKNOWN", "EXPIRED_OR_TRUNCATED"})
    void boundsRetriesForInconclusiveStats(TransactionState state) throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(state);

        committer.commit(Collections.singletonList(request));
        verify(request).retryLater();
        when(request.getNumberOfRetries()).thenReturn(2);
        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(state.name());
        verify(request, never()).signalAlreadyCommitted();
        verifyNoInteractions(coordinatorClient);
    }

    @Test
    void stopsAtFirstCommittedPartition() throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(COMMITTED);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(ONGOING);

        committer.commit(Collections.singletonList(request));

        verify(pulsarAdmin, never()).getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L);
        verify(request).signalAlreadyCommitted();
        verify(request, never()).retryLater();
        verifyNoInteractions(coordinatorClient);
    }

    @ParameterizedTest
    @EnumSource(
            value = TransactionState.class,
            mode = EnumSource.Mode.EXCLUDE,
            names = {"COMMITTED", "ABORTED"})
    void acceptsCommitAfterInconclusiveOrOngoingResult(TransactionState firstState)
            throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(firstState);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(request));

        verify(request).signalAlreadyCommitted();
        verify(request, never()).retryLater();
        verifyNoInteractions(coordinatorClient);
    }

    @Test
    void acceptsCommitAfterAnotherPartitionLookupFails() throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenThrow(new PulsarAdminException("unavailable"));
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(request));

        verify(request).signalAlreadyCommitted();
        verify(request, never()).retryLater();
        verifyNoInteractions(coordinatorClient);
    }

    @Test
    void verifiesLaterCommittedPartitionWhenRetriesAreDisabled() throws Exception {
        PulsarCommitter committer = committer(0);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(request.getNumberOfRetries()).thenReturn(0);
        doThrow(new TransactionNotFoundException("transaction already committed"))
                .when(coordinatorClient)
                .commit(TXN_ID);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(ONGOING);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(request));

        verify(coordinatorClient).commit(TXN_ID);
        verify(request).signalAlreadyCommitted();
        verify(request, never()).retryLater();
    }

    @Test
    void recommitsWhenOngoingIsTheOnlyKnownState() throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(ONGOING);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(TransactionState.EXPIRED_OR_TRUNCATED);

        committer.commit(Collections.singletonList(request));

        verify(coordinatorClient).commit(TXN_ID);
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).retryLater();
    }

    @Test
    void avoidsLegacyFallbackWhenOnePartitionLookupFails() throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(BROKER_UNSUPPORTED);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenThrow(new PulsarAdminException("unavailable"));

        committer.commit(Collections.singletonList(request));

        verify(request).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verifyNoInteractions(coordinatorClient);
    }

    @Test
    void aConfirmedAbortOnAnotherPartitionFailsTheTransaction() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = partitionedRequest();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-0", 10L))
                .thenReturn(ONGOING);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC + "-partition-1", 11L))
                .thenReturn(ABORTED);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("was aborted");
        verify(request, never()).signalAlreadyCommitted();
        verifyNoInteractions(coordinatorClient);
    }

    private CommitRequest<PulsarCommittable> partitionedRequest() {
        Map<String, MessageIdPojo> messages = new LinkedHashMap<>();
        messages.put(TOPIC, new MessageIdPojo(10L, 20L, 1, 0, 0));
        messages.put(TOPIC + "-partition-1", new MessageIdPojo(11L, 21L, 1, 0, 1));
        CommitRequest<PulsarCommittable> request =
                request(
                        new PulsarCommittable(
                                TXN_ID, messages, PulsarCommittableSerializer.CURRENT_VERSION));
        when(request.getNumberOfRetries()).thenReturn(1);
        return request;
    }

    @Test
    void commitsUncommittedTransaction() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);

        committer.commit(Collections.singletonList(request));

        verify(coordinatorClient).commit(TXN_ID);
        verify(request, never()).signalAlreadyCommitted();
    }

    @Test
    void marksCommittedTransactionAsAlreadyCommitted() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(COMMITTED);

        committer.commit(Collections.singletonList(request));

        verify(request).signalAlreadyCommitted();
        verify(coordinatorClient, never()).commit(any());
    }

    @Test
    void failsAbortedTransaction() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ABORTED);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("was aborted");
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(request, never()).signalAlreadyCommitted();
        verify(coordinatorClient, never()).commit(any());
    }

    @Test
    void retriesWhenAdminCannotQueryTransactionBuffer() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L))
                .thenThrow(new PulsarAdminException("unavailable"));

        committer.commit(Collections.singletonList(request));

        verify(request).retryLater();
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrorsAndRetryCounts")
    void retriesCurrentTransactionStateErrors(
            TransactionCoordinatorClientException failure, int retries) throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(retries);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        verify(request).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(request, never()).signalFailedWithUnknownReason(any());
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void failsIfTransactionAbortsBetweenLookupAndCommit(
            TransactionCoordinatorClientException failure) throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING, ABORTED);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        verify(request).retryLater();
        verify(request, never()).signalAlreadyCommitted();

        when(request.getNumberOfRetries()).thenReturn(2);
        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("was aborted");
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(request, never()).signalAlreadyCommitted();
        verify(request, times(1)).retryLater();
        verify(pulsarAdmin, times(2)).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(coordinatorClient, times(1)).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void confirmsCommittedTransactionAtRetryLimit(TransactionCoordinatorClientException failure)
            throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING, COMMITTED);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        verify(request).retryLater();
        verify(request, never()).signalAlreadyCommitted();

        when(request.getNumberOfRetries()).thenReturn(2);
        committer.commit(Collections.singletonList(request));

        verify(request).signalAlreadyCommitted();
        verify(request, times(1)).retryLater();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(request, never()).signalFailedWithUnknownReason(any());
        verify(pulsarAdmin, times(2)).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(coordinatorClient, times(1)).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void recommitsOnlyAfterRecheckingOngoingTransaction(
            TransactionCoordinatorClientException failure) throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);
        doThrow(failure).doNothing().when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        when(request.getNumberOfRetries()).thenReturn(2);
        committer.commit(Collections.singletonList(request));

        verify(request, times(1)).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(request, never()).signalFailedWithUnknownReason(any());
        verify(pulsarAdmin, times(2)).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(coordinatorClient, times(2)).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrorsAtRetryLimit")
    void failsCurrentTransactionStateErrorsAtRetryLimit(
            TransactionCoordinatorClientException failure, int maxRetries, int retries)
            throws Exception {
        PulsarCommitter committer = committer(maxRetries);
        CommitRequest<PulsarCommittable> request = request(retries);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(TXN_ID.toString())
                .hasMessageContaining("after " + retries + " retries")
                .hasCause(failure);

        verify(request, never()).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(pulsarAdmin).getTransactionState(TXN_ID, TOPIC, 10L);
        verify(coordinatorClient).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void failsWhenAdminCannotVerifyAfterStateError(TransactionCoordinatorClientException failure)
            throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L))
                .thenReturn(ONGOING)
                .thenThrow(new PulsarAdminException("unavailable"));
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        when(request.getNumberOfRetries()).thenReturn(2);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("Unable to verify transaction");
        verify(request, times(1)).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(coordinatorClient, times(1)).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrors")
    void failsWhenTopicIsNotFoundDuringReverification(TransactionCoordinatorClientException failure)
            throws Exception {
        PulsarCommitter committer = committer(2);
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L))
                .thenReturn(ONGOING)
                .thenThrow(
                        new PulsarAdminException.NotFoundException(null, "Topic not found", 404));
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        when(request.getNumberOfRetries()).thenReturn(2);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasCauseInstanceOf(PulsarAdminException.NotFoundException.class);
        verify(request, times(1)).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
        verify(coordinatorClient, times(1)).commit(TXN_ID);
    }

    @ParameterizedTest
    @MethodSource("transactionStateErrorsAndRetryCounts")
    void legacyCommittablesKeepOriginalStateErrorHandling(
            TransactionCoordinatorClientException failure, int retries) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(restoredLegacyCommittable(1));
        when(request.getNumberOfRetries()).thenReturn(retries);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        if (failure instanceof TransactionNotFoundException && retries == 0) {
            verify(request).signalFailedWithKnownReason(failure);
            verify(request, never()).signalAlreadyCommitted();
        } else {
            verify(request).signalAlreadyCommitted();
            verify(request, never()).signalFailedWithKnownReason(any());
        }
        verify(request, never()).retryLater();
        verifyNoInteractions(pulsarAdmin);
    }

    @Test
    void boundsRetriesForOtherCurrentTransactionCoordinatorErrors() throws Exception {
        PulsarCommitter committer = committer(1);
        CommitRequest<PulsarCommittable> request = request();
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);
        TransactionCoordinatorClientException failure =
                new TransactionCoordinatorClientException("temporarily unavailable");
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));
        when(request.getNumberOfRetries()).thenReturn(1);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasCause(failure);
        verify(request, times(1)).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
    }

    @ParameterizedTest
    @MethodSource("nonRetryableCommitErrors")
    void failsNonRetryableCurrentTransactionErrors(Exception failure) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(ONGOING);
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        assertThatThrownBy(() -> committer.commit(Collections.singletonList(request)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasCause(failure);
        verify(request, never()).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verify(request, never()).signalFailedWithKnownReason(any());
    }

    @Test
    void commitsMultipleLegacyCommittablesWithoutAdminLookups() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> first = request(legacyCommittable(TXN_ID));
        CommitRequest<PulsarCommittable> second = request(legacyCommittable(new TxnID(3L, 4L)));
        doNothing().when(coordinatorClient).commit(TXN_ID);
        doNothing().when(coordinatorClient).commit(new TxnID(3L, 4L));

        committer.commit(Arrays.asList(first, second));

        verify(coordinatorClient).commit(TXN_ID);
        verify(coordinatorClient).commit(new TxnID(3L, 4L));
        verifyNoInteractions(pulsarAdmin);
    }

    @Test
    void checksEachRetriedCommittableInTheBatch() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> first = request(1);
        TxnID secondTxnId = new TxnID(3L, 4L);
        MessageIdPojo secondMessageId = new MessageIdPojo(11L, 21L, 1, 0, -1);
        CommitRequest<PulsarCommittable> second =
                request(
                        new PulsarCommittable(
                                secondTxnId,
                                Collections.singletonMap(TOPIC, secondMessageId),
                                PulsarCommittableSerializer.CURRENT_VERSION));
        when(second.getNumberOfRetries()).thenReturn(1);
        when(pulsarAdmin.getTransactionState(TXN_ID, TOPIC, 10L)).thenReturn(COMMITTED);
        when(pulsarAdmin.getTransactionState(secondTxnId, TOPIC, 11L)).thenReturn(COMMITTED);

        committer.commit(Arrays.asList(first, second));

        verify(first).signalAlreadyCommitted();
        verify(second).signalAlreadyCommitted();
        verify(coordinatorClient, never()).commit(any());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 3})
    void commitsSingleLegacyCommittableWithoutAdminLookups(int snapshots) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(restoredLegacyCommittable(snapshots));
        doNothing().when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        verify(coordinatorClient).commit(TXN_ID);
        verifyNoInteractions(pulsarAdmin);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void reserializedLegacyCommittableReportsCommitFailure(int snapshots) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(restoredLegacyCommittable(snapshots));
        RuntimeException failure = new RuntimeException("commit failed");
        doThrow(failure).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        verify(request).signalFailedWithUnknownReason(failure);
        verify(request, never()).signalAlreadyCommitted();
        verifyNoInteractions(pulsarAdmin);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void reserializedLegacyCommittableRetriesCommitFailure(int snapshots) throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request = request(restoredLegacyCommittable(snapshots));
        doThrow(new TransactionCoordinatorClientException("retryable commit failure"))
                .when(coordinatorClient)
                .commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        verify(request).retryLater();
        verify(request, never()).signalAlreadyCommitted();
        verifyNoInteractions(pulsarAdmin);
    }

    @Test
    void emptyTransactionDoesNotFailRecovery() throws Exception {
        PulsarCommitter committer = committer();
        CommitRequest<PulsarCommittable> request =
                request(
                        new PulsarCommittable(
                                TXN_ID,
                                Collections.emptyMap(),
                                PulsarCommittableSerializer.CURRENT_VERSION));
        doThrow(new RuntimeException("already finalized")).when(coordinatorClient).commit(TXN_ID);

        committer.commit(Collections.singletonList(request));

        verify(request).signalAlreadyCommitted();
        verifyNoInteractions(pulsarAdmin);
    }

    @Test
    void closeClosesBothClientAndAdmin() throws Exception {
        PulsarCommitter committer = committer();
        PulsarClient pulsarClient = mock(PulsarClient.class);
        setField(committer, "pulsarClient", pulsarClient);

        committer.close();

        verify(pulsarClient).close();
        verify(pulsarAdmin).close();
    }

    @Test
    void closeClosesAdminWhenClientCloseFails() throws Exception {
        PulsarCommitter committer = committer();
        PulsarClient pulsarClient = mock(PulsarClient.class);
        setField(committer, "pulsarClient", pulsarClient);
        doThrow(new PulsarClientException("client close failed")).when(pulsarClient).close();

        assertThatThrownBy(committer::close).isInstanceOf(PulsarClientException.class);

        verify(pulsarAdmin).close();
    }

    private PulsarCommitter committer() throws Exception {
        return committer(PULSAR_MAX_RECOMMIT_TIMES.defaultValue());
    }

    private PulsarCommitter committer(int maxRecommitTimes) throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(PULSAR_ADMIN_URL, "http://localhost:8080");
        configuration.set(PULSAR_SERVICE_URL, "pulsar://localhost:6650");
        configuration.set(PULSAR_MAX_RECOMMIT_TIMES, maxRecommitTimes);
        CommitterInitContext context = mock(CommitterInitContext.class);
        PulsarCommitter committer =
                new PulsarCommitter(new SinkConfiguration(configuration), context);
        setField(committer, "pulsarAdmin", pulsarAdmin);
        setField(committer, "coordinatorClient", coordinatorClient);
        return committer;
    }

    private static Stream<TransactionCoordinatorClientException> transactionStateErrors() {
        return Stream.of(
                new InvalidTxnStatusException("transaction changed state"),
                new TransactionNotFoundException("transaction metadata was removed"));
    }

    private static Stream<Arguments> transactionStateErrorsAndRetryCounts() {
        return transactionStateErrors()
                .flatMap(failure -> Stream.of(0, 1).map(retries -> Arguments.of(failure, retries)));
    }

    private static Stream<Arguments> transactionStateErrorsAtRetryLimit() {
        return transactionStateErrors()
                .flatMap(
                        failure ->
                                Stream.of(
                                        Arguments.of(failure, 0, 0),
                                        Arguments.of(failure, 1, 1),
                                        Arguments.of(failure, 1, 2)));
    }

    private static Stream<Exception> nonRetryableCommitErrors() {
        return Stream.of(
                new CoordinatorNotFoundException("coordinator missing"),
                new MetaStoreHandlerNotExistsException("metadata store missing"),
                new RuntimeException("unexpected commit failure"));
    }

    private CommitRequest<PulsarCommittable> request() {
        return request(committable(TXN_ID));
    }

    private CommitRequest<PulsarCommittable> request(int retries) {
        CommitRequest<PulsarCommittable> request = request();
        when(request.getNumberOfRetries()).thenReturn(retries);
        return request;
    }

    private PulsarCommittable committable(TxnID id) {
        return new PulsarCommittable(
                id,
                Collections.singletonMap(TOPIC, MESSAGE_ID),
                PulsarCommittableSerializer.CURRENT_VERSION);
    }

    private PulsarCommittable legacyCommittable(TxnID txnId) {
        return new PulsarCommittable(txnId, Collections.emptyMap(), 1);
    }

    private PulsarCommittable restoredLegacyCommittable(int snapshots) throws IOException {
        PulsarCommittableSerializer serializer = new PulsarCommittableSerializer();
        byte[] state;
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeLong(TXN_ID.getMostSigBits());
            output.writeLong(TXN_ID.getLeastSigBits());
            output.writeUTF(TOPIC);
            output.flush();
            state = bytes.toByteArray();
        }
        PulsarCommittable committable = serializer.deserialize(1, state);
        for (int snapshot = 0; snapshot < snapshots; snapshot++) {
            committable =
                    serializer.deserialize(
                            serializer.getVersion(), serializer.serialize(committable));
        }
        return committable;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private CommitRequest<PulsarCommittable> request(PulsarCommittable committable) {
        CommitRequest<PulsarCommittable> request = mock(CommitRequest.class);
        when(request.getCommittable()).thenReturn(committable);
        when(request.getNumberOfRetries()).thenReturn(0);
        return request;
    }

    private static void setField(PulsarCommitter committer, String fieldName, Object value)
            throws ReflectiveOperationException {
        Field field = PulsarCommitter.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(committer, value);
    }
}

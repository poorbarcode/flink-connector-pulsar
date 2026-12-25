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

import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;

import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.BaseResource;
import org.apache.pulsar.client.admin.internal.PulsarAdminImpl;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.pulsar.shade.javax.ws.rs.ProcessingException;
import org.apache.pulsar.shade.javax.ws.rs.client.WebTarget;
import org.apache.pulsar.shade.javax.ws.rs.core.Response;

import static org.apache.flink.connector.pulsar.common.config.PulsarClientFactory.createAdminBuilder;

/** Queries the transaction buffer of the physical partition that accepted a write. */
class PulsarTransactionAdmin extends PulsarAdminImpl {

    enum TransactionState {
        ONGOING,
        COMMITTED,
        ABORTED,
        BROKER_UNSUPPORTED,
        BUFFER_INITIALIZING,
        BUFFER_CLOSED,
        EXPIRED_OR_TRUNCATED,
        UNKNOWN
    }

    PulsarTransactionAdmin(SinkConfiguration configuration) throws PulsarClientException {
        this(createAdminBuilder(configuration).getConf());
    }

    private PulsarTransactionAdmin(ClientConfigurationData config) throws PulsarClientException {
        super(config.getServiceUrl(), config, null);
    }

    TransactionState getTransactionState(TxnID txnID, String topic, long messageLedgerId)
            throws PulsarAdminException {
        if (messageLedgerId < 0) {
            throw new IllegalArgumentException("Invalid message ledger ID: " + messageLedgerId);
        }

        // The 4.0.14 Java Admin model drops tbState and firstLedgerId. Read the full stats
        // response until the client dependency includes Pulsar #27840.
        WebTarget target =
                root.path("/admin/v3/transactions/transactionInBufferStats")
                        .path(TopicName.get(topic).getRestPath(false))
                        .path(Long.toString(txnID.getMostSigBits()))
                        .path(Long.toString(txnID.getLeastSigBits()));
        BaseResource transactions = (BaseResource) transactions();
        try (Response response = transactions.request(target).get()) {
            if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                throw transactions.getApiException(response);
            }
            return transactionState(response.readEntity(JsonNode.class), messageLedgerId);
        } catch (ProcessingException e) {
            throw BaseResource.getApiException(e);
        }
    }

    /** Mirrors TransactionInBufferStats.getTransactionStatus for a known transactional write. */
    private static TransactionState transactionState(JsonNode stats, long messageLedgerId)
            throws PulsarAdminException {
        if (stats == null || !stats.path("aborted").isBoolean()) {
            throw new PulsarAdminException(
                    "Missing or invalid aborted flag in transaction buffer stats");
        }
        if (!stats.hasNonNull("tbState") && !stats.hasNonNull("firstLedgerId")) {
            return TransactionState.BROKER_UNSUPPORTED;
        }

        String state = stats.path("tbState").asText();
        switch (state) {
            case "None":
            case "Initializing":
            case "FirstSnapshotting":
                return TransactionState.BUFFER_INITIALIZING;
            case "Close":
            case "ClosedAndCleared":
                return TransactionState.BUFFER_CLOSED;
            case "Ready":
            case "NoSnapshot":
                break;
            default:
                return TransactionState.UNKNOWN;
        }

        JsonNode firstLedger = stats.path("firstLedgerId");
        if (firstLedger.isMissingNode() || firstLedger.isNull()) {
            return TransactionState.EXPIRED_OR_TRUNCATED;
        }
        if (!firstLedger.isIntegralNumber()
                || !firstLedger.canConvertToLong()
                || firstLedger.longValue() < 0) {
            throw new PulsarAdminException("Invalid firstLedgerId in transaction buffer stats");
        }
        if (messageLedgerId < firstLedger.longValue()) {
            return TransactionState.EXPIRED_OR_TRUNCATED;
        }
        if ("NoSnapshot".equals(state)) {
            return TransactionState.UNKNOWN;
        }
        boolean aborted = stats.get("aborted").booleanValue();
        if (stats.hasNonNull("startPosition")) {
            JsonNode startPosition = stats.get("startPosition");
            if (aborted || !startPosition.isTextual() || startPosition.textValue().isEmpty()) {
                throw new PulsarAdminException("Invalid startPosition in transaction buffer stats");
            }
            return TransactionState.ONGOING;
        }
        return aborted ? TransactionState.ABORTED : TransactionState.COMMITTED;
    }
}

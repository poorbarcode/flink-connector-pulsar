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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState;
import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;

import com.sun.net.httpserver.HttpServer;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_ADMIN_URL;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_AUTH_PARAMS;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_AUTH_PLUGIN_CLASS_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises authenticated transaction buffer stats requests against a local endpoint. */
class PulsarTransactionAdminTest {

    private static final String TOPIC = "persistent://tenant/ns/topic-partition-1";

    private static final TxnID TXN_ID = new TxnID(123L, 456L);

    private HttpServer server;
    private PulsarTransactionAdmin admin;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        Configuration configuration = new Configuration();
        configuration.set(PULSAR_ADMIN_URL, "http://127.0.0.1:" + server.getAddress().getPort());
        configuration.set(PULSAR_AUTH_PLUGIN_CLASS_NAME, AuthenticationToken.class.getName());
        configuration.set(PULSAR_AUTH_PARAMS, "token:test-token");
        admin = new PulsarTransactionAdmin(new SinkConfiguration(configuration));
    }

    @AfterEach
    void tearDown() {
        try {
            if (admin != null) {
                admin.close();
            }
        } finally {
            if (server != null) {
                server.stop(0);
            }
        }
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "10 | {\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":10,\"startPosition\":\"10:3\"} | ONGOING",
                "10 | {\"aborted\":true,\"tbState\":\"Ready\",\"firstLedgerId\":10} | ABORTED",
                "10 | {\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":9} | COMMITTED",
                "0 | {\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":0,\"startPosition\":null} | COMMITTED",
                "10 | {\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":11} | EXPIRED_OR_TRUNCATED",
                "10 | {\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":null} | EXPIRED_OR_TRUNCATED",
                "10 | {\"aborted\":false,\"tbState\":\"Ready\"} | EXPIRED_OR_TRUNCATED",
                "10 | {\"aborted\":false,\"tbState\":\"NoSnapshot\",\"firstLedgerId\":11} | EXPIRED_OR_TRUNCATED",
                "10 | {\"aborted\":false,\"tbState\":\"NoSnapshot\",\"firstLedgerId\":10} | UNKNOWN",
                "10 | {\"aborted\":false,\"tbState\":\"None\"} | BUFFER_INITIALIZING",
                "10 | {\"aborted\":true,\"tbState\":\"Initializing\",\"firstLedgerId\":11} | BUFFER_INITIALIZING",
                "10 | {\"aborted\":false,\"tbState\":\"FirstSnapshotting\"} | BUFFER_INITIALIZING",
                "10 | {\"aborted\":false,\"tbState\":\"Close\"} | BUFFER_CLOSED",
                "10 | {\"aborted\":false,\"tbState\":\"ClosedAndCleared\"} | BUFFER_CLOSED",
                "10 | {\"aborted\":false,\"tbState\":\"FutureState\",\"firstLedgerId\":10} | UNKNOWN",
                "10 | {\"aborted\":false} | BROKER_UNSUPPORTED",
                "10 | {\"aborted\":true} | BROKER_UNSUPPORTED",
                "10 | {\"aborted\":false,\"startPosition\":\"10:3\"} | BROKER_UNSUPPORTED"
            })
    void readsPartitionStatus(long ledgerId, String stats, TransactionState expected)
            throws Exception {
        respond(200, stats);
        assertThat(admin.getTransactionState(TXN_ID, TOPIC, ledgerId)).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "{\"tbState\":\"Ready\",\"firstLedgerId\":10}",
                "{\"aborted\":\"false\",\"tbState\":\"Ready\",\"firstLedgerId\":10}",
                "{\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":-1}",
                "{\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":\"bad\"}",
                "{\"aborted\":false,\"tbState\":\"Ready\",\"firstLedgerId\":10,\"startPosition\":false}",
                "{\"aborted\":true,\"tbState\":\"Ready\",\"firstLedgerId\":10,\"startPosition\":\"10:3\"}",
                "invalid JSON"
            })
    void rejectsMalformedStats(String stats) {
        respond(200, stats);
        assertThatThrownBy(() -> admin.getTransactionState(TXN_ID, TOPIC, 10))
                .isInstanceOf(PulsarAdminException.class);
    }

    @Test
    void rejectsNegativeLedgerId() {
        assertThatThrownBy(() -> admin.getTransactionState(TXN_ID, TOPIC, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void propagatesHttpErrors() {
        respond(404, "{\"reason\":\"Topic not found\"}");
        assertThatThrownBy(() -> admin.getTransactionState(TXN_ID, TOPIC, 10))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
    }

    private void respond(int status, String stats) {
        server.createContext(
                "/admin/v3/transactions/transactionInBufferStats/tenant/ns/topic-partition-1/123/456",
                exchange -> {
                    try {
                        if (!"Bearer test-token"
                                .equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                            exchange.sendResponseHeaders(401, -1);
                            return;
                        }
                        byte[] body = stats.getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(status, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
    }
}

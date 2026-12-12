/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cloudberry.dlagent.metrics;

import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PrometheusMetricsTest {
    @Test
    void rendersRpcAndJvmFamilies() {
        PrometheusMetrics metrics = new PrometheusMetrics("127.0.0.1", 1);
        metrics.record("cloudberry.datalake.v1.IcebergCatalogService/LoadTable", "OK", 2_000_000);
        metrics.record("cloudberry.datalake.v1.IcebergCatalogService/LoadTable", "UNIMPLEMENTED", 3_000_000);
        String scrape = metrics.render();
        assertTrue(scrape.contains("dlagent_rpc_requests_total"));
        assertTrue(scrape.contains("code=\"UNIMPLEMENTED\""));
        assertTrue(scrape.contains("dlagent_rpc_duration_seconds_sum"));
        assertTrue(scrape.contains("jvm_memory_used_bytes"));
    }

    @Test
    void servesTheScrapeOverHttp() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        PrometheusMetrics metrics = new PrometheusMetrics("127.0.0.1", port);
        try {
            metrics.start();
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("jvm_threads_live_threads"));
        } finally {
            metrics.close();
        }
    }
}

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
package org.apache.cloudberry.dlagent.iceberg;

import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.PositionOutputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The exclusive create every metadata file is written with, against the S3
 * service DATALAKE_TEST_S3_* names, and nothing in between: no
 * OperationClaims, no retry logic of the agent's.  What it shows is the
 * store's -- that it refuses a PUT with If-None-Match: * on a key it holds
 * -- and what ResolvingFileIO makes of the refusal.  Skipped without a
 * service, as S3EndToEndTest is.
 */
class S3ExclusiveCreateTest {
    private static final String ENDPOINT = System.getenv("DATALAKE_TEST_S3_ENDPOINT");
    private static final String BUCKET = System.getenv("DATALAKE_TEST_S3_BUCKET");
    private static final String ACCESS_KEY = System.getenv("DATALAKE_TEST_S3_ACCESS_KEY");
    private static final String SECRET_KEY = System.getenv("DATALAKE_TEST_S3_SECRET_KEY");
    private static final String REGION = env("DATALAKE_TEST_S3_REGION", "us-east-1");
    private static final String PATH_STYLE = env("DATALAKE_TEST_S3_PATH_STYLE", "true");
    private static final String PREFIX = "datalake_agent_e2e/exclusive-" + UUID.randomUUID();

    private static S3Client s3;
    private static ResolvingFileIO io;

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    @BeforeAll
    static void connect() {
        assumeTrue(ENDPOINT != null && !ENDPOINT.isEmpty() && BUCKET != null && ACCESS_KEY != null
                && SECRET_KEY != null, "DATALAKE_TEST_S3_* is not set; no S3 service to test against");
        s3 = S3Client.builder().endpointOverride(URI.create(ENDPOINT)).region(Region.of(REGION))
                .forcePathStyle(Boolean.parseBoolean(PATH_STYLE))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                .build();
        io = new ResolvingFileIO(Map.of("s3.endpoint", ENDPOINT, "client.region", REGION,
                "s3.path-style-access", PATH_STYLE,
                "s3.access-key-id", ACCESS_KEY, "s3.secret-access-key", SECRET_KEY));
    }

    @AfterAll
    static void clean() {
        if (io != null) {
            io.close();
        }
        if (s3 != null) {
            for (S3Object object : list()) {
                s3.deleteObject(b -> b.bucket(BUCKET).key(object.key()));
            }
            s3.close();
        }
    }

    private static List<S3Object> list() {
        List<S3Object> result = new ArrayList<>();
        s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(BUCKET).prefix(PREFIX + "/").build())
                .contents().forEach(result::add);
        return result;
    }

    private static String key(String name) {
        return PREFIX + "/" + name;
    }

    private static String location(String name) {
        return "s3://" + BUCKET + "/" + key(name);
    }

    private static String content(String name) {
        return s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(key(name))).asUtf8String();
    }

    private static void create(String name, String text) throws Exception {
        try (PositionOutputStream out = io.newOutputFile(location(name)).create()) {
            out.write(text.getBytes(StandardCharsets.UTF_8));
        }
    }

    /* The store itself: a conditional PUT on a key it holds is refused with 412. */
    @Test
    void theStoreRefusesAConditionalPutOnAKeyItHolds() {
        s3.putObject(b -> b.bucket(BUCKET).key(key("raw")), RequestBody.fromString("first"));
        S3Exception refused = assertThrows(S3Exception.class, () -> s3.putObject(
                b -> b.bucket(BUCKET).key(key("raw")).ifNoneMatch("*"), RequestBody.fromString("second")),
                "the store accepted a PUT with If-None-Match: * on a key it holds");
        assertEquals(412, refused.statusCode());
        assertEquals("first", content("raw"));
    }

    /*
     * Through ResolvingFileIO: the first create writes the file; another
     * with other bytes finds it taken; one with the same bytes -- the SDK
     * sending again a PUT whose answer it lost -- is the same write, done.
     */
    @Test
    void anExclusiveCreateIsRefusedUnlessItIsTheSameWrite() throws Exception {
        create("one.metadata.json", "{\"v\":1}");
        assertEquals("{\"v\":1}", content("one.metadata.json"));
        assertThrows(AlreadyExistsException.class, () -> create("one.metadata.json", "{\"v\":2}"));
        assertThrows(AlreadyExistsException.class, () -> create("one.metadata.json", "{\"v\":1} "));
        assertEquals("{\"v\":1}", content("one.metadata.json"), "a refused create changes nothing");
        create("one.metadata.json", "{\"v\":1}");
        assertEquals("{\"v\":1}", content("one.metadata.json"));
    }

    /* Writers racing for one key: one of them wins, and the file is the winner's. */
    @Test
    void racingCreatesHaveOneWinner() throws Exception {
        int writers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            CyclicBarrier start = new CyclicBarrier(writers);
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < writers; i++) {
                String text = "{\"writer\":" + i + "}";
                Callable<String> write = () -> {
                    start.await();
                    create("race.metadata.json", text);
                    return text;
                };
                results.add(pool.submit(write));
            }
            List<String> winners = new ArrayList<>();
            for (Future<String> result : results) {
                try {
                    winners.add(result.get());
                } catch (ExecutionException lost) {
                    assertInstanceOf(AlreadyExistsException.class, lost.getCause());
                }
            }
            assertEquals(1, winners.size(), "winners: " + winners);
            assertEquals(winners.get(0), content("race.metadata.json"));
        } finally {
            pool.shutdownNow();
        }
    }

    /* A write that stops part-way publishes nothing. */
    @Test
    void aWriteThatStopsPartWayPublishesNothing() {
        assertThrows(IndexOutOfBoundsException.class, () -> {
            try (PositionOutputStream out = io.newOutputFile(location("partial.metadata.json")).create()) {
                out.write("{\"format-version\"".getBytes(StandardCharsets.UTF_8));
                out.write(new byte[1], 0, 5);
            }
        });
        assertThrows(NoSuchKeyException.class, () -> content("partial.metadata.json"));
    }

    /* A bulk delete removes what is there and counts what is not as deleted. */
    @Test
    void aBulkDeleteTakesWhatIsThereAndWhatIsGone() {
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String name = "bulk/f" + i;
            s3.putObject(b -> b.bucket(BUCKET).key(key(name)), RequestBody.fromString(name));
            paths.add(location(name));
        }
        paths.add(location("bulk/never-there"));
        io.deleteFiles(paths);
        assertFalse(list().stream().anyMatch(o -> o.key().startsWith(key("bulk/"))));
    }
}

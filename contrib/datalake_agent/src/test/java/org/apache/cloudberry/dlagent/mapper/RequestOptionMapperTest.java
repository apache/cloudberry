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
package org.apache.cloudberry.dlagent.mapper;

import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.proto.StorageConfig;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RequestOptionMapperTest {
    private final RequestOptionMapper mapper = new RequestOptionMapper();

    @Test
    void volumeOptionsBecomeFileIoProperties() {
        IcebergOptions options = mapper.map(Map.of(
                "endpoint", "http://minio:9000",
                "region", "us-east-1",
                "path_style_access", "on",
                "base_path", "s3://bucket/warehouse",
                "access_key_id", "AKIAFAKE",
                "secret_access_key", "SECRETFAKE",
                "session_token", "SESSIONFAKE"));
        assertEquals(Map.of(
                "s3.endpoint", "http://minio:9000",
                "client.region", "us-east-1",
                "s3.path-style-access", "true",
                "s3.access-key-id", "AKIAFAKE",
                "s3.secret-access-key", "SECRETFAKE",
                "s3.session-token", "SESSIONFAKE"), options.fileIoProperties());
        assertEquals("s3://bucket/warehouse", options.location());
        assertTrue(options.secrets().containsAll(java.util.Set.of("AKIAFAKE", "SECRETFAKE", "SESSIONFAKE")));
        assertFalse(options.toString().contains("SECRETFAKE"), options.toString());
    }

    @Test
    void restCatalogOptionsBecomeCatalogProperties() {
        IcebergOptions options = mapper.map(Map.of(
                "type", "polaris",
                "uri", "http://polaris:8181/api/catalog",
                "polaris_server_realm", "default-realm",
                "catalog_name", "lake",
                "warehouse", "lake",
                "client_id", "root",
                "client_secret", "s3cr3t",
                "scope", "PRINCIPAL_ROLE:ALL"));
        assertEquals("lake", options.catalogName());
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("type", "rest");
        expected.put("uri", "http://polaris:8181/api/catalog");
        expected.put("header.Polaris-Realm", "default-realm");
        expected.put("warehouse", "lake");
        expected.put("scope", "PRINCIPAL_ROLE:ALL");
        expected.put("credential", "root:s3cr3t");
        assertEquals(expected, options.catalogProperties());
        assertTrue(options.secrets().contains("s3cr3t"));
        assertTrue(options.secrets().contains("root:s3cr3t"));
    }

    /*
     * A credential pasted with a trailing newline reaches the libraries
     * trimmed, so the trimmed value is recorded for scrubbing as well; a
     * blank one is not, or every run of spaces in a log would be scrubbed.
     */
    @Test
    void aCredentialIsRecordedTrimmedToo() {
        IcebergOptions options = mapper.map(Map.of(
                "type", "polaris", "uri", "http://polaris:8181/api/catalog", "catalog_name", "lake",
                "client_id", "root", "client_secret", "s3cr3t-padded \n", "secret_access_key", "  "));
        assertTrue(options.secrets().contains("s3cr3t-padded \n"), options.secrets().toString());
        assertTrue(options.secrets().contains("s3cr3t-padded"), options.secrets().toString());
        assertFalse(options.secrets().contains("  "), options.secrets().toString());
    }

    @Test
    void hiveKerberosOptions() {
        IcebergOptions options = mapper.map(Map.of(
                "type", "hive", "uri", "thrift://hms:9083", "auth_method", "kerberos",
                "krb_service_principal", "hive/_HOST@REALM",
                "krb_client_principal", "gpadmin@REALM",
                "krb_client_keytab", "/etc/gpadmin.keytab"));
        assertEquals("hive", options.catalogProperties().get("type"));
        assertEquals("hive/_HOST@REALM", options.catalogProperties().get("hive.metastore.kerberos.principal"));
        assertEquals("/etc/gpadmin.keytab", options.catalogProperties().get("cloudberry.kerberos.keytab"));
        assertTrue(options.secrets().contains("/etc/gpadmin.keytab"));
    }

    @Test
    void unknownOptionsAndBadValuesAreRefused() {
        AgentException unknown = assertThrows(AgentException.class,
                () -> mapper.map(Map.of("secretkey", "x")));
        assertTrue(unknown.getMessage().contains("secretkey"));
        assertThrows(AgentException.class, () -> mapper.map(Map.of("type", "builtin")));
        assertThrows(AgentException.class, () -> mapper.map(Map.of("path_style_access", "maybe")));
        assertThrows(AgentException.class, () -> mapper.map(Map.of("client_id", "only-half")));
    }

    @Test
    void everyFdwCredentialOptionIsTreatedAsOne() {
        // dl_is_credential_option() in contrib/datalake_fdw/src/common/dl_option_util.c
        for (String name : new String[] {"username", "krb_client_keytab", "client_id", "client_secret",
                "access_key_id", "secret_access_key", "session_token", "password", "token"}) {
            assertTrue(RequestOptionMapper.isCredentialOption(name), name);
        }
        assertFalse(RequestOptionMapper.isCredentialOption("endpoint"));
        assertFalse(RequestOptionMapper.isCredentialOption("region"));
    }

    @Test
    void storageConfigGivesOptionsAndCredentials() {
        StorageConfig storage = StorageConfig.newBuilder()
                .putOptions("endpoint", "http://e")
                .putOptions("path_style_access", "true")
                .putCredentials("access_key_id", "AKIAFAKE")
                .putCredentials("secret_access_key", "SECRETFAKE").build();
        Map<String, String> options = RequestOptionMapper.options(storage);
        assertEquals(Map.of("endpoint", "http://e", "path_style_access", "true",
                "access_key_id", "AKIAFAKE", "secret_access_key", "SECRETFAKE"), options);
        IcebergOptions mapped = mapper.map(options);
        assertEquals("true", mapped.fileIoProperties().get("s3.path-style-access"));
        assertEquals("SECRETFAKE", mapped.fileIoProperties().get("s3.secret-access-key"));
    }

    @Test
    void aCredentialAmongTheStorageOptionsIsRefused() {
        AgentException misplaced = assertThrows(AgentException.class, () -> RequestOptionMapper.options(
                StorageConfig.newBuilder().putOptions("secret_access_key", "SECRETFAKE").build()));
        assertTrue(misplaced.getMessage().contains("StorageConfig.credentials"), misplaced.getMessage());
        assertFalse(misplaced.getMessage().contains("SECRETFAKE"));
        assertThrows(AgentException.class, () -> RequestOptionMapper.options(StorageConfig.newBuilder()
                .putOptions("endpoint", "http://e").putCredentials("endpoint", "http://f").build()));
        // Only the names datalake_fdw declares are refused; a wide pattern only scrubs.
        assertTrue(RequestOptionMapper.isCredentialOption("token_endpoint"));
        assertFalse(RequestOptionMapper.isDeclaredCredentialOption("token_endpoint"));
        // Iceberg's S3FileIO name for an SSE-C key, which the text scrubber knows too.
        assertTrue(RequestOptionMapper.isCredentialOption("s3.sse.key"));
        assertFalse(RequestOptionMapper.isDeclaredCredentialOption("s3.sse.key"));
    }

    @Test
    void locationOptionsNameTheTableWithoutACatalog() {
        IcebergOptions options = mapper.map(Map.of(
                "metadata_location", "s3://b/t/metadata/00001-x.metadata.json",
                "table_location", "s3://b/t"));
        assertEquals("s3://b/t/metadata/00001-x.metadata.json", options.metadataLocation());
        assertEquals("s3://b/t", options.tableLocation());
        assertTrue(options.catalogProperties().isEmpty());
    }

    /* The same defaults datalake_fdw's S3 client applies (s3_file_system.cpp). */
    @Test
    void s3DefaultsMatchTheFdw() {
        IcebergOptions bare = mapper.map(Map.of());
        assertEquals("us-east-1", bare.fileIoProperties().get("client.region"));
        assertFalse(bare.fileIoProperties().containsKey("s3.path-style-access"),
                "no endpoint: AWS, with virtual-host addressing");

        IcebergOptions endpoint = mapper.map(Map.of("endpoint", "minio:9000"));
        assertEquals("https://minio:9000", endpoint.fileIoProperties().get("s3.endpoint"));
        assertEquals("true", endpoint.fileIoProperties().get("s3.path-style-access"));

        IcebergOptions virtualHost = mapper.map(Map.of("endpoint", "http://s3.example",
                "path_style_access", "off", "region", "eu-west-1"));
        assertEquals("false", virtualHost.fileIoProperties().get("s3.path-style-access"));
        assertEquals("eu-west-1", virtualHost.fileIoProperties().get("client.region"));

        AgentException half = assertThrows(AgentException.class,
                () -> mapper.map(Map.of("access_key_id", "AKIAFAKE")));
        assertTrue(half.getMessage().contains("no secret_access_key"), half.getMessage());
        assertThrows(AgentException.class, () -> mapper.map(Map.of("secret_access_key", "x")));
    }

    @Test
    void theLocationSchemeNamesTheStorage() {
        for (String location : new String[] {"s3://b/t", "s3a://b/t", "s3n://b/t", "S3://b/t"}) {
            assertEquals(StorageScheme.S3, StorageScheme.of(location), location);
        }
        assertEquals(StorageScheme.LOCAL, StorageScheme.of("file:///tmp/t"));
        assertEquals(StorageScheme.LOCAL, StorageScheme.of("/tmp/t"));
        // No location: S3, as every request was before the scheme was looked at.
        assertEquals(StorageScheme.S3, StorageScheme.of(""));
        assertEquals(StorageScheme.S3, StorageScheme.of(null));

        AgentException gcs = assertThrows(AgentException.class,
                () -> StorageScheme.of("gs://user:SECRETFAKE@b/t"));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, gcs.code());
        assertTrue(gcs.getMessage().contains("\"gs://\""), gcs.getMessage());
        assertFalse(gcs.getMessage().contains("SECRETFAKE"), "only the scheme is named");
        assertThrows(AgentException.class, () -> StorageScheme.of("bucket/t"));
        assertThrows(AgentException.class, () -> mapper.map(Map.of("table_location", "hdfs://nn/t")));

        // The version's location wins over the table's, and that over the volume's.
        assertTrue(mapper.map(Map.of("metadata_location", "file:///tmp/t/metadata/v1.metadata.json",
                "table_location", "s3://b/t", "base_path", "s3://b")).fileIoProperties().isEmpty());
        assertFalse(mapper.map(Map.of("table_location", "s3://b/t",
                "base_path", "file:///tmp")).fileIoProperties().isEmpty());
    }

    @Test
    void aLocalVolumeGetsNoS3Defaults() {
        for (Map<String, String> local : List.of(
                Map.of("metadata_location", "file:///tmp/t/metadata/v1.metadata.json"),
                Map.of("table_location", "/tmp/t"),
                Map.of("base_path", "file:///tmp/warehouse"))) {
            assertEquals(Map.of(), mapper.map(local).fileIoProperties(), local.toString());
        }

        // S3 options given with a local location are mapped as for S3, defaults and checks included.
        Map<String, String> withS3 = new LinkedHashMap<>();
        withS3.put("metadata_location", "file:///tmp/t/metadata/v1.metadata.json");
        withS3.put("access_key_id", "AKIAFAKE");
        withS3.put("secret_access_key", "SECRETFAKE");
        Map<String, String> s3Only = new LinkedHashMap<>(withS3);
        s3Only.remove("metadata_location");
        assertEquals(mapper.map(s3Only).fileIoProperties(), mapper.map(withS3).fileIoProperties());
        assertEquals("us-east-1", mapper.map(withS3).fileIoProperties().get("client.region"));
        assertThrows(AgentException.class, () -> mapper.map(Map.of(
                "table_location", "/tmp/t", "access_key_id", "AKIAFAKE")));
    }

    /* The constants are the wire names on one side and Iceberg's property names on the other. */
    @Test
    void s3OptionsMapThroughTheirConstants() {
        IcebergOptions mapped = mapper.map(Map.of(
                OptionKeys.Fdw.METADATA_LOCATION, "s3a://b/t/metadata/v1.metadata.json",
                OptionKeys.Fdw.ENDPOINT, "seaweedfs:8333",
                OptionKeys.Fdw.ACCESS_KEY_ID, "AKIAFAKE",
                OptionKeys.Fdw.SECRET_ACCESS_KEY, "SECRETFAKE",
                OptionKeys.Fdw.SESSION_TOKEN, "SESSIONFAKE"));
        assertEquals(Map.of(
                "s3.endpoint", "https://seaweedfs:8333",
                "s3.path-style-access", "true",
                "client.region", "us-east-1",
                "s3.access-key-id", "AKIAFAKE",
                "s3.secret-access-key", "SECRETFAKE",
                "s3.session-token", "SESSIONFAKE"), mapped.fileIoProperties());
        assertEquals(Map.of(
                OptionKeys.S3.ENDPOINT, "https://seaweedfs:8333",
                OptionKeys.S3.PATH_STYLE_ACCESS, "true",
                OptionKeys.S3.CLIENT_REGION, S3StorageOptionMapper.DEFAULT_REGION,
                OptionKeys.S3.ACCESS_KEY_ID, "AKIAFAKE",
                OptionKeys.S3.SECRET_ACCESS_KEY, "SECRETFAKE",
                OptionKeys.S3.SESSION_TOKEN, "SESSIONFAKE"), mapped.fileIoProperties());

        // An explicit region and path style win over the defaults.
        Map<String, String> explicit = new S3StorageOptionMapper().map(Map.of(
                OptionKeys.Fdw.ENDPOINT, "http://s3.example",
                OptionKeys.Fdw.REGION, "ap-southeast-1",
                OptionKeys.Fdw.PATH_STYLE_ACCESS, "off"));
        assertEquals("ap-southeast-1", explicit.get(OptionKeys.S3.CLIENT_REGION));
        assertEquals("false", explicit.get(OptionKeys.S3.PATH_STYLE_ACCESS));
        assertEquals("http://s3.example", explicit.get(OptionKeys.S3.ENDPOINT));

        // Catalog options keep their own names, also through the constants.
        IcebergOptions rest = mapper.map(Map.of(OptionKeys.Fdw.TYPE, "polaris",
                OptionKeys.Fdw.POLARIS_SERVER_REALM, "realm",
                OptionKeys.Fdw.CLIENT_ID, "root", OptionKeys.Fdw.CLIENT_SECRET, "s3cr3t"));
        assertEquals("rest", rest.catalogProperties().get(OptionKeys.Catalog.TYPE));
        assertEquals("realm", rest.catalogProperties().get("header.Polaris-Realm"));
        assertEquals("root:s3cr3t", rest.catalogProperties().get(OptionKeys.Catalog.CREDENTIAL));
    }
}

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

/**
 * The option and property names the mapper speaks, in one place.
 *
 * {@link Fdw} holds datalake_fdw's option names, as a request carries them;
 * {@link Catalog} and {@link S3} the Iceberg property names they become.  The
 * Iceberg names are written out rather than taken from Iceberg's own constants
 * (CatalogProperties, S3FileIOProperties, AwsClientProperties): this package
 * does not depend on Iceberg.
 */
public final class OptionKeys {
    private OptionKeys() {
    }

    /**
     * datalake_fdw's option names (iceberg_volume_option.h,
     * iceberg_catalog_option.h, dl_option_util.h).  They are the wire
     * contract: renaming one breaks every client that sends it.
     */
    public static final class Fdw {
        // Volume server options.
        public static final String ENDPOINT = "endpoint";
        public static final String REGION = "region";
        public static final String PATH_STYLE_ACCESS = "path_style_access";
        public static final String BASE_PATH = "base_path";

        // A table reached without a catalog, by the exact version its caller keeps.
        public static final String METADATA_LOCATION = "metadata_location";
        public static final String TABLE_LOCATION = "table_location";

        // Volume user mapping options.
        public static final String ACCESS_KEY_ID = "access_key_id";
        public static final String SECRET_ACCESS_KEY = "secret_access_key";
        public static final String SESSION_TOKEN = "session_token";
        public static final String USERNAME = "username";

        // Catalog server options.
        public static final String TYPE = "type";
        public static final String URI = "uri";
        public static final String POLARIS_SERVER_REALM = "polaris_server_realm";
        public static final String CATALOG_NAME = "catalog_name";
        public static final String WAREHOUSE = "warehouse";

        // Catalog user mapping options.
        public static final String AUTH_METHOD = "auth_method";
        public static final String KRB_SERVICE_PRINCIPAL = "krb_service_principal";
        public static final String KRB_CLIENT_PRINCIPAL = "krb_client_principal";
        public static final String KRB_CLIENT_KEYTAB = "krb_client_keytab";
        public static final String CLIENT_ID = "client_id";
        public static final String CLIENT_SECRET = "client_secret";
        public static final String SCOPE = "scope";

        private Fdw() {
        }
    }

    /**
     * What CatalogUtil.buildIcebergCatalog takes: Iceberg's own names, and
     * "cloudberry.*" for what Iceberg has no property for.
     */
    public static final class Catalog {
        public static final String TYPE = "type";
        public static final String URI = "uri";
        public static final String WAREHOUSE = "warehouse";
        /* The REST client's OAuth2 client credential, "id:secret". */
        public static final String CREDENTIAL = "credential";
        public static final String SCOPE = "scope";
        /* Iceberg's REST client sends every "header.*" property as a request header. */
        public static final String POLARIS_REALM_HEADER = "header.Polaris-Realm";
        public static final String HIVE_KERBEROS_PRINCIPAL = "hive.metastore.kerberos.principal";

        public static final String USERNAME = "cloudberry.username";
        public static final String AUTH_METHOD = "cloudberry.auth-method";
        public static final String KERBEROS_PRINCIPAL = "cloudberry.kerberos.principal";
        public static final String KERBEROS_KEYTAB = "cloudberry.kerberos.keytab";

        private Catalog() {
        }
    }

    /** What S3FileIO.initialize takes. */
    public static final class S3 {
        public static final String ENDPOINT = "s3.endpoint";
        public static final String PATH_STYLE_ACCESS = "s3.path-style-access";
        public static final String ACCESS_KEY_ID = "s3.access-key-id";
        public static final String SECRET_ACCESS_KEY = "s3.secret-access-key";
        public static final String SESSION_TOKEN = "s3.session-token";
        /* The AWS client's, shared by every AWS service Iceberg talks to. */
        public static final String CLIENT_REGION = "client.region";

        private S3() {
        }
    }
}

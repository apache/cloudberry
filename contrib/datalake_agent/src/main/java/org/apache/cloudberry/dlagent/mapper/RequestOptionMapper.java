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

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.mapper.OptionKeys.Catalog;
import org.apache.cloudberry.dlagent.mapper.OptionKeys.Fdw;
import org.apache.cloudberry.dlagent.proto.StorageConfig;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Turns the options of a foreign server and its user mapping, as datalake_fdw
 * sends them, into Iceberg property maps.
 *
 * This is the one place an fdw option name meets an Iceberg property name
 * (both are listed in {@link OptionKeys}).  The agent keeps no configuration
 * of its own for a table, so everything a catalog or a FileIO needs comes
 * through here, per request.  An option this table does not know is refused
 * rather than passed on: a misspelling would otherwise reach Iceberg as a
 * property nothing reads.
 *
 * Catalog options are mapped here.  Storage options are mapped by the
 * {@link StorageOptionMapper} of the storage the table's location names
 * ({@link StorageScheme}), so that each kind of storage writes only its own
 * FileIO properties.
 */
public final class RequestOptionMapper {
    /*
     * CATALOG options are renamed to the property in their row; STORAGE ones
     * are handed, under their own names, to the storage's mapper; SPECIAL
     * ones are handled one by one in map().
     */
    private enum Target { CATALOG, STORAGE, SPECIAL }

    /** One row per option: where it goes, under what name, and whether it is a credential. */
    private record Option(Target target, String property, boolean credential) {
        static Option catalog(String property, boolean credential) {
            return new Option(Target.CATALOG, property, credential);
        }

        static Option storage(boolean credential) {
            return new Option(Target.STORAGE, null, credential);
        }

        static Option special(boolean credential) {
            return new Option(Target.SPECIAL, null, credential);
        }
    }

    private static final Map<String, Option> OPTIONS = options();

    /*
     * Credential-looking names the table above does not list.  Used only to
     * decide what to redact from a log, where guessing wide is cheap.
     */
    private static final Pattern CREDENTIAL_NAME = Pattern.compile(
            "(?i).*(password|passwd|secret|token|credential|keytab|private[-_.]?key"
                    + "|access[-_.]?key|sse[-_.]?key|authorization).*");

    private static Map<String, Option> options() {
        Map<String, Option> o = new LinkedHashMap<>();
        // Volume server options.
        o.put(Fdw.ENDPOINT, Option.storage(false));
        o.put(Fdw.REGION, Option.storage(false));
        o.put(Fdw.PATH_STYLE_ACCESS, Option.storage(false));
        o.put(Fdw.BASE_PATH, Option.special(false));
        /*
         * A table reached without a catalog.  Its caller keeps the pointer to
         * the current version -- the Builtin catalog keeps it in a system
         * table on the coordinator -- and names that version here; the agent
         * never resolves a name to a version itself.
         */
        o.put(Fdw.METADATA_LOCATION, Option.special(false));
        o.put(Fdw.TABLE_LOCATION, Option.special(false));
        // Volume user mapping options.  dl_is_credential_option() names the credentials.
        o.put(Fdw.ACCESS_KEY_ID, Option.storage(true));
        o.put(Fdw.SECRET_ACCESS_KEY, Option.storage(true));
        o.put(Fdw.SESSION_TOKEN, Option.storage(true));
        o.put(Fdw.USERNAME, Option.catalog(Catalog.USERNAME, true));
        // Catalog server options.
        o.put(Fdw.TYPE, Option.special(false));
        o.put(Fdw.URI, Option.catalog(Catalog.URI, false));
        // Polaris names its realm in a request header.
        o.put(Fdw.POLARIS_SERVER_REALM, Option.catalog(Catalog.POLARIS_REALM_HEADER, false));
        o.put(Fdw.CATALOG_NAME, Option.special(false));
        o.put(Fdw.WAREHOUSE, Option.catalog(Catalog.WAREHOUSE, false));
        // Catalog user mapping options.
        o.put(Fdw.AUTH_METHOD, Option.catalog(Catalog.AUTH_METHOD, false));
        o.put(Fdw.KRB_SERVICE_PRINCIPAL, Option.catalog(Catalog.HIVE_KERBEROS_PRINCIPAL, false));
        o.put(Fdw.KRB_CLIENT_PRINCIPAL, Option.catalog(Catalog.KERBEROS_PRINCIPAL, false));
        o.put(Fdw.KRB_CLIENT_KEYTAB, Option.catalog(Catalog.KERBEROS_KEYTAB, true));
        // Iceberg's REST client takes the two as one Catalog.CREDENTIAL, "id:secret".
        o.put(Fdw.CLIENT_ID, Option.special(true));
        o.put(Fdw.CLIENT_SECRET, Option.special(true));
        o.put(Fdw.SCOPE, Option.catalog(Catalog.SCOPE, false));
        return Map.copyOf(o);
    }

    /** True when an option of this name holds a credential, and its value is never logged. */
    public static boolean isCredentialOption(String name) {
        if (name == null) {
            return false;
        }
        String key = name.trim().toLowerCase(Locale.ROOT);
        Option option = OPTIONS.get(key);
        return option != null ? option.credential() : CREDENTIAL_NAME.matcher(key).matches();
    }

    /**
     * True for the options datalake_fdw itself names as credentials -- those
     * it must send in StorageConfig.credentials.  Narrower than
     * isCredentialOption(), whose wide pattern only decides what to scrub.
     */
    public static boolean isDeclaredCredentialOption(String name) {
        if (name == null) {
            return false;
        }
        Option option = OPTIONS.get(name.trim().toLowerCase(Locale.ROOT));
        return option != null && option.credential();
    }

    public IcebergOptions map(Map<String, String> options) {
        Map<String, String> catalog = new LinkedHashMap<>();
        Map<String, String> storage = new LinkedHashMap<>();
        Set<String> secrets = new LinkedHashSet<>();
        String catalogName = "";
        String location = "";
        String metadataLocation = "";
        String tableLocation = "";
        String clientId = null;
        String clientSecret = null;

        /*
         * Record credential values on the returned IcebergOptions (request-wide
         * scrubbing is done by RequestSecrets).  Trimmed as well, as the loop
         * below hands them on, so that a message quoting the trimmed value
         * is scrubbed too.
         */
        options.forEach((name, value) -> {
            if (isCredentialOption(name) && value != null && !value.isBlank()) {
                secrets.add(value);
                secrets.add(value.trim());
            }
        });

        for (Map.Entry<String, String> entry : options.entrySet()) {
            String name = entry.getKey();
            String value = entry.getValue() == null ? "" : entry.getValue().trim();
            Option option = OPTIONS.get(name);
            if (option == null) {
                throw AgentException.invalidArgument("unknown option \"" + name + "\"");
            }
            switch (name) {
                case Fdw.TYPE -> catalog.put(Catalog.TYPE, catalogType(value));
                case Fdw.CATALOG_NAME -> catalogName = value;
                case Fdw.BASE_PATH -> location = value;
                case Fdw.METADATA_LOCATION -> metadataLocation = value;
                case Fdw.TABLE_LOCATION -> tableLocation = value;
                case Fdw.CLIENT_ID -> clientId = value;
                case Fdw.CLIENT_SECRET -> clientSecret = value;
                default -> {
                    if (option.target() == Target.STORAGE) {
                        storage.put(name, value);
                    } else {
                        catalog.put(option.property(), value);
                    }
                }
            }
        }

        // The most specific location names the storage: the version, else the table, else the volume.
        String where = !metadataLocation.isEmpty() ? metadataLocation
                : !tableLocation.isEmpty() ? tableLocation : location;
        Map<String, String> fileIo = StorageScheme.of(where).mapper().map(storage);

        if ((clientId == null) != (clientSecret == null)) {
            throw AgentException.invalidArgument(
                    Fdw.CLIENT_ID + " and " + Fdw.CLIENT_SECRET + " must be given together");
        }
        if (clientId != null) {
            catalog.put(Catalog.CREDENTIAL, clientId + ":" + clientSecret);
            secrets.add(clientId + ":" + clientSecret);
        }
        return new IcebergOptions(catalogName, catalog, fileIo, location, metadataLocation,
                tableLocation, secrets);
    }

    /**
     * The options and credentials a request carries in its StorageConfig, as
     * one map.  A credential among the options is refused: the contract keeps
     * credentials in their own map, which is what marks them sensitive.
     */
    public static Map<String, String> options(StorageConfig storage) {
        Map<String, String> result = new LinkedHashMap<>();
        storage.getOptionsMap().forEach((key, value) -> {
            if (isDeclaredCredentialOption(key)) {
                throw AgentException.invalidArgument("option \"" + key
                        + "\" is a credential, and goes in StorageConfig.credentials");
            }
            result.put(key, value);
        });
        storage.getCredentialsMap().forEach((key, value) -> {
            if (result.put(key, value) != null) {
                throw AgentException.invalidArgument("option \"" + key
                        + "\" is given both as an option and as a credential");
            }
        });
        return result;
    }

    public static Map<String, String> options(Struct struct) {
        Map<String, String> result = new LinkedHashMap<>();
        struct.getFieldsMap().forEach((key, value) -> result.put(key, scalar(key, value)));
        return result;
    }

    private static String scalar(String key, Value value) {
        return switch (value.getKindCase()) {
            case STRING_VALUE -> value.getStringValue();
            case BOOL_VALUE -> Boolean.toString(value.getBoolValue());
            case NUMBER_VALUE -> value.getNumberValue() == Math.rint(value.getNumberValue())
                    ? Long.toString((long) value.getNumberValue())
                    : Double.toString(value.getNumberValue());
            default -> throw AgentException.invalidArgument("option \"" + key + "\" must be a scalar");
        };
    }

    /*
     * Iceberg's names for the catalog implementations.  "polaris" is
     * datalake_fdw's alias for a REST catalog, which is what Polaris is.
     */
    private static String catalogType(String value) {
        String type = value.toLowerCase(Locale.ROOT);
        return switch (type) {
            case "rest", "polaris" -> "rest";
            case "hive", "hadoop" -> type;
            default -> throw AgentException.invalidArgument(
                    "catalog type \"" + value + "\" is not one the agent serves"
                            + " (rest, polaris, hive, hadoop)");
        };
    }
}

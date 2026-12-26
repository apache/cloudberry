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

import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.PositionOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

/**
 * TableOperations whose commit writes a new metadata file and stops there.
 *
 * Every Iceberg change -- an append, a row delta, a schema update -- ends in
 * TableOperations.commit(base, new).  A catalog's commit writes the new
 * metadata file and then swaps its pointer to it; this one only writes the
 * file.  The pointer belongs to the caller: the Builtin catalog swaps it in a
 * system table on the coordinator, a provider through its catalog.  So the
 * agent stages the change, and the caller decides whether it lands.
 *
 * The file's name is fixed before the change runs, from the request's
 * operation_id, and it is created atomically and exclusively through
 * ResolvingFileIO (conditional PUT with If-None-Match: * on S3, temp file +
 * link(2) on local storage): if a retry of the same request gets there second,
 * the write fails with AlreadyExistsException and the caller picks up the
 * file the first attempt wrote.
 *
 * The file is written whole or not at all (writeNew): a name derived from an
 * operation_id is the one every retry of that operation looks for, and a
 * part of a file left under it would answer them all.
 *
 * One change per instance.  current() is the base until the change commits,
 * and the staged version after, which is what Iceberg reads back to confirm
 * its change landed.
 */
final class StagingTableOperations implements TableOperations {
    /* 00003-<uuid>.metadata.json, as Iceberg's catalogs name it; v3.metadata.json, as Hadoop's. */
    private static final Pattern NUMBERED = Pattern.compile("^(\\d+)-.*");
    private static final Pattern HADOOP = Pattern.compile("^v(\\d+)\\..*");

    private final TableMetadata base;
    private final FileIO io;
    private final String metadataDirectory;
    private final String stagedFileStem;
    private TableMetadata staged;
    private String stagedLocation;

    /**
     * @param stagedFileStem the staged file's unique part; the version number
     *                       and the codec's extension are added around it
     */
    StagingTableOperations(TableMetadata base, FileIO io, String stagedFileStem) {
        this.base = base;
        this.io = io;
        this.metadataDirectory = parent(base.metadataFileLocation());
        this.stagedFileStem = stagedFileStem;
    }

    /** Where the staged file is written, known before the change runs. */
    String stagedLocation() {
        return metadataDirectory + "/" + metadataFileName(nextVersion(base.metadataFileLocation()),
                stagedFileStem, base.properties());
    }

    /**
     * A metadata file's name as Iceberg's catalogs give it: the version, five
     * digits; a unique part; and the extension of the table's
     * write.metadata.compression-codec -- 00003-<uuid>.metadata.json, or
     * .gz.metadata.json under gzip.  An unknown codec is
     * IllegalArgumentException.
     */
    static String metadataFileName(int version, String stem, Map<String, String> properties) {
        String codec = properties.getOrDefault(TableProperties.METADATA_COMPRESSION,
                TableProperties.METADATA_COMPRESSION_DEFAULT);
        return String.format("%05d-%s%s", version, stem, TableMetadataParser.getFileExtension(codec));
    }

    /** The staged version, or null when the change has not committed. */
    TableMetadata staged() {
        return staged;
    }

    @Override
    public TableMetadata current() {
        return staged != null ? staged : base;
    }

    @Override
    public TableMetadata refresh() {
        return current();
    }

    @Override
    public void commit(TableMetadata from, TableMetadata metadata) {
        if (staged != null || from != base) {
            // Not a race anyone else can win: a second change on one staging.
            throw new CommitFailedException("a staging takes exactly one change");
        }
        String location = stagedLocation();
        writeNew(io, metadata, location);
        stagedLocation = location;
        // What a read of the file would give, without the read.
        staged = TableMetadata.buildFrom(metadata).discardChanges()
                .withMetadataLocation(location).build();
    }

    String committedLocation() {
        return stagedLocation;
    }

    @Override
    public FileIO io() {
        return io;
    }

    @Override
    public EncryptionManager encryption() {
        return PlaintextEncryptionManager.instance();
    }

    @Override
    public String metadataFileLocation(String fileName) {
        return metadataDirectory + "/" + fileName;
    }

    @Override
    public LocationProvider locationProvider() {
        return LocationProviders.locationsFor(current().location(), current().properties());
    }

    /**
     * Writes a new metadata file, created exclusively (AlreadyExistsException
     * when the location is taken).
     *
     * The file is made in memory first, compressed when its name says so, as
     * TableMetadataParser.write would compress it, and only then written, in
     * one piece.  TableMetadataParser.write makes the JSON into the open
     * stream, so a failure part-way through -- anything but an IOException --
     * would still close the stream and publish the part written so far.
     */
    static void writeNew(FileIO io, TableMetadata metadata, String location) {
        byte[] bytes = serialize(metadata, location);
        try (PositionOutputStream out = io.newOutputFile(location).create()) {
            out.write(bytes);
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to write %s", Locations.redact(location));
        }
    }

    private static byte[] serialize(TableMetadata metadata, String location) {
        byte[] json = TableMetadataParser.toJson(metadata).getBytes(StandardCharsets.UTF_8);
        if (TableMetadataParser.Codec.fromFileName(location) != TableMetadataParser.Codec.GZIP) {
            return json;
        }
        ByteArrayOutputStream compressed = new ByteArrayOutputStream(json.length / 4 + 64);
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(json);
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
        return compressed.toByteArray();
    }

    static String parent(String location) {
        int slash = location.lastIndexOf('/');
        if (slash <= 0) {
            throw new IllegalArgumentException("metadata location has no directory: "
                    + Locations.redact(location));
        }
        return location.substring(0, slash);
    }

    /* One past the base's number, as a catalog would number it; 1 when the base has none. */
    static int nextVersion(String baseLocation) {
        String name = baseLocation.substring(baseLocation.lastIndexOf('/') + 1);
        for (Pattern pattern : new Pattern[] {NUMBERED, HADOOP}) {
            Matcher m = pattern.matcher(name);
            if (m.matches()) {
                try {
                    return Math.addExact(Integer.parseInt(m.group(1)), 1);
                } catch (NumberFormatException | ArithmeticException tooLarge) {
                    return 1;
                }
            }
        }
        return 1;
    }
}

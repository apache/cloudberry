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

import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * DropTable's purge: what a table version reaches, deleted in an order that
 * a failure part-way through cannot turn into files nobody can find again.
 *
 * First everything is read: the manifest list of every snapshot, and every
 * manifest they name, data and delete manifests alike.  A file that cannot
 * be read hides data files nobody could find again, so the purge stops there
 * having deleted nothing.  Then the data and delete files go, in bulk where
 * the FileIO can; a file already gone counts as deleted.  A failure there
 * stops the purge too, with all of the metadata still in place, so that the
 * request sent again reads the same files and deletes what is left.  Then
 * the metadata goes, a step at a time, a failure in any of them stopping the
 * purge: the manifests; then the manifest lists, the statistics files and
 * the earlier metadata files of the log; then the metadata files that no
 * version reaches; then the version's own file.  Its marker goes last, and
 * is left if it cannot be deleted.
 *
 * The marker is "metadata/" and the name of the version's own file with
 * ".purge" added, and holds that file's location.  It is written once the
 * data and delete files are dealt with -- deleted, or left as below -- and
 * before any metadata is deleted; a purge that cannot write it stops there.
 * So a purge needs leave to write in "metadata/", not only to read and
 * delete, and first uses it after the data files are deleted: with
 * credentials that cannot write, it stops there each time it is sent until
 * they can.  A purge sent again after a failure in the metadata steps finds manifests
 * or manifest lists already deleted, and without the marker could not tell
 * that from a table missing a file: it would stop with NOT_FOUND, while the
 * version's own file, still there, kept the location taken.  So when a
 * manifest list or a manifest is not there and the version's marker is, the
 * data and delete files are not looked for again: the manifests are taken
 * from the manifest lists still there -- a list goes only after every
 * manifest -- and the metadata steps run, a file already gone counting as
 * deleted.  Without the marker a missing file stops the purge as before, and
 * any other failure to read stops it either way.  So does a failure to find
 * out whether the marker is there, and that failure is the one reported, the
 * missing file added to it: reported as NOT_FOUND, a failure that may pass
 * (a 503, say) would read as one that will not.  A marker left behind, by a
 * purge whose last step failed or by hand, is harmless: it is consulted only
 * when a file of its version is missing, it does not make the location look
 * taken, and the next purge there deletes it with the other files no version
 * reaches.
 *
 * What no version reaches is still the table's.  A change staged and never
 * made current leaves its metadata file, manifest list and manifests, and a
 * metadata file that dropped out of the log
 * (write.metadata.previous-versions-max) is in no version's.  Left behind,
 * they would make the location look taken: a CreateTable there finds a
 * metadata file and answers ALREADY_EXISTS.  So the files directly in the
 * table's "metadata/" whose names are Iceberg's metadata files' --
 * *.metadata.json (*.gz.metadata.json among them), *.metadata.json.gz,
 * *.avro, *.stats and *.puffin -- or a purge marker's, *.purge, are listed
 * and deleted too, whatever gc.enabled says.  Nothing else is: not "data/",
 * not a subdirectory of "metadata/", nor anything else the location holds,
 * which may be the caller's.
 *
 * Only files inside the table's location are deleted.  A manifest may name
 * any path -- another table's file, or a local one in an S3 table -- and a
 * purge that followed it would delete what is not the table's, on the
 * agent's host with the agent's rights.  Such a path is left alone and
 * logged.  The location is TableMetadata.location(): a write.data.path or
 * write.metadata.path outside it is not followed (Locations.TableRoot).
 *
 * With gc.enabled false the table's data files may be another table's too,
 * so, as Iceberg's own CatalogUtil.dropTableData does, they are left and
 * only the metadata goes.
 */
final class TablePurge {
    private static final Logger LOG = LoggerFactory.getLogger(TablePurge.class);
    /* What a version's file name is followed by in the name of its marker. */
    static final String MARKER_SUFFIX = ".purge";

    private TablePurge() {
    }

    static void purge(FileIO io, TableMetadata metadata) {
        Locations.TableRoot root = Locations.root(metadata.location());
        String own = metadata.metadataFileLocation();
        String shown = Locations.redact(own);
        String directory = metadataDirectory(root, metadata.location());
        String marker = directory == null ? null : directory + fileName(own) + MARKER_SUFFIX;
        boolean gc = PropertyUtil.propertyAsBoolean(metadata.properties(), TableProperties.GC_ENABLED,
                TableProperties.GC_ENABLED_DEFAULT);

        Map<String, ManifestFile> manifests = new LinkedHashMap<>();
        Set<String> manifestLists = new LinkedHashSet<>();
        Set<String> contentFiles = new LinkedHashSet<>();
        boolean contentDone;
        try {
            readAll(io, metadata, gc, manifests, manifestLists, contentFiles);
            contentDone = false;
        } catch (RuntimeException unread) {
            if (!isNotFound(unread) || !markerThere(io, marker, unread)) {
                throw unread;
            }
            LOG.info("an earlier purge of the table at {} got past its data and delete files;"
                    + " deleting what is left of its metadata", shown);
            manifests.clear();
            manifestLists.clear();
            readWhatIsLeft(io, metadata, manifests, manifestLists);
            contentDone = true;
        }

        if (!contentDone) {
            try {
                deleteAll(io, inside(root, contentFiles, "data or delete file"));
            } catch (BulkDeletionFailureException partly) {
                throw IcebergFailures.incompleteDelete(partly, partly.numberFailedObjects()
                        + " data or delete files of the table at " + shown + " could not be deleted;"
                        + " its metadata was kept, so the purge can be sent again");
            }
            if (marker != null) {
                writeMarker(io, marker, own);
            }
        }

        deleteMetadata(io, inside(root, manifests.keySet(), "manifest"), shown);
        List<String> metadataFiles = new ArrayList<>(manifestLists);
        metadata.statisticsFiles().stream().map(StatisticsFile::path).forEach(metadataFiles::add);
        metadata.partitionStatisticsFiles().stream().map(PartitionStatisticsFile::path)
                .forEach(metadataFiles::add);
        metadata.previousFiles().stream().map(TableMetadata.MetadataLogEntry::file)
                .forEach(metadataFiles::add);
        deleteMetadata(io, inside(root, metadataFiles, "metadata file"), shown);
        if (directory != null) {
            deleteMetadata(io, unreached(io, root, directory, own, marker), shown);
        }
        if (!inside(root, List.of(own), "metadata file").isEmpty()) {
            deleteOne(io, own);
        }
        if (marker != null) {
            try {
                deleteOne(io, marker);
            } catch (RuntimeException left) {
                // The table is gone; the marker is swept by the next purge at this location.
                LOG.warn("purge deleted the table at {} but not its marker {}", shown,
                        Locations.redact(marker), left);
            }
        }
    }

    /*
     * Every manifest list and manifest of the version, and, with gc.enabled,
     * the data and delete files the manifests name.
     */
    private static void readAll(FileIO io, TableMetadata metadata, boolean gc,
                                Map<String, ManifestFile> manifests, Set<String> manifestLists,
                                Set<String> contentFiles) {
        for (Snapshot snapshot : metadata.snapshots()) {
            if (snapshot.manifestListLocation() != null) {
                manifestLists.add(snapshot.manifestListLocation());
            }
            for (ManifestFile manifest : snapshot.allManifests(io)) {
                manifests.putIfAbsent(manifest.path(), manifest);
            }
        }
        if (gc) {
            for (ManifestFile manifest : manifests.values()) {
                try (CloseableIterable<String> paths = ManifestFiles.readPaths(manifest, io,
                        metadata.specsById())) {
                    paths.forEach(contentFiles::add);
                } catch (IOException error) {
                    throw new UncheckedIOException(error);
                }
            }
        }
    }

    /*
     * Every manifest list of the version, and the manifests named by those
     * still there.  A list that is not there was deleted by an earlier purge
     * after every manifest, so what it named is gone too.
     */
    private static void readWhatIsLeft(FileIO io, TableMetadata metadata,
                                       Map<String, ManifestFile> manifests, Set<String> manifestLists) {
        for (Snapshot snapshot : metadata.snapshots()) {
            if (snapshot.manifestListLocation() != null) {
                manifestLists.add(snapshot.manifestListLocation());
            }
            List<ManifestFile> listed;
            try {
                listed = snapshot.allManifests(io);
            } catch (RuntimeException unread) {
                if (!isNotFound(unread)) {
                    throw unread;
                }
                continue;
            }
            for (ManifestFile manifest : listed) {
                manifests.putIfAbsent(manifest.path(), manifest);
            }
        }
    }

    /*
     * Whether this version's marker is there.  When that cannot be found
     * out, the purge fails with the reason the check failed, the file found
     * missing added to it: the client then sees whether sending the purge
     * again may help.
     */
    private static boolean markerThere(FileIO io, String marker, RuntimeException unread) {
        if (marker == null) {
            return false;
        }
        try {
            return io.newInputFile(marker).exists();
        } catch (RuntimeException unknown) {
            unknown.addSuppressed(unread);
            throw unknown;
        }
    }

    /* Written whole or not at all, and over a marker an earlier purge of the version left. */
    private static void writeMarker(FileIO io, String marker, String own) {
        byte[] content = Locations.canonical(own).getBytes(StandardCharsets.UTF_8);
        try (PositionOutputStream out = io.newOutputFile(marker).createOrOverwrite()) {
            out.write(content);
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to write %s", Locations.redact(marker));
        }
    }

    private static void deleteMetadata(FileIO io, List<String> paths, String shown) {
        try {
            deleteAll(io, paths);
        } catch (BulkDeletionFailureException partly) {
            throw IcebergFailures.incompleteDelete(partly, partly.numberFailedObjects()
                    + " manifest, statistics or metadata files of the table at " + shown
                    + " could not be deleted; the purge can be sent again to delete the rest");
        }
    }

    /*
     * The table's "metadata/" directory, with its trailing slash; null, and
     * logged, when it is not inside the table's location (Locations.TableRoot),
     * as when the location cannot be read.
     */
    private static String metadataDirectory(Locations.TableRoot root, String tableLocation) {
        String location = tableLocation;
        while (location.endsWith("/") && location.length() > 1) {
            location = location.substring(0, location.length() - 1);
        }
        String directory = location + "/metadata/";
        if (!root.contains(directory)) {
            LOG.warn("purge leaves the metadata directory {}, and writes no marker there: it is not"
                    + " inside the table location {}", Locations.redact(directory),
                    Locations.redact(root.location()));
            return null;
        }
        return directory;
    }

    private static String fileName(String location) {
        return location.substring(location.lastIndexOf('/') + 1);
    }

    /*
     * The metadata files left directly in the table's "metadata/", the
     * version's own file and its marker aside: what the passes over what the
     * version reaches did not delete.
     */
    private static List<String> unreached(FileIO io, Locations.TableRoot root, String directory,
                                          String own, String marker) {
        Locations.Place where = Locations.place(directory);
        String directoryPath = where.path();
        while (directoryPath.endsWith("/") && directoryPath.length() > 1) {
            directoryPath = directoryPath.substring(0, directoryPath.length() - 1);
        }
        String ownFile = Locations.canonical(own);
        String ownMarker = Locations.canonical(marker);
        List<String> left = new ArrayList<>();
        for (FileInfo file : ((SupportsPrefixOperations) io).listPrefix(directory)) {
            Locations.Place place;
            try {
                place = Locations.place(file.location());
            } catch (AgentException unusable) {
                continue;
            }
            String path = place.path();
            int slash = path.lastIndexOf('/');
            if (place.family() == where.family() && place.authority().equals(where.authority())
                    && slash >= 0 && path.substring(0, slash).equals(directoryPath)
                    && isMetadataFileName(path.substring(slash + 1))) {
                String canonical = Locations.canonical(file.location());
                if (!canonical.equals(ownFile) && !canonical.equals(ownMarker)) {
                    left.add(file.location());
                }
            }
        }
        return inside(root, left, "metadata file");
    }

    private static boolean isMetadataFileName(String name) {
        return name.endsWith(".metadata.json") || name.endsWith(".metadata.json.gz")
                || name.endsWith(".avro") || name.endsWith(".stats") || name.endsWith(".puffin")
                || name.endsWith(MARKER_SUFFIX);
    }

    /* The paths inside the table, in order and once each; the rest is logged and left. */
    private static List<String> inside(Locations.TableRoot root, Collection<String> paths, String kind) {
        Set<String> kept = new LinkedHashSet<>();
        for (String path : paths) {
            if (root.contains(path)) {
                kept.add(path);
            } else {
                LOG.warn("purge leaves {} {}: it is not inside the table location {}", kind,
                        Locations.redact(path), Locations.redact(root.location()));
            }
        }
        return new ArrayList<>(kept);
    }

    /* BulkDeletionFailureException when any path could not be deleted. */
    private static void deleteAll(FileIO io, List<String> paths) {
        if (paths.isEmpty()) {
            return;
        }
        if (io instanceof SupportsBulkOperations bulk) {
            bulk.deleteFiles(paths);
        } else {
            paths.forEach(path -> deleteOne(io, path));
        }
    }

    private static void deleteOne(FileIO io, String path) {
        try {
            io.deleteFile(path);
        } catch (RuntimeException error) {
            if (!isNotFound(error)) {
                throw error;
            }
            // Already gone: a purge sent again finds what the first one deleted.
        }
    }

    private static boolean isNotFound(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof NotFoundException) {
                return true;
            }
            if (t instanceof S3Exception s3 && s3.statusCode() == 404) {
                return true;
            }
        }
        return false;
    }
}

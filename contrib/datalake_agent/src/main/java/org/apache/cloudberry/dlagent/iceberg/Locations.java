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

/**
 * Storage locations: how one is shown in a message, which spellings of one
 * name the same place, and whether a file is inside a table.
 *
 * A location is the request's or a table file's, and either may be spelt in
 * more than one way: s3://, s3a:// and s3n:// reach the same bucket through
 * S3FileIO, and /a, file:/a and file:///a the same local file through
 * LocalFileIO.  What a location names is taken here the way those two FileIOs
 * take it, so that a check made here is about the object they would touch.
 */
final class Locations {
    private Locations() {
    }

    /** The two kinds of storage the agent reaches (ResolvingFileIO). */
    enum Family {
        S3,
        LOCAL
    }

    /**
     * What a location names: its family, its bucket ("" for a local file),
     * and its path, which starts with "/".  An S3 path is the object key as
     * S3FileIO reads it; a local one is the path LocalFileIO opens.
     */
    record Place(Family family, String authority, String path) {
    }

    /**
     * Refuses an S3 location with a '?' or a '#' in it, INVALID_ARGUMENT.
     *
     * S3FileIO reads a key only up to either, as a URI's query or fragment,
     * while a key may hold both: a location such as
     * ".../00001-x.metadata.json?v" would pass every check made on its
     * spelling, be written under one key and be read under another.  No
     * spelling of an S3 location is taken with them, then, wherever it comes
     * from -- a request, or a table's own metadata.  A local path is a path,
     * and may hold either.
     */
    static void requireNoQueryOrFragment(String location) {
        if (location == null || !isS3(location)) {
            return;
        }
        if (location.indexOf('?') >= 0 || location.indexOf('#') >= 0) {
            throw AgentException.invalidArgument("an S3 location cannot have a '?' or a '#', and \""
                    + redact(location) + "\" goes on with one: S3 reads a key only up to either,"
                    + " so the object written and the object read would differ");
        }
    }

    /* s3://, s3a:// or s3n://, in any case; false for anything else, a bare path included. */
    private static boolean isS3(String location) {
        int colon = location.indexOf(':');
        if (colon <= 0) {
            return false;
        }
        return switch (location.substring(0, colon).toLowerCase(java.util.Locale.ROOT)) {
            case "s3", "s3a", "s3n" -> true;
            default -> false;
        };
    }

    /**
     * A location as a message or a log line shows it: without the user
     * information, query and fragment of a URI, any of which may carry a
     * secret (s3://key:secret@bucket/..., ?X-Amz-Signature=...).  A path
     * without a scheme is shown as it is.
     */
    static String redact(String location) {
        if (location == null) {
            return "";
        }
        int colon = location.indexOf(':');
        if (colon <= 0 || !isScheme(location.substring(0, colon))) {
            return location;
        }
        String scheme = location.substring(0, colon + 1);
        String rest = location.substring(colon + 1);
        String authority = "";
        if (rest.startsWith("//")) {
            int end = 2;
            while (end < rest.length() && "/?#".indexOf(rest.charAt(end)) < 0) {
                end++;
            }
            String userAndHost = rest.substring(2, end);
            authority = "//" + userAndHost.substring(userAndHost.lastIndexOf('@') + 1);
            rest = rest.substring(end);
        }
        int cut = rest.length();
        for (char c : new char[] {'?', '#'}) {
            int at = rest.indexOf(c);
            if (at >= 0 && at < cut) {
                cut = at;
            }
        }
        return scheme + authority + rest.substring(0, cut);
    }

    private static boolean isScheme(String text) {
        if (text.isEmpty() || !Character.isLetter(text.charAt(0))) {
            return false;
        }
        for (int i = 1; i < text.length(); i++) {
            char c = text.charAt(i);
            if (!Character.isLetterOrDigit(c) && c != '+' && c != '-' && c != '.') {
                return false;
            }
        }
        return true;
    }

    /**
     * What a location names; INVALID_ARGUMENT for one the agent cannot
     * reach or cannot read as a location, an S3 one with a '?' or a '#'
     * included (requireNoQueryOrFragment).
     */
    static Place place(String location) {
        String scheme = ResolvingFileIO.scheme(location);
        switch (scheme) {
            case "s3", "s3a", "s3n" -> {
                requireNoQueryOrFragment(location);
                int sep = location.indexOf("://");
                if (sep < 0) {
                    throw AgentException.invalidArgument("\"" + redact(location)
                            + "\" is not an S3 location; expected s3://bucket/path");
                }
                String rest = location.substring(sep + 3);
                int slash = rest.indexOf('/');
                String bucket = slash < 0 ? rest : rest.substring(0, slash);
                String key = slash < 0 ? "" : rest.substring(slash + 1);
                if (bucket.isEmpty()) {
                    throw AgentException.invalidArgument("\"" + redact(location)
                            + "\" names no bucket; expected s3://bucket/path");
                }
                return new Place(Family.S3, bucket, "/" + key);
            }
            case "file" -> {
                return new Place(Family.LOCAL, "", LocalFileIO.file(location).getPath());
            }
            default -> throw AgentException.invalidArgument("the agent cannot reach \"" + scheme
                    + "://\" locations; it serves s3:// and file://");
        }
    }

    /**
     * One spelling for every spelling of a place: s3a:// and s3n:// as s3://,
     * a bare path as file://, and no repeated or trailing slash.  Two
     * locations that are the same place have the same canonical form; the
     * converse is not promised for S3, where t//x and t/x are two keys.
     */
    static String canonical(String location) {
        Place place = place(location);
        String path = place.path().replaceAll("/{2,}", "/");
        while (path.length() > 1 && path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        return (place.family() == Family.S3 ? "s3://" + place.authority() : "file://") + path;
    }

    /** Whether a path has a "." or ".." segment, which a check by prefix cannot see through. */
    static boolean hasDotSegment(String path) {
        for (String segment : path.split("/", -1)) {
            if (segment.equals(".") || segment.equals("..")) {
                return true;
            }
        }
        return false;
    }

    /** The root of a table: TableMetadata.location(). */
    static TableRoot root(String tableLocation) {
        return new TableRoot(tableLocation);
    }

    /**
     * A table's location, and what is inside it.
     *
     * A file is inside when it is on the same kind of storage (s3, s3a and
     * s3n are one kind; file: and a bare path are one), in the same bucket,
     * and below the location's path on a segment boundary: s3://b/t/x is in
     * s3://b/t, s3://b/t2/x is not.  A path with a "." or ".." segment is
     * never inside, whatever its prefix.  The location is the table's own,
     * TableMetadata.location(); a write.data.path or write.metadata.path
     * that points elsewhere does not widen it, so files another engine put
     * there are outside.
     */
    static final class TableRoot {
        private final String location;
        private final Place place;
        private final String prefix;

        private TableRoot(String location) {
            this.location = location;
            Place parsed;
            try {
                parsed = place(location);
            } catch (AgentException unusable) {
                parsed = null;
            }
            this.place = parsed;
            String path = parsed == null ? "" : parsed.path();
            while (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            this.prefix = path + "/";
        }

        String location() {
            return location;
        }

        boolean contains(String file) {
            if (place == null || hasDotSegment(place.path()) || file == null || file.isEmpty()) {
                return false;
            }
            Place candidate;
            try {
                candidate = place(file);
            } catch (AgentException | IllegalArgumentException unusable) {
                return false;
            }
            if (candidate.family() != place.family() || !candidate.authority().equals(place.authority())) {
                return false;
            }
            if (hasDotSegment(candidate.path()) || hasDotSegment(file)) {
                return false;
            }
            return candidate.path().startsWith(prefix) && candidate.path().length() > prefix.length();
        }
    }
}

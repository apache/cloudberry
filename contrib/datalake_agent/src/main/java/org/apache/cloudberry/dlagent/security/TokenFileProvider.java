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
package org.apache.cloudberry.dlagent.security;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The bearer tokens a TCP client may present, read from a file.
 *
 * The file holds one token per line: the current one, and optionally the
 * previous one, so tokens can be rotated without stopping either side --
 * write the new token above the old, move the clients over, then drop the old
 * line.  The file is re-read whenever its size, modification time or file key
 * (inode) changes.  It must be mode 0600: a token anyone on the host can read
 * authenticates anyone.
 */
public final class TokenFileProvider {
    private static final Set<PosixFilePermission> MODE_0600 = EnumSet.of(
            PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

    private final Path path;
    private FileTime lastModified;
    private long lastSize = -1L;
    private Object lastFileKey;
    private List<byte[]> tokens = List.of();

    /** Reads the file once, so a bad one stops the agent at startup rather than at the first call. */
    public TokenFileProvider(Path path) {
        this.path = path;
        reloadIfChanged();
    }

    /** Compares in constant time against every accepted token. */
    public boolean matches(byte[] presented) {
        List<byte[]> current = reloadIfChanged();
        boolean accepted = false;
        for (byte[] expected : current) {
            accepted |= MessageDigest.isEqual(expected, presented);
        }
        return accepted;
    }

    private synchronized List<byte[]> reloadIfChanged() {
        try {
            PosixFileAttributes attrs = Files.readAttributes(path, PosixFileAttributes.class,
                    LinkOption.NOFOLLOW_LINKS);
            if (!attrs.isRegularFile()) {
                throw new IllegalStateException("bearer token file is not a regular file: " + path);
            }
            if (!attrs.permissions().equals(MODE_0600)) {
                throw new IllegalStateException("bearer token file must have mode 0600: " + path);
            }
            FileTime modified = attrs.lastModifiedTime();
            long size = attrs.size();
            Object fileKey = attrs.fileKey();
            if (modified.equals(lastModified) && size == lastSize
                    && Objects.equals(fileKey, lastFileKey) && !tokens.isEmpty()) {
                return tokens;
            }
            List<byte[]> loaded = new ArrayList<>(2);
            for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                String value = line.trim();
                if (!value.isEmpty()) {
                    loaded.add(value.getBytes(StandardCharsets.UTF_8));
                    // A token is a secret wherever it turns up, Netty's header log included.
                    CredentialScrubber.registerProcessSecret(value);
                }
            }
            if (loaded.isEmpty() || loaded.size() > 2) {
                throw new IllegalStateException(
                        "bearer token file must hold one or two tokens, one per line: " + path);
            }
            tokens = List.copyOf(loaded);
            lastModified = modified;
            lastSize = size;
            lastFileKey = fileKey;
            return tokens;
        } catch (UnsupportedOperationException e) {
            throw new IllegalStateException(
                    "the bearer token file's mode cannot be checked on this file system: " + path, e);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read the bearer token file: " + path, e);
        }
    }
}

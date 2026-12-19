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
package org.apache.cloudberry.dlagent.grpc;

import io.grpc.netty.NettyServerBuilder;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerDomainSocketChannel;
import io.netty.channel.kqueue.KQueue;
import io.netty.channel.kqueue.KQueueEventLoopGroup;
import io.netty.channel.kqueue.KQueueServerDomainSocketChannel;
import io.netty.channel.unix.DomainSocketAddress;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.apache.cloudberry.dlagent.config.OsUser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** The one endpoint the agent listens on: a Unix socket, or TCP with TLS. */
final class NettyTransport implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(NettyTransport.class);

    private final AgentConfig config;
    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private final NettyServerBuilder builder;
    /* The Unix socket's lock; null for TCP. */
    private final SocketLock lock;

    private NettyTransport(AgentConfig config, EventLoopGroup bossGroup,
                           EventLoopGroup workerGroup, NettyServerBuilder builder, SocketLock lock) {
        this.config = config;
        this.bossGroup = bossGroup;
        this.workerGroup = workerGroup;
        this.builder = builder;
        this.lock = lock;
    }

    static NettyTransport create(AgentConfig config) throws IOException {
        if (config.transportMode() == AgentConfig.TransportMode.TCP) {
            // AgentConfig has already refused TCP without both TLS files.
            NettyServerBuilder builder = NettyServerBuilder
                    .forAddress(new InetSocketAddress(config.grpcAddress(), config.grpcPort()))
                    .useTransportSecurity(config.tlsCertChain().toFile(),
                            config.tlsPrivateKey().toFile());
            return new NettyTransport(config, null, null, builder, null);
        }

        Path socket = config.udsPath();
        Path parent = socket.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            throw new InvalidConfigException("the directory of " + AgentConfig.UDS_PATH
                    + " does not exist: " + parent);
        }
        SocketLock lock = SocketLock.acquire(socket);
        try {
            prepareSocketPath(socket);
            DomainSocketAddress address = new DomainSocketAddress(socket.toFile());
            /*
             * gRPC sets SO_KEEPALIVE on every accepted channel, and Netty warns
             * on each connection that a Unix socket has no such option.
             * Clearing it keeps that warning out of the log.
             */
            if (Epoll.isAvailable()) {
                EventLoopGroup boss = new EpollEventLoopGroup(1);
                EventLoopGroup workers = new EpollEventLoopGroup();
                return new NettyTransport(config, boss, workers, NettyServerBuilder.forAddress(address)
                        .channelType(EpollServerDomainSocketChannel.class)
                        .bossEventLoopGroup(boss)
                        .workerEventLoopGroup(workers)
                        .withChildOption(ChannelOption.SO_KEEPALIVE, null), lock);
            }
            if (KQueue.isAvailable()) {
                EventLoopGroup boss = new KQueueEventLoopGroup(1);
                EventLoopGroup workers = new KQueueEventLoopGroup();
                return new NettyTransport(config, boss, workers, NettyServerBuilder.forAddress(address)
                        .channelType(KQueueServerDomainSocketChannel.class)
                        .bossEventLoopGroup(boss)
                        .workerEventLoopGroup(workers)
                        .withChildOption(ChannelOption.SO_KEEPALIVE, null), lock);
            }
            throw new IllegalStateException(
                    "a Unix socket needs Netty's native transport: epoll on Linux or kqueue on macOS");
        } catch (IOException | RuntimeException error) {
            lock.release();
            throw error;
        }
    }

    NettyServerBuilder builder() {
        return builder;
    }

    /*
     * Applied once the socket exists.  Between bind and this there is a short
     * window in which the socket has the umask's mode; on a multi-user host,
     * place the socket in a private owner-only directory so another user
     * cannot connect during that window or hijack the path while stopped.
     */
    void applySocketPermissions() throws IOException {
        if (config.transportMode() == AgentConfig.TransportMode.UDS) {
            Files.setPosixFilePermissions(config.udsPath(),
                    PosixFilePermissions.fromString(config.udsPermissions()));
        }
    }

    /* Compared by uid: a uid with no passwd entry has no name to compare (see OsUser). */
    private static void requireOwnedByAgent(Path path, String refusal) throws IOException {
        int owner = (Integer) Files.getAttribute(path, "unix:uid", LinkOption.NOFOLLOW_LINKS);
        if (owner != OsUser.uid()) {
            throw new IllegalStateException(refusal + " owned by uid " + owner
                    + " (the agent runs as uid " + OsUser.uid() + "): " + path);
        }
    }

    /*
     * A stale socket left by an agent that died, one that refuses a
     * connection, is removed, so a restart needs no cleanup by hand.  A socket
     * still answering, one that cannot be probed, a path owned by another
     * user, or any non-socket entry (regular file, directory, FIFO, device) is
     * refused without touching it.  The caller holds the path's lock, so a
     * socket found here is not one another agent has just bound.
     */
    private static void prepareSocketPath(Path path) throws IOException {
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        requireOwnedByAgent(path, "refusing to use or replace socket path");
        BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class,
                LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isOther() || !isUnixSocket(path)) {
            throw new IllegalStateException("refusing to replace something that is not a socket: " + path);
        }
        /*
         * A ConnectException, which is how Java reports a refused connection,
         * is taken to mean that nothing listens.  Any other failure, such as
         * no permission to connect, says nothing either way, so the socket is
         * left alone and the agent does not start.
         */
        try (SocketChannel probe = SocketChannel.open(StandardProtocolFamily.UNIX)) {
            probe.connect(UnixDomainSocketAddress.of(path));
            throw new IllegalStateException("another process is already listening on " + path);
        } catch (ConnectException stale) {
            Files.delete(path);
        } catch (IOException unknown) {
            throw new IllegalStateException("cannot tell whether another process is listening on "
                    + path + ": " + unknown.getMessage(), unknown);
        }
    }

    /* POSIX S_IFMT (0170000) == S_IFSOCK (0140000), distinguishing sockets from FIFOs/devices. */
    private static boolean isUnixSocket(Path path) throws IOException {
        Object mode = Files.getAttribute(path, "unix:mode", LinkOption.NOFOLLOW_LINKS);
        return mode instanceof Integer bits && (bits & 0170000) == 0140000;
    }

    @Override
    public void close() {
        /*
         * The gRPC server has terminated by now, so nothing is left to drain:
         * no quiet period, which would otherwise hold every shutdown for two
         * seconds per group.
         */
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        /*
         * The socket is removed by name, here and by Netty when the server
         * channel closes.  That cannot remove another agent's socket, because
         * only the holder of the path's lock binds the path, and the lock is
         * released only once the socket is gone, so the next agent cannot bind
         * before the removal.
         */
        if (lock != null) {
            try {
                Files.deleteIfExists(config.udsPath());
            } catch (IOException e) {
                LOG.warn("could not remove the socket {}: {}; the next start removes it",
                        config.udsPath(), e.toString());
            } finally {
                lock.release();
            }
        }
    }

    /*
     * An exclusive lock on <socket>.lock, the idea of PostgreSQL's
     * .s.PGSQL.<port>.lock with the operating system's lock in place of a pid.
     * It is taken before the socket path is checked and held until the socket
     * is removed at stop, so one agent at a time owns the path: two started at
     * the same moment cannot both bind it, and the stale-socket check cannot
     * delete a socket another agent has just bound.  An agent that finds the
     * lock held is refused without touching the socket.
     *
     * The lock file stays when the agent stops.  Deleting it would let one
     * agent lock the old file while another creates and locks a new one.
     */
    private static final class SocketLock {
        /*
         * The lock files this JVM holds, by real path.  A second agent in one
         * JVM, which only tests run, must not even open a file the first one
         * has locked: a process loses all its locks on a file when it closes
         * any descriptor for it, so opening and closing the file again would
         * free the first one's lock.
         */
        private static final Set<Path> HELD = ConcurrentHashMap.newKeySet();

        private final Path key;
        private final FileChannel channel;
        private boolean released;

        private SocketLock(Path key, FileChannel channel) {
            this.key = key;
            this.channel = channel;
        }

        static SocketLock acquire(Path socket) throws IOException {
            Path path = socket.resolveSibling(socket.getFileName() + ".lock");
            Path key = path.getParent().toRealPath().resolve(path.getFileName());
            if (!HELD.add(key)) {
                throw held(socket, path);
            }
            try {
                if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
                    requireUsable(path);
                }
                FileChannel channel = FileChannel.open(path,
                        Set.of(StandardOpenOption.READ, StandardOpenOption.WRITE,
                                StandardOpenOption.CREATE, LinkOption.NOFOLLOW_LINKS),
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                FileLock lock;
                try {
                    lock = channel.tryLock();
                } catch (OverlappingFileLockException heldInThisJvm) {
                    // Locked through a channel of this JVM that HELD does not know: held all the same.
                    lock = null;
                }
                if (lock == null) {
                    channel.close();
                    throw held(socket, path);
                }
                return new SocketLock(key, channel);
            } catch (IOException | RuntimeException error) {
                HELD.remove(key);
                throw error;
            }
        }

        /* As for the socket: another user's file, or anything but a regular file, is refused. */
        private static void requireUsable(Path path) throws IOException {
            requireOwnedByAgent(path, "refusing to use a socket lock file");
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalStateException(
                        "refusing to use something that is not a regular file as the socket's lock: " + path);
            }
        }

        private static IllegalStateException held(Path socket, Path path) {
            return new IllegalStateException("another agent is using " + socket + ": it holds " + path);
        }

        /* Closing the channel releases the lock; the file stays. */
        synchronized void release() {
            if (released) {
                return;
            }
            released = true;
            try {
                channel.close();
            } catch (IOException e) {
                LOG.warn("could not close the socket lock file {}: {}; the lock goes with the process",
                        key, e.toString());
            } finally {
                HELD.remove(key);
            }
        }
    }
}

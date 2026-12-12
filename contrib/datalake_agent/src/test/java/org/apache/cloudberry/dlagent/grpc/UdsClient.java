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

import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollDomainSocketChannel;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.kqueue.KQueue;
import io.netty.channel.kqueue.KQueueDomainSocketChannel;
import io.netty.channel.kqueue.KQueueEventLoopGroup;
import io.netty.channel.unix.DomainSocketAddress;

import java.nio.file.Path;

/** A gRPC client channel over a Unix socket, as datalake_fdw connects. */
public final class UdsClient implements AutoCloseable {
    private final EventLoopGroup group;
    public final ManagedChannel channel;

    private UdsClient(EventLoopGroup group, ManagedChannel channel) {
        this.group = group;
        this.channel = channel;
    }

    public static UdsClient connect(Path socket) {
        DomainSocketAddress address = new DomainSocketAddress(socket.toFile());
        if (Epoll.isAvailable()) {
            EventLoopGroup group = new EpollEventLoopGroup(1);
            return new UdsClient(group, NettyChannelBuilder.forAddress(address)
                    .channelType(EpollDomainSocketChannel.class)
                    .eventLoopGroup(group).usePlaintext().build());
        }
        if (KQueue.isAvailable()) {
            EventLoopGroup group = new KQueueEventLoopGroup(1);
            return new UdsClient(group, NettyChannelBuilder.forAddress(address)
                    .channelType(KQueueDomainSocketChannel.class)
                    .eventLoopGroup(group).usePlaintext().build());
        }
        throw new IllegalStateException("no native Unix socket transport on this platform");
    }

    @Override
    public void close() {
        channel.shutdownNow();
        group.shutdownGracefully().syncUninterruptibly();
    }
}

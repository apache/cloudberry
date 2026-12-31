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

import com.google.inject.AbstractModule;
import com.google.inject.Scopes;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.grpc.service.CatalogManagementGrpcService;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.cloudberry.dlagent.iceberg.FileIOCache;
import org.apache.cloudberry.dlagent.iceberg.IcebergTables;
import org.apache.cloudberry.dlagent.iceberg.OperationClaims;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;

/**
 * The business object graph.  Main builds it before the server listens, so
 * a service that cannot be built stops the agent before it binds anything.
 */
public final class AgentModule extends AbstractModule {
    private final AgentConfig config;
    private final VersionInfo versionInfo;

    public AgentModule(AgentConfig config, VersionInfo versionInfo) {
        this.config = config;
        this.versionInfo = versionInfo;
    }

    @Override
    protected void configure() {
        bind(AgentConfig.class).toInstance(config);
        bind(VersionInfo.class).toInstance(versionInfo);
        bind(RequestOptionMapper.class).in(Scopes.SINGLETON);
        bind(FileIOCache.class).toInstance(new FileIOCache());
        bind(OperationClaims.class).toInstance(new OperationClaims());
        bind(IcebergTables.class).in(Scopes.SINGLETON);
        bind(IcebergCatalogGrpcService.class).in(Scopes.SINGLETON);
        bind(CatalogManagementGrpcService.class).in(Scopes.SINGLETON);
    }
}

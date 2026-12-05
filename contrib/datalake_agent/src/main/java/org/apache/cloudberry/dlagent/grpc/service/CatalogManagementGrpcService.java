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
package org.apache.cloudberry.dlagent.grpc.service;

import io.grpc.stub.StreamObserver;
import org.apache.cloudberry.dlagent.proto.CatalogManagementServiceGrpc;
import org.apache.cloudberry.dlagent.proto.CreateCatalogRequest;
import org.apache.cloudberry.dlagent.proto.CreateCatalogResponse;
import org.apache.cloudberry.dlagent.proto.CreateNamespaceRequest;
import org.apache.cloudberry.dlagent.proto.CreateNamespaceResponse;
import org.apache.cloudberry.dlagent.proto.ListCatalogsRequest;
import org.apache.cloudberry.dlagent.proto.ListCatalogsResponse;
import org.apache.cloudberry.dlagent.proto.ListNamespacesRequest;
import org.apache.cloudberry.dlagent.proto.ListNamespacesResponse;

import javax.inject.Inject;

/**
 * CatalogManagementService: creating and listing catalogs and namespaces.
 *
 * Administration, not part of any table operation, so the agent serves it
 * only when dlagent.services.catalog-management-enabled is set; otherwise
 * the service is not registered at all.  Nothing is implemented yet.
 */
public final class CatalogManagementGrpcService
        extends CatalogManagementServiceGrpc.CatalogManagementServiceImplBase {

    @Inject
    public CatalogManagementGrpcService() {
    }

    @Override
    public void createCatalog(CreateCatalogRequest request,
                              StreamObserver<CreateCatalogResponse> observer) {
        throw Unimplemented.status(CatalogManagementServiceGrpc.getCreateCatalogMethod());
    }

    @Override
    public void listCatalogs(ListCatalogsRequest request,
                             StreamObserver<ListCatalogsResponse> observer) {
        throw Unimplemented.status(CatalogManagementServiceGrpc.getListCatalogsMethod());
    }

    @Override
    public void createNamespace(CreateNamespaceRequest request,
                                StreamObserver<CreateNamespaceResponse> observer) {
        throw Unimplemented.status(CatalogManagementServiceGrpc.getCreateNamespaceMethod());
    }

    @Override
    public void listNamespaces(ListNamespacesRequest request,
                               StreamObserver<ListNamespacesResponse> observer) {
        throw Unimplemented.status(CatalogManagementServiceGrpc.getListNamespacesMethod());
    }
}

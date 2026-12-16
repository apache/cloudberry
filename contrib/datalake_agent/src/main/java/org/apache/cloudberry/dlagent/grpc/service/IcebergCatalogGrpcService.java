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
import org.apache.cloudberry.dlagent.proto.AppendRequest;
import org.apache.cloudberry.dlagent.proto.AppendResponse;
import org.apache.cloudberry.dlagent.proto.CommitAppendRequest;
import org.apache.cloudberry.dlagent.proto.CommitAppendResponse;
import org.apache.cloudberry.dlagent.proto.CommitFileGroupsRequest;
import org.apache.cloudberry.dlagent.proto.CommitUpdateRequest;
import org.apache.cloudberry.dlagent.proto.CommitUpdateResponse;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableResponse;
import org.apache.cloudberry.dlagent.proto.DropTableRequest;
import org.apache.cloudberry.dlagent.proto.DropTableResponse;
import org.apache.cloudberry.dlagent.proto.FileGroup;
import org.apache.cloudberry.dlagent.proto.FileGroupCommitResult;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.cloudberry.dlagent.proto.GetFragmentRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsResponse;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.LoadTableRequest;
import org.apache.cloudberry.dlagent.proto.LoadTableResponse;
import org.apache.cloudberry.dlagent.proto.PlanFileGroupsRequest;
import org.apache.cloudberry.dlagent.proto.TableExistsRequest;
import org.apache.cloudberry.dlagent.proto.TableExistsResponse;
import org.apache.cloudberry.dlagent.proto.UpdateRequest;
import org.apache.cloudberry.dlagent.proto.UpdateResponse;

import javax.inject.Inject;

/**
 * IcebergCatalogService: one RPC per IcebergMetaEngine entry.
 *
 * None is implemented yet; each answers UNIMPLEMENTED naming itself, the way
 * the stub engine on the C side answers DL_ERR_NOT_SUPPORTED, so a client
 * built against the whole contract fails with a clear error rather than a
 * hang or a wrong answer.  The Iceberg operations fill these in one by one.
 */
public final class IcebergCatalogGrpcService
        extends IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase {

    @Inject
    public IcebergCatalogGrpcService() {
    }

    @Override
    public void createTable(CreateTableRequest request, StreamObserver<CreateTableResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getCreateTableMethod(), observer);
    }

    @Override
    public void loadTable(LoadTableRequest request, StreamObserver<LoadTableResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getLoadTableMethod(), observer);
    }

    @Override
    public void tableExists(TableExistsRequest request, StreamObserver<TableExistsResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getTableExistsMethod(), observer);
    }

    @Override
    public void dropTable(DropTableRequest request, StreamObserver<DropTableResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getDropTableMethod(), observer);
    }

    @Override
    public void getStatistics(GetStatisticsRequest request,
                              StreamObserver<GetStatisticsResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getGetStatisticsMethod(), observer);
    }

    @Override
    public void append(AppendRequest request, StreamObserver<AppendResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getAppendMethod(), observer);
    }

    @Override
    public void update(UpdateRequest request, StreamObserver<UpdateResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getUpdateMethod(), observer);
    }

    @Override
    public void commitAppend(CommitAppendRequest request,
                             StreamObserver<CommitAppendResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getCommitAppendMethod(), observer);
    }

    @Override
    public void commitUpdate(CommitUpdateRequest request,
                             StreamObserver<CommitUpdateResponse> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getCommitUpdateMethod(), observer);
    }

    @Override
    public void getFragment(GetFragmentRequest request, StreamObserver<FragmentBatch> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getGetFragmentMethod(), observer);
    }

    @Override
    public void planFileGroups(PlanFileGroupsRequest request, StreamObserver<FileGroup> observer) {
        Unimplemented.answer(IcebergCatalogServiceGrpc.getPlanFileGroupsMethod(), observer);
    }

    @Override
    public StreamObserver<CommitFileGroupsRequest> commitFileGroups(
            StreamObserver<FileGroupCommitResult> observer) {
        return Unimplemented.answerStream(IcebergCatalogServiceGrpc.getCommitFileGroupsMethod(), observer);
    }
}

/*-------------------------------------------------------------------------
 *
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
 *
 * fake_agent.cpp
 *	  A stand-in for the datalake agent, for the agent engine's tests.
 *
 * TEST ONLY.  It is never installed and holds nothing it does not lose on
 * exit.  It speaks the same contract as the real agent -- the version
 * metadata, ErrorDetail inside google.rpc.Status, the health service -- and
 * keeps the table lifecycle in memory, so the conformance suite has something
 * to run against before the real agent can carry it.  What the real agent
 * cannot be made to do on demand, it does on request: a table named "slow"
 * never answers, a table whose name starts with "fail_" fails in the way the
 * rest of the name says, and the command line can make it a version the
 * client must refuse, a server that refuses the client, one that answers
 * every business call UNIMPLEMENTED the way the agent does before its
 * operations land, or one that is still starting: its first health checks
 * answer NOT_SERVING, or its first business calls are refused the way the
 * agent's readiness gate refuses them.  A scan it plans is one data file;
 * the table's name can ask for a batch that breaks a rule of fragment.proto
 * instead (see GetFragment).
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/test/fake_agent/fake_agent.cpp
 *
 *-------------------------------------------------------------------------
 */

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <grpcpp/grpcpp.h>

#include "health.grpc.pb.h"
#include "iceberg_catalog.grpc.pb.h"

namespace
{

namespace v1 = cloudberry::datalake::v1;
namespace health = grpc::health::v1;

struct Options
{
	std::string socket;
	std::string tcp;
	std::string tls_cert;
	std::string tls_key;
	std::string token_file;
	std::string server_version = "1.0.0";
	std::string min_client_version = "1.0.0";
	bool		refuse_client = false;
	bool		unimplemented = false;
	bool		health_versions = true;
	bool		serving = true;
	int			not_serving_checks = 0;
	int			not_ready_calls = 0;
};

Options options;

/* How many more health checks, and business calls, find the agent starting. */
std::atomic<int> not_serving_left{0};
std::atomic<int> not_ready_left{0};

std::string
read_file(const std::string &path)
{
	std::ifstream file(path, std::ios::binary);
	std::stringstream text;

	text << file.rdbuf();
	return text.str();
}

/* A google.rpc.Status holding one ErrorDetail, serialized by hand. */
grpc::Status
failure(grpc::StatusCode code, const std::string &message,
		v1::BusinessErrorCode business, const std::string &type,
		const std::map<std::string, std::string> &labels = {})
{
	v1::ErrorDetail detail;
	std::string any;
	std::string status;

	detail.set_code(std::to_string(static_cast<int>(code)));
	detail.set_type(type);
	detail.set_message(message);
	detail.set_correlation_id("fake-correlation-1");
	detail.set_business_code(business);
	for (const auto &label : labels)
		(*detail.mutable_labels())[label.first] = label.second;

	{
		google::protobuf::io::StringOutputStream stream(&any);
		google::protobuf::io::CodedOutputStream out(&stream);
		std::string type_url = "type.googleapis.com/cloudberry.datalake.v1.ErrorDetail";
		std::string value = detail.SerializeAsString();

		out.WriteTag((1 << 3) | 2);
		out.WriteVarint32(type_url.size());
		out.WriteString(type_url);
		out.WriteTag((2 << 3) | 2);
		out.WriteVarint32(value.size());
		out.WriteString(value);
	}
	{
		google::protobuf::io::StringOutputStream stream(&status);
		google::protobuf::io::CodedOutputStream out(&stream);

		out.WriteTag((1 << 3) | 0);
		out.WriteVarint32(static_cast<uint32_t>(code));
		out.WriteTag((2 << 3) | 2);
		out.WriteVarint32(message.size());
		out.WriteString(message);
		out.WriteTag((3 << 3) | 2);
		out.WriteVarint32(any.size());
		out.WriteString(any);
	}
	return grpc::Status(code, message, status);
}

void
add_versions(grpc::ServerContext *context)
{
	context->AddInitialMetadata("x-cloudberry-server-version", options.server_version);
	context->AddInitialMetadata("x-cloudberry-min-client-version",
								options.min_client_version);
}

template <typename Response>
void
fill_header(Response *response)
{
	response->mutable_response_header()->set_server_version(options.server_version);
	response->mutable_response_header()->set_min_client_version(options.min_client_version);
}

/*
 * What every business call checks before doing anything: the bearer token on
 * TCP, the client's version, and the modes that refuse everything.
 */
grpc::Status
admit(grpc::ServerContext *context)
{
	const auto &metadata = context->client_metadata();

	add_versions(context);

	if (!options.token_file.empty())
	{
		std::string token = read_file(options.token_file);
		auto		found = metadata.find("authorization");

		while (!token.empty() && (token.back() == '\n' || token.back() == '\r'))
			token.pop_back();
		if (found == metadata.end() ||
			std::string(found->second.data(), found->second.size()) != "Bearer " + token)
			return failure(grpc::StatusCode::UNAUTHENTICATED,
						   "the bearer token was not accepted",
						   v1::BUSINESS_ERROR_UNAUTHENTICATED, "AuthenticationException");
	}

	/* The agent's readiness gate: no ErrorDetail, the call did not run. */
	if (not_ready_left.fetch_sub(1) > 0)
		return grpc::Status(grpc::StatusCode::UNAVAILABLE, "dlagent is not ready");

	auto		version = metadata.find("x-cloudberry-client-version");

	if (version == metadata.end())
		return failure(grpc::StatusCode::FAILED_PRECONDITION,
					   "no x-cloudberry-client-version", v1::BUSINESS_ERROR_UNSPECIFIED,
					   "VersionMismatch");
	if (options.refuse_client)
		return failure(grpc::StatusCode::FAILED_PRECONDITION,
					   "client version is older than the minimum this agent accepts",
					   v1::BUSINESS_ERROR_UNSPECIFIED, "VersionMismatch",
					   {{"client_version", std::string(version->second.data(),
													   version->second.size())},
						{"server_version", options.server_version},
						{"min_client_version", options.min_client_version}});
	if (options.unimplemented)
		return failure(grpc::StatusCode::UNIMPLEMENTED,
					   "this agent does not carry the operation yet",
					   v1::BUSINESS_ERROR_UNSPECIFIED, "UnsupportedOperationException");
	return grpc::Status::OK;
}

/* The failures a table name asks for. */
bool
special(grpc::ServerContext *context, const v1::TableIdentifier &table,
		grpc::Status *status)
{
	const std::string &name = table.name();

	if (name == "slow")
	{
		auto		until = std::chrono::steady_clock::now() + std::chrono::seconds(60);

		while (!context->IsCancelled() && std::chrono::steady_clock::now() < until)
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		std::fprintf(stderr, "fake_agent: slow call ended, %s\n",
					 context->IsCancelled() ? "cancelled by the client" : "timed out");
		*status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "slow call gave up");
		return true;
	}
	if (name == "fail_detail")
		*status = failure(grpc::StatusCode::INTERNAL, "the catalog said no",
						  v1::BUSINESS_ERROR_INTERNAL, "CatalogException");
	else if (name == "fail_conflict")
		*status = failure(grpc::StatusCode::ABORTED,
						  "the table changed since it was read",
						  v1::BUSINESS_ERROR_CONFLICT, "CommitFailedException");
	else if (name == "fail_denied")
		*status = failure(grpc::StatusCode::PERMISSION_DENIED,
						  "the catalog refused these credentials",
						  v1::BUSINESS_ERROR_PERMISSION_DENIED, "ForbiddenException");
	else if (name == "fail_plain")
		*status = grpc::Status(grpc::StatusCode::INTERNAL, "a failure with no detail");
	else
		return false;
	return true;
}

struct Table
{
	std::string uuid;
	std::string location;
};

class Catalog final : public v1::IcebergCatalogService::Service
{
public:
	grpc::Status CreateTable(grpc::ServerContext *context,
							 const v1::CreateTableRequest *request,
							 v1::CreateTableResponse *response) override
	{
		grpc::Status status = admit(context);

		if (!status.ok() || special(context, request->table(), &status))
			return status;

		std::lock_guard<std::mutex> guard(mutex_);
		std::string key = Key(request->table());

		if (tables_.count(key) > 0)
			return failure(grpc::StatusCode::ALREADY_EXISTS, "table exists: " + key,
						   v1::BUSINESS_ERROR_ALREADY_EXISTS, "AlreadyExistsException");

		Table		table;

		table.uuid = "00000000-0000-0000-0000-" + std::to_string(100000000000 + ++next_);
		table.location = "file:///fake/" + key + "/metadata/00000.metadata.json";
		tables_[key] = table;
		*response->mutable_table() = request->table();
		response->set_table_uuid(table.uuid);
		response->set_metadata_location(table.location);
		fill_header(response);
		return grpc::Status::OK;
	}

	grpc::Status LoadTable(grpc::ServerContext *context,
						   const v1::LoadTableRequest *request,
						   v1::LoadTableResponse *response) override
	{
		grpc::Status status = admit(context);

		if (!status.ok() || special(context, request->table(), &status))
			return status;

		std::lock_guard<std::mutex> guard(mutex_);
		auto		found = tables_.find(Key(request->table()));

		if (found == tables_.end())
			return failure(grpc::StatusCode::NOT_FOUND,
						   "table does not exist: " + Key(request->table()),
						   v1::BUSINESS_ERROR_NOT_FOUND, "NoSuchTableException");
		*response->mutable_table() = request->table();
		response->set_table_uuid(found->second.uuid);
		response->set_metadata_location(found->second.location);
		fill_header(response);
		return grpc::Status::OK;
	}

	grpc::Status TableExists(grpc::ServerContext *context,
							 const v1::TableExistsRequest *request,
							 v1::TableExistsResponse *response) override
	{
		grpc::Status status = admit(context);

		if (!status.ok() || special(context, request->table(), &status))
			return status;

		std::lock_guard<std::mutex> guard(mutex_);

		response->set_exists(tables_.count(Key(request->table())) > 0);
		fill_header(response);
		return grpc::Status::OK;
	}

	grpc::Status DropTable(grpc::ServerContext *context,
						   const v1::DropTableRequest *request,
						   v1::DropTableResponse *response) override
	{
		grpc::Status status = admit(context);

		if (!status.ok() || special(context, request->table(), &status))
			return status;

		std::lock_guard<std::mutex> guard(mutex_);
		auto		found = tables_.find(Key(request->table()));

		if (found == tables_.end())
			return failure(grpc::StatusCode::NOT_FOUND,
						   "table does not exist: " + Key(request->table()),
						   v1::BUSINESS_ERROR_NOT_FOUND, "NoSuchTableException");
		if (request->expected_table_uuid() != found->second.uuid)
			return failure(grpc::StatusCode::FAILED_PRECONDITION,
						   "expected_table_uuid does not match the table",
						   v1::BUSINESS_ERROR_CONFLICT, "TableIdentityMismatch");
		tables_.erase(found);
		response->set_dropped(true);
		fill_header(response);
		return grpc::Status::OK;
	}

	/*
	 * One batch with one data file, whatever the version.  A table named
	 * "plan_contract_2" gets it in a contract version the client does not
	 * read, and "plan_repeated_delete" with one delete file named twice for
	 * the data file.
	 */
	grpc::Status GetFragment(grpc::ServerContext *context,
							 const v1::GetFragmentRequest *request,
							 grpc::ServerWriter<v1::FragmentBatch> *writer) override
	{
		grpc::Status status = admit(context);

		if (!status.ok() || special(context, request->table(), &status))
			return status;

		const std::string &name = request->table().name();
		v1::FragmentBatch batch;
		v1::Fragment *fragment = batch.add_fragments();

		batch.set_contract_version(name == "plan_contract_2" ? 2 : 1);
		fragment->set_data_file_path("file:///fake/" + name + "/data/00000.parquet");
		fragment->set_file_size(1000);
		fragment->set_record_count(10);
		fragment->set_format(v1::FILE_FORMAT_PARQUET);
		if (name == "plan_repeated_delete")
		{
			v1::DeleteFileRef *deletes = batch.add_delete_pool();

			deletes->set_path("file:///fake/" + name + "/data/00000-deletes.parquet");
			deletes->set_record_count(1);
			deletes->set_content(v1::FILE_CONTENT_POSITION_DELETES);
			deletes->set_format(v1::FILE_FORMAT_PARQUET);
			fragment->add_delete_indexes(0);
			fragment->add_delete_indexes(0);
		}
		fill_header(&batch);
		writer->Write(batch);
		return grpc::Status::OK;
	}

private:
	static std::string Key(const v1::TableIdentifier &table)
	{
		std::string key = table.prefix();

		for (const auto &part : table.namespace_())
			key += "/" + part;
		return key + "/" + table.name();
	}

	std::mutex	mutex_;
	std::map<std::string, Table> tables_;
	long		next_ = 0;
};

class Health final : public health::Health::Service
{
public:
	grpc::Status Check(grpc::ServerContext *context,
					   const health::HealthCheckRequest *request,
					   health::HealthCheckResponse *response) override
	{
		if (options.health_versions)
			add_versions(context);
		bool		starting = not_serving_left.fetch_sub(1) > 0;

		response->set_status(options.serving && !starting ?
							 health::HealthCheckResponse::SERVING :
							 health::HealthCheckResponse::NOT_SERVING);
		return grpc::Status::OK;
	}
};

void
usage()
{
	std::fprintf(stderr,
				 "usage: fake_agent (--socket=PATH | --tcp=HOST:PORT --tls-cert=PEM "
				 "--tls-key=PEM --token-file=FILE)\n"
				 "                  [--server-version=V] [--min-client-version=V]\n"
				 "                  [--refuse-client] [--unimplemented]\n"
				 "                  [--no-health-versions] [--not-serving]\n"
				 "                  [--not-serving-checks=N] [--not-ready-calls=N]\n");
	std::exit(2);
}

}							/* namespace */

int
main(int argc, char **argv)
{
	for (int i = 1; i < argc; i++)
	{
		std::string arg = argv[i];
		auto		value = [&arg](const char *name, std::string *out) {
			std::string prefix = std::string(name) + "=";

			if (arg.compare(0, prefix.size(), prefix) != 0)
				return false;
			*out = arg.substr(prefix.size());
			return true;
		};

		if (value("--socket", &options.socket) || value("--tcp", &options.tcp) ||
			value("--tls-cert", &options.tls_cert) ||
			value("--tls-key", &options.tls_key) ||
			value("--token-file", &options.token_file) ||
			value("--server-version", &options.server_version) ||
			value("--min-client-version", &options.min_client_version))
			continue;

		std::string count;

		if (value("--not-serving-checks", &count))
			options.not_serving_checks = std::atoi(count.c_str());
		else if (value("--not-ready-calls", &count))
			options.not_ready_calls = std::atoi(count.c_str());
		else if (arg == "--refuse-client")
			options.refuse_client = true;
		else if (arg == "--unimplemented")
			options.unimplemented = true;
		else if (arg == "--no-health-versions")
			options.health_versions = false;
		else if (arg == "--not-serving")
			options.serving = false;
		else
			usage();
	}
	if (options.socket.empty() == options.tcp.empty())
		usage();
	not_serving_left = options.not_serving_checks;
	not_ready_left = options.not_ready_calls;

	Catalog		catalog;
	Health		health_service;
	grpc::ServerBuilder builder;
	std::string address;
	std::shared_ptr<grpc::ServerCredentials> credentials;

	if (!options.socket.empty())
	{
		unlink(options.socket.c_str());
		address = "unix:" + options.socket;
		credentials = grpc::InsecureServerCredentials();
	}
	else
	{
		grpc::SslServerCredentialsOptions ssl;

		if (options.tls_cert.empty() || options.tls_key.empty() ||
			options.token_file.empty())
			usage();
		ssl.pem_key_cert_pairs.push_back({read_file(options.tls_key),
										  read_file(options.tls_cert)});
		address = options.tcp;
		credentials = grpc::SslServerCredentials(ssl);
	}

	builder.AddListeningPort(address, credentials);
	builder.RegisterService(&catalog);
	builder.RegisterService(&health_service);

	std::unique_ptr<grpc::Server> server = builder.BuildAndStart();

	if (server == nullptr)
	{
		std::fprintf(stderr, "fake_agent: could not listen on %s\n", address.c_str());
		return 1;
	}
	std::fprintf(stderr, "fake_agent: listening on %s\n", address.c_str());
	server->Wait();
	return 0;
}

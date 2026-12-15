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
 * agent_rpc.cpp
 *	  The gRPC client behind the agent engine.
 *
 * Every RPC is driven from the backend's own thread through a completion
 * queue, a short poll at a time, so that between polls the call can notice a
 * cancel and give up.  The wire contract this follows -- the version handshake,
 * how errors are carried, which RPC serves which vtable entry -- is
 * contrib/datalake_agent/proto/README.md.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_agent/agent_rpc.cpp
 *
 *-------------------------------------------------------------------------
 */

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <new>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <google/protobuf/wire_format_lite.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/grpcpp.h>

#include "iceberg_catalog.grpc.pb.h"

#include "meta/engine_agent/agent_rpc.h"
#include "meta/engine_stub/stub_location.h"

namespace
{

namespace v1 = cloudberry::datalake::v1;

using Clock = std::chrono::steady_clock;

/*
 * The contract version this client speaks, and the oldest agent it was
 * written against.  They move together with the proto files.
 */
constexpr const char *kClientVersion = "1.0.0";
constexpr const char *kOldestServerVersion = "1.0.0";

/*
 * The layout of fragment.proto's FragmentBatch this client reads, which every
 * batch names in its contract_version.  It moves with fragment.proto, as the
 * agent's FragmentPlan.CONTRACT_VERSION does.
 */
constexpr uint32_t kFragmentContractVersion = 1;

constexpr const char *kClientVersionKey = "x-cloudberry-client-version";
constexpr const char *kServerVersionKey = "x-cloudberry-server-version";
constexpr const char *kMinClientVersionKey = "x-cloudberry-min-client-version";

constexpr const char *kHealthMethod = "/grpc.health.v1.Health/Check";
/* The contract's own name for it, from the generated code. */
constexpr const char *kCatalogService = v1::IcebergCatalogService::service_full_name();

/*
 * How often a call in flight looks up from the completion queue to check for
 * a cancel.  Short enough that a cancel is felt at once, long enough that a
 * call costs nothing measurable in wakeups.
 */
constexpr int kPollMs = 20;

/*
 * The deadline is set on the call, and gRPC enforces it.  This is only the
 * backstop for a call gRPC failed to end: past it, the call is cancelled
 * from here.
 */
constexpr int kDeadlineGraceMs = 1000;

/*
 * Until it is ready, the agent's readiness gate answers a business call it
 * has not run with UNAVAILABLE and exactly this description
 * (AgentServer.NOT_READY_DESCRIPTION in contrib/datalake_agent; change both
 * or neither), and its health service answers NOT_SERVING.  Either is tried
 * again every kNotReadyRetryMs within the RPC's one deadline, so that a query
 * issued while the agent is starting waits for it rather than fails; neither
 * answer means the call ran, so trying again is safe.  Any other UNAVAILABLE
 * may have run, and is never replayed.
 */
constexpr const char *kNotReadyDescription = "dlagent is not ready";
constexpr int kNotReadyRetryMs = 200;

/* grpc.health.v1.HealthCheckResponse.ServingStatus */
constexpr uint32_t kServing = 1;
constexpr uint32_t kNotServing = 2;

/*
 * A backend caches one channel per (endpoint, CA file) pair until Forget()
 * drops it after UNAVAILABLE -- other than the not-ready refusal, which comes
 * from an agent that was reached; a backend is single-threaded, so no lock is
 * needed.
 */
struct AgentChannel
{
	std::shared_ptr<grpc::Channel> channel;
	bool		handshaken = false;
};

std::map<std::string, std::shared_ptr<AgentChannel>> channels;

/*
 * gRPC runs threads of its own, and a thread inherits its creator's signal
 * mask.  PostgreSQL's signal handlers assume they run on the backend's
 * thread -- they set its flags and its latch -- and a process-directed signal
 * may be delivered to any thread that does not block it.  So every gRPC
 * operation happens with the signals blocked: every thread gRPC starts from
 * here, or from a thread of its own, blocks them for good, and the backend's
 * thread is the only one they can reach.
 *
 * Blocked is not lost.  A signal that arrives meanwhile waits, and Deliver()
 * opens the mask for an instant between polls so that its handler runs, here,
 * and the cancel check that follows sees what it set.  The synchronous
 * signals stay open: blocking a fault would turn a crash into a hang.
 */
class SignalBlock
{
public:
	SignalBlock()
	{
		sigfillset(&blocked_);
		sigdelset(&blocked_, SIGSEGV);
		sigdelset(&blocked_, SIGBUS);
		sigdelset(&blocked_, SIGFPE);
		sigdelset(&blocked_, SIGILL);
		sigdelset(&blocked_, SIGABRT);
		pthread_sigmask(SIG_BLOCK, &blocked_, &saved_);
	}

	~SignalBlock()
	{
		pthread_sigmask(SIG_SETMASK, &saved_, nullptr);
	}

	void Deliver()
	{
		pthread_sigmask(SIG_SETMASK, &saved_, nullptr);
		pthread_sigmask(SIG_BLOCK, &blocked_, nullptr);
	}

	SignalBlock(const SignalBlock &) = delete;
	SignalBlock &operator=(const SignalBlock &) = delete;

private:
	sigset_t	blocked_;
	sigset_t	saved_;
};

struct Version
{
	int			major = 0;
	int			minor = 0;
	int			patch = 0;
};

/* MAJOR.MINOR.PATCH, each part digits only; PATCH may be left out. */
bool
parse_version(const std::string &text, Version *out)
{
	int			parts[3] = {0, 0, 0};
	int			n = 0;
	size_t		i = 0;

	while (n < 3)
	{
		size_t		start = i;
		long		value = 0;

		while (i < text.size() && text[i] >= '0' && text[i] <= '9')
		{
			value = value * 10 + (text[i] - '0');
			if (value > 1000000)
				return false;
			i++;
		}
		if (i == start)
			return false;
		parts[n++] = static_cast<int>(value);
		if (i == text.size())
			break;
		if (text[i] != '.')
			return false;
		i++;
	}
	if (i != text.size() || n < 2)
		return false;
	out->major = parts[0];
	out->minor = parts[1];
	out->patch = parts[2];
	return true;
}

/* Compatibility is decided on MAJOR.MINOR, so PATCH takes no part. */
int
compare_minor(const Version &a, const Version &b)
{
	if (a.major != b.major)
		return a.major < b.major ? -1 : 1;
	if (a.minor != b.minor)
		return a.minor < b.minor ? -1 : 1;
	return 0;
}

char *
malloc_string(const std::string &value)
{
	char	   *copy = static_cast<char *>(std::malloc(value.size() + 1));

	if (copy == nullptr)
		throw std::bad_alloc();
	std::memcpy(copy, value.data(), value.size());
	copy[value.size()] = '\0';
	return copy;
}

const char *
status_name(grpc::StatusCode code)
{
	switch (code)
	{
		case grpc::StatusCode::OK:
			return "OK";
		case grpc::StatusCode::CANCELLED:
			return "CANCELLED";
		case grpc::StatusCode::UNKNOWN:
			return "UNKNOWN";
		case grpc::StatusCode::INVALID_ARGUMENT:
			return "INVALID_ARGUMENT";
		case grpc::StatusCode::DEADLINE_EXCEEDED:
			return "DEADLINE_EXCEEDED";
		case grpc::StatusCode::NOT_FOUND:
			return "NOT_FOUND";
		case grpc::StatusCode::ALREADY_EXISTS:
			return "ALREADY_EXISTS";
		case grpc::StatusCode::PERMISSION_DENIED:
			return "PERMISSION_DENIED";
		case grpc::StatusCode::RESOURCE_EXHAUSTED:
			return "RESOURCE_EXHAUSTED";
		case grpc::StatusCode::FAILED_PRECONDITION:
			return "FAILED_PRECONDITION";
		case grpc::StatusCode::ABORTED:
			return "ABORTED";
		case grpc::StatusCode::OUT_OF_RANGE:
			return "OUT_OF_RANGE";
		case grpc::StatusCode::UNIMPLEMENTED:
			return "UNIMPLEMENTED";
		case grpc::StatusCode::INTERNAL:
			return "INTERNAL";
		case grpc::StatusCode::UNAVAILABLE:
			return "UNAVAILABLE";
		case grpc::StatusCode::DATA_LOSS:
			return "DATA_LOSS";
		case grpc::StatusCode::UNAUTHENTICATED:
			return "UNAUTHENTICATED";
		default:
			return "UNKNOWN";
	}
}

/*
 * How a failure the agent reports becomes a DlErrCode.  This is the only
 * place that decides it.
 *
 * The agent's business_code is what the contract says to branch on, so it
 * wins whenever the agent sent one.  The gRPC status decides only for a
 * failure that carries no ErrorDetail -- one gRPC produced itself, such as an
 * agent that cannot be reached, or an older agent's answer.
 *
 * Unreachable and too slow are both DL_ERR_IO: either way the statement can be
 * run again once the agent answers.  Credentials the agent refused are
 * configuration, and so an invalid option.
 */
DlErrCode
map_business_code(v1::BusinessErrorCode code, bool *known)
{
	*known = true;
	switch (code)
	{
		case v1::BUSINESS_ERROR_NOT_FOUND:
			return DL_ERR_NOT_FOUND;
		case v1::BUSINESS_ERROR_ALREADY_EXISTS:
			return DL_ERR_ALREADY_EXISTS;
		case v1::BUSINESS_ERROR_CONFLICT:
			return DL_ERR_CONFLICT;
		case v1::BUSINESS_ERROR_INVALID_ARGUMENT:
		case v1::BUSINESS_ERROR_UNAUTHENTICATED:
		case v1::BUSINESS_ERROR_PERMISSION_DENIED:
			return DL_ERR_INVALID_OPTION;
		case v1::BUSINESS_ERROR_RESOURCE_EXHAUSTED:
		case v1::BUSINESS_ERROR_UNAVAILABLE:
			return DL_ERR_IO;
		case v1::BUSINESS_ERROR_INTERNAL:
			return DL_ERR_INTERNAL;
		default:
			*known = false;
			return DL_ERR_INTERNAL;
	}
}

DlErrCode
map_status_code(grpc::StatusCode code)
{
	switch (code)
	{
		case grpc::StatusCode::NOT_FOUND:
			return DL_ERR_NOT_FOUND;
		case grpc::StatusCode::ALREADY_EXISTS:
			return DL_ERR_ALREADY_EXISTS;
		case grpc::StatusCode::ABORTED:
			return DL_ERR_CONFLICT;
		case grpc::StatusCode::INVALID_ARGUMENT:
		case grpc::StatusCode::OUT_OF_RANGE:
		case grpc::StatusCode::FAILED_PRECONDITION:
		case grpc::StatusCode::UNAUTHENTICATED:
		case grpc::StatusCode::PERMISSION_DENIED:
			return DL_ERR_INVALID_OPTION;
		case grpc::StatusCode::UNIMPLEMENTED:
			return DL_ERR_NOT_SUPPORTED;
		case grpc::StatusCode::UNAVAILABLE:
		case grpc::StatusCode::DEADLINE_EXCEEDED:
		case grpc::StatusCode::RESOURCE_EXHAUSTED:
		case grpc::StatusCode::CANCELLED:
			return DL_ERR_IO;
		default:
			return DL_ERR_INTERNAL;
	}
}

/* The readiness gate's refusal: a call the agent did not run. */
bool
not_ready(const grpc::Status &status)
{
	return status.error_code() == grpc::StatusCode::UNAVAILABLE &&
		status.error_message() == kNotReadyDescription;
}

/* HealthCheckResponse { ServingStatus status = 1; }, decoded by hand. */
uint32_t
health_status(grpc::ByteBuffer *reply)
{
	std::vector<grpc::Slice> slices;
	std::string bytes;
	uint32_t	serving = 0;

	if (reply->Dump(&slices).ok())
		for (const auto &part : slices)
			bytes.append(reinterpret_cast<const char *>(part.begin()), part.size());

	google::protobuf::io::CodedInputStream input(
		reinterpret_cast<const uint8_t *>(bytes.data()),
		static_cast<int>(bytes.size()));
	uint32_t	tag;

	while ((tag = input.ReadTag()) != 0)
	{
		if (tag == ((1 << 3) | 0))
		{
			if (!input.ReadVarint32(&serving))
				break;
		}
		else if (!google::protobuf::internal::WireFormatLite::SkipField(&input, tag))
			break;
	}
	return serving;
}

/*
 * The ErrorDetail a failed call carries, if it carries one.
 *
 * It travels inside a google.rpc.Status, serialized into the status's binary
 * details.  That message is three fields -- code, message, and the details as
 * a list of Any -- and decoding it by hand saves building a copy of Google's
 * status.proto into this module for the one field read here.
 */
bool
find_error_detail(const grpc::Status &status, v1::ErrorDetail *out)
{
	const std::string &bytes = status.error_details();
	google::protobuf::io::CodedInputStream input(
		reinterpret_cast<const uint8_t *>(bytes.data()),
		static_cast<int>(bytes.size()));
	uint32_t	tag;

	while ((tag = input.ReadTag()) != 0)
	{
		if (tag == ((3 << 3) | 2))	/* details: repeated Any */
		{
			uint32_t	length;
			std::string any;
			std::string type_url;
			std::string value;

			if (!input.ReadVarint32(&length) || !input.ReadString(&any, length))
				return false;

			google::protobuf::io::CodedInputStream any_input(
				reinterpret_cast<const uint8_t *>(any.data()),
				static_cast<int>(any.size()));
			uint32_t	any_tag;

			while ((any_tag = any_input.ReadTag()) != 0)
			{
				uint32_t	field_length;
				std::string *target;

				if (any_tag == ((1 << 3) | 2))
					target = &type_url;
				else if (any_tag == ((2 << 3) | 2))
					target = &value;
				else
				{
					if (!google::protobuf::internal::WireFormatLite::SkipField(&any_input, any_tag))
						return false;
					continue;
				}
				if (!any_input.ReadVarint32(&field_length) ||
					!any_input.ReadString(target, field_length))
					return false;
			}

			size_t		slash = type_url.rfind('/');
			std::string name = slash == std::string::npos ?
				type_url : type_url.substr(slash + 1);

			if (name == v1::ErrorDetail::descriptor()->full_name() &&
				out->ParseFromString(value))
				return true;
		}
		else if (!google::protobuf::internal::WireFormatLite::SkipField(&input, tag))
			return false;
	}
	return false;
}

/* The value of a metadata key the agent sent, initial or trailing. */
bool
find_metadata(const grpc::ClientContext &context, const char *key,
			  std::string *out)
{
	for (const auto *map : {&context.GetServerInitialMetadata(),
							&context.GetServerTrailingMetadata()})
	{
		auto		found = map->find(key);

		if (found != map->end())
		{
			out->assign(found->second.data(), found->second.size());
			return true;
		}
	}
	return false;
}

/*
 * What a streamed message says about its own layout beyond the versions in
 * its header: nothing, for most.
 */
template <typename Message>
DlErrCode
check_message(const char *operation, const Message &message)
{
	return DL_OK;
}

/*
 * A batch in a layout this client was not written for is refused before
 * anything in it is used.
 */
DlErrCode
check_message(const char *operation, const v1::FragmentBatch &batch)
{
	if (batch.contract_version() == kFragmentContractVersion)
		return DL_OK;

	std::string message = "the datalake agent planned the scan in fragment "
		"contract version " + std::to_string(batch.contract_version()) +
		", and this client reads version " +
		std::to_string(kFragmentContractVersion);

	dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "version mismatch",
				 message.c_str());
	return DL_ERR_NOT_SUPPORTED;
}

/*
 * One engine call, as the C side described it, and what it needs while it
 * runs.
 */
class Session
{
public:
	explicit Session(AgentCall *call) : call_(call)
	{
	}

	/*
	 * The channel to the agent, made on first use and kept.  The first call on
	 * a channel is the handshake.
	 */
	DlErrCode Connect(const char *operation)
	{
		if (call_->endpoint == nullptr || call_->endpoint[0] == '\0')
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "no datalake agent address is configured");
			return DL_ERR_INVALID_OPTION;
		}

		uds_ = std::strncmp(call_->endpoint, "unix:", 5) == 0;
		if (!uds_ && (call_->token == nullptr || call_->token[0] == '\0'))
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "a datalake agent reached over TCP needs a bearer token");
			return DL_ERR_INVALID_OPTION;
		}

		key_ = std::string(call_->endpoint) + '\n' +
			(call_->tls_ca_file != nullptr ? call_->tls_ca_file : "");

		if (uds_)
		{
			DlErrCode	rc = CheckUnixSocket(operation);

			if (rc != DL_OK)
				return rc;
		}

		auto		found = channels.find(key_);

		if (found != channels.end())
			entry_ = found->second;
		else
		{
			DlErrCode	rc = MakeChannel(operation);

			if (rc != DL_OK)
				return rc;
		}

		if (!entry_->handshaken)
			return Handshake();
		return DL_OK;
	}

	/*
	 * A unary RPC, start to end.  `start` begins it on the given context and
	 * queue and hands back its reader.  A call the agent refused only because
	 * it was not ready yet is made again, within the same deadline.
	 */
	template <typename Response, typename Start>
	DlErrCode Unary(const char *operation, Start start, Response *response)
	{
		std::unique_ptr<grpc::ClientContext> context;
		grpc::Status status;

		for (;;)
		{
			grpc::CompletionQueue queue;

			context = std::make_unique<grpc::ClientContext>();
			Prepare(context.get());
			auto		reader = start(context.get(), &queue);

			reader->Finish(response, &status, this);
			Drive(context.get(), &queue);
			if (!not_ready(status) || !WaitToRetry())
				break;
			response->Clear();
		}
		retrying_ = false;

		DlErrCode	rc = Finished(operation, *context, status);

		if (rc != DL_OK)
			return rc;
		return CheckVersions(operation, *context, &response->response_header(),
							 true);
	}

	/*
	 * A server-streaming RPC, read to the end.  `start` prepares it on the
	 * given context and queue; `each` takes every message, and an error it
	 * returns -- recorded, as everything here records one -- cancels the rest
	 * of the stream and is what the call reports.  The per-message idle
	 * backstop resets on every received message so active streams of large
	 * tables are not killed by a short single-RPC timeout.
	 */
	template <typename Message, typename Start, typename Each>
	DlErrCode ServerStream(const char *operation, Start start, Each each)
	{
		for (;;)
		{
			grpc::ClientContext context;
			grpc::CompletionQueue queue;
			grpc::Status status;
			Clock::time_point backstop = Backstop();
			bool		abandoning = false;
			bool		timed_out = false;
			bool		received = false;
			DlErrCode	rc = DL_OK;

			Prepare(&context, true);
			auto		reader = start(&context, &queue);

			reader->StartCall(this);
			bool		ok = Await(&context, &queue, backstop, &abandoning, &timed_out);

			while (ok)
			{
				Message		message;

				backstop = Backstop();
				reader->Read(&message, this);
				if (!Await(&context, &queue, backstop, &abandoning, &timed_out))
					break;
				received = true;
				if (rc != DL_OK)
					continue;
				rc = CheckVersions(operation, context, &message.response_header(), true);
				if (rc == DL_OK)
					rc = check_message(operation, message);
				if (rc == DL_OK)
					rc = each(message);
				if (rc != DL_OK)
					context.TryCancel();
			}

			reader->Finish(&status, this);
			Await(&context, &queue, Backstop(), &abandoning, &timed_out);
			Drain(&queue);

			/* Refused before a single message: made again, like a unary call. */
			if (!received && rc == DL_OK && not_ready(status) && WaitToRetry())
				continue;
			retrying_ = false;

			if (rc != DL_OK && !call_->cancelled)
				return rc;
			if (timed_out && !call_->cancelled && !status.ok())
			{
				std::string message = std::string("the datalake agent at ") +
					call_->endpoint + " stopped responding within " +
					std::to_string(call_->timeout_ms) + " ms";

				dl_error_set(DL_ERR_IO, operation, "DEADLINE_EXCEEDED",
							 message.c_str());
				return DL_ERR_IO;
			}
			return Finished(operation, context, status);
		}
	}

	std::unique_ptr<v1::IcebergCatalogService::Stub> Stub() const
	{
		return v1::IcebergCatalogService::NewStub(entry_->channel);
	}

private:
	DlErrCode MakeChannel(const char *operation)
	{
		grpc::ChannelArguments args;
		std::shared_ptr<grpc::ChannelCredentials> credentials;

		args.SetMaxReceiveMessageSize(64 * 1024 * 1024);
		args.SetMaxSendMessageSize(64 * 1024 * 1024);
		/* A proxy named in the server's environment is not for this. */
		args.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY, 0);
		/*
		 * A JVM that has just started can be slow to send its first frames,
		 * and the per-attempt connect deadline is never below this.
		 */
		args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 1000);
		args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 200);
		args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 2000);

		if (uds_)
			credentials = grpc::InsecureChannelCredentials();
		else
		{
			grpc::SslCredentialsOptions ssl;

			if (call_->tls_ca_file != nullptr && call_->tls_ca_file[0] != '\0')
			{
				std::ifstream file(call_->tls_ca_file, std::ios::binary);
				std::stringstream text;

				text << file.rdbuf();
				if (!file || text.str().empty())
				{
					std::string message = std::string("could not read the CA file \"") +
						call_->tls_ca_file + "\"";

					dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
								 message.c_str());
					return DL_ERR_INVALID_OPTION;
				}
				ssl.pem_root_certs = text.str();
			}
			credentials = grpc::SslCredentials(ssl);
		}

		entry_ = std::make_shared<AgentChannel>();
		entry_->channel = grpc::CreateCustomChannel(call_->endpoint, credentials,
													args);
		if (entry_->channel == nullptr)
		{
			dl_error_set(DL_ERR_IO, operation, nullptr,
						 "could not create a channel to the datalake agent");
			entry_.reset();
			return DL_ERR_IO;
		}
		channels[key_] = entry_;
		return DL_OK;
	}

	void Prepare(grpc::ClientContext *context, bool streaming = false)
	{
		/*
		 * A retry keeps the deadline of the RPC it repeats.  For streams, the
		 * per-message idle backstop enforces timeout_ms between messages;
		 * give the overall gRPC stream deadline a wider ceiling so an
		 * actively streaming plan is not cut short.  Waiting for an agent
		 * that is not ready is bounded by timeout_ms either way.
		 */
		if (!retrying_)
		{
			int64_t		deadline_ms = call_->timeout_ms;

			if (streaming)
				deadline_ms = std::max<int64_t>(deadline_ms * 10, 600000);
			deadline_ = std::chrono::system_clock::now() +
				std::chrono::milliseconds(deadline_ms);
			retry_deadline_ = std::chrono::system_clock::now() +
				std::chrono::milliseconds(call_->timeout_ms);
		}
		context->set_deadline(deadline_);
		context->AddMetadata(kClientVersionKey, kClientVersion);
		if (!uds_)
			context->AddMetadata("authorization",
								 std::string("Bearer ") + call_->token);
		call_->rpcs++;
	}

	/*
	 * Wait for the one RPC in flight on `queue`, looking up between polls.  A
	 * cancel, or a deadline gRPC failed to enforce, cancels the RPC; either way
	 * this returns only once gRPC has finished with it, so nothing it still
	 * refers to goes away underneath it, and the queue is drained before it is
	 * destroyed.
	 */
	void Drive(grpc::ClientContext *context, grpc::CompletionQueue *queue)
	{
		Clock::time_point backstop = Clock::now() +
			std::chrono::duration_cast<Clock::duration>(
				deadline_ - std::chrono::system_clock::now()) +
			std::chrono::milliseconds(kDeadlineGraceMs);
		bool		abandoning = false;

		Await(context, queue, backstop, &abandoning, nullptr);
		Drain(queue);
	}

	/*
	 * Wait for the next event on `queue`, looking up between polls, and say
	 * whether the operation it completes succeeded.  A cancel, or a deadline
	 * gRPC failed to enforce, cancels the RPC; the operations still pending
	 * then complete, unsuccessfully, and are waited for like any other.
	 */
	bool Await(grpc::ClientContext *context, grpc::CompletionQueue *queue,
			   Clock::time_point backstop, bool *abandoning, bool *timed_out)
	{
		void	   *tag;
		bool		ok;

		for (;;)
		{
			auto		result = queue->AsyncNext(&tag, &ok,
												  std::chrono::system_clock::now() +
												  std::chrono::milliseconds(kPollMs));

			if (result == grpc::CompletionQueue::GOT_EVENT)
			{
				/*
				 * Even on continuously active streams whose messages arrive
				 * faster than kPollMs, deliver queued PostgreSQL signals and
				 * check cancellation periodically so statement_timeout and
				 * pg_cancel_backend() remain responsive.
				 */
				if (!*abandoning &&
					Clock::now() - last_signal_check_ >= std::chrono::milliseconds(kPollMs))
				{
					last_signal_check_ = Clock::now();
					signals_.Deliver();
					if (call_->cancel_requested != nullptr && call_->cancel_requested())
					{
						call_->cancelled = true;
						context->TryCancel();
						*abandoning = true;
					}
				}
				return ok;
			}
			if (result == grpc::CompletionQueue::SHUTDOWN)
				return false;
			if (*abandoning)
				continue;

			last_signal_check_ = Clock::now();
			signals_.Deliver();
			if (call_->cancel_requested != nullptr && call_->cancel_requested())
			{
				call_->cancelled = true;
				context->TryCancel();
				*abandoning = true;
			}
			else if (Clock::now() >= backstop)
			{
				if (timed_out != nullptr)
					*timed_out = true;
				context->TryCancel();
				*abandoning = true;
			}
		}
	}

	/* The queue is drained before it is destroyed, as gRPC requires. */
	static void Drain(grpc::CompletionQueue *queue)
	{
		void	   *tag;
		bool		ok;

		queue->Shutdown();
		while (queue->Next(&tag, &ok))
			;
	}

	/*
	 * Waits kNotReadyRetryMs before an RPC is made again because the agent was
	 * not ready, looking up for a cancel meanwhile.  False, and no retry, when
	 * timeout_ms from the first try would pass first or a cancel came in.
	 */
	bool WaitToRetry()
	{
		if (retry_deadline_ - std::chrono::system_clock::now() <=
			std::chrono::milliseconds(kNotReadyRetryMs))
			return false;

		Clock::time_point until = Clock::now() +
			std::chrono::milliseconds(kNotReadyRetryMs);

		while (Clock::now() < until)
		{
			signals_.Deliver();
			if (call_->cancel_requested != nullptr && call_->cancel_requested())
			{
				call_->cancelled = true;
				return false;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
		}
		retrying_ = true;
		return true;
	}

	Clock::time_point Backstop() const
	{
		return Clock::now() +
			std::chrono::milliseconds(call_->timeout_ms + kDeadlineGraceMs);
	}

	/* Turn how an RPC ended into a code, recording why when it failed. */
	DlErrCode Finished(const char *operation, const grpc::ClientContext &context,
					   const grpc::Status &status)
	{
		v1::ErrorDetail detail;
		std::string message;
		std::string type;
		DlErrCode	rc;
		bool		known = false;

		if (call_->cancelled)
		{
			dl_error_set(DL_ERR_IO, operation, nullptr,
						 "the call to the datalake agent was cancelled");
			return DL_ERR_IO;
		}
		if (status.ok())
			return DL_OK;

		bool		has_detail = find_error_detail(status, &detail);

		if (has_detail)
			rc = map_business_code(detail.business_code(), &known);
		if (!known)
			rc = map_status_code(status.error_code());

		/* The agent's own refusal of this client's version. */
		if (status.error_code() == grpc::StatusCode::FAILED_PRECONDITION &&
			has_detail && detail.labels().count("min_client_version") > 0)
		{
			const auto &labels = detail.labels();
			auto		label = [&labels](const char *name) {
				auto		found = labels.find(name);

				return found == labels.end() ? std::string("unknown") : found->second;
			};

			message = "the datalake agent speaks contract version " +
				label("server_version") + " and accepts clients from version " +
				label("min_client_version") + ", but this client speaks version " +
				kClientVersion;
			dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "version mismatch",
						 message.c_str());
			return DL_ERR_NOT_SUPPORTED;
		}

		if (has_detail)
		{
			message = detail.message().empty() ? status.error_message() :
				detail.message();
			if (!detail.correlation_id().empty())
				message += " (correlation id " + detail.correlation_id() + ")";
			type = detail.type().empty() ? status_name(status.error_code()) :
				detail.type();
		}
		else if (not_ready(status))
		{
			/* Reached, and refused only for now: the channel is fine. */
			message = std::string("the datalake agent at ") + call_->endpoint +
				" was still not ready after " + std::to_string(call_->timeout_ms) +
				" ms";
			type = status_name(status.error_code());
		}
		else if (status.error_code() == grpc::StatusCode::UNAVAILABLE)
		{
			message = std::string("cannot reach the datalake agent at ") +
				call_->endpoint + ": " + status.error_message();
			type = status_name(status.error_code());

			/*
			 * gRPC would keep this channel in its reconnect backoff for a while,
			 * so an agent that has just been started would still be reported
			 * down.  Dropping it makes the next call connect afresh.
			 */
			Forget();
		}
		else if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED)
		{
			message = std::string("the datalake agent at ") + call_->endpoint +
				" did not answer within " + std::to_string(call_->timeout_ms) +
				" ms";
			type = status_name(status.error_code());
		}
		else
		{
			message = status.error_message();
			type = status_name(status.error_code());
		}

		dl_error_set(rc, operation, type.c_str(), message.c_str());
		if (has_detail && detail.business_code() != 0)
			dl_error_set_remote_code(static_cast<int>(detail.business_code()));
		return rc;
	}

	/*
	 * The handshake: the agent's health service, asked about the catalog
	 * service, with this client's version attached.  It is the cheapest call
	 * the agent answers, so an agent that is down, not yet serving, or of an
	 * incompatible version is found out before anything with an effect is
	 * sent.  An agent that is still starting answers NOT_SERVING, and is asked
	 * again until it is ready or the deadline is near.
	 *
	 * Health is exempt from the agent's version check, so a version the agent
	 * leaves off this answer is checked on the first business answer instead.
	 */
	DlErrCode Handshake()
	{
		const char *operation = "handshake";
		grpc::GenericStub stub(entry_->channel);
		std::unique_ptr<grpc::ClientContext> context;
		grpc::Status status;
		uint32_t	serving = 0;
		std::string request;

		/* HealthCheckRequest { string service = 1; } */
		{
			google::protobuf::io::StringOutputStream stream(&request);
			google::protobuf::io::CodedOutputStream output(&stream);

			output.WriteTag((1 << 3) | 2);
			output.WriteVarint32(static_cast<uint32_t>(std::strlen(kCatalogService)));
			output.WriteString(kCatalogService);
		}

		for (;;)
		{
			grpc::CompletionQueue queue;
			grpc::ByteBuffer reply;
			grpc::Slice slice(request);
			grpc::ByteBuffer buffer(&slice, 1);

			context = std::make_unique<grpc::ClientContext>();
			Prepare(context.get());
			auto		reader = stub.PrepareUnaryCall(context.get(), kHealthMethod,
													   buffer, &queue);

			reader->StartCall();
			reader->Finish(&reply, &status, this);
			Drive(context.get(), &queue);

			serving = status.ok() ? health_status(&reply) : 0;
			if (serving != kNotServing || !WaitToRetry())
				break;
		}
		retrying_ = false;

		if (status.error_code() == grpc::StatusCode::UNIMPLEMENTED && !call_->cancelled)
		{
			/*
			 * An agent without the health service still answers the version
			 * question on its first business reply; it just cannot be asked
			 * ahead of time.
			 */
			entry_->handshaken = true;
			return DL_OK;
		}

		DlErrCode	rc = Finished(operation, *context, status);

		if (rc != DL_OK)
			return rc;

		if (serving != kServing)
		{
			std::string message = std::string("the datalake agent at ") +
				call_->endpoint;

			if (serving == kNotServing)
				message += " was still not serving " + std::string(kCatalogService) +
					" after " + std::to_string(call_->timeout_ms) + " ms";
			else
				message += " is not serving " + std::string(kCatalogService);
			message += " (health status " + std::to_string(serving) + ")";

			dl_error_set(DL_ERR_IO, operation, "NOT_SERVING", message.c_str());
			return DL_ERR_IO;
		}

		rc = CheckVersions(operation, *context, nullptr, false);
		if (rc != DL_OK)
			return rc;
		entry_->handshaken = true;
		return DL_OK;
	}

	/*
	 * The client's half of the version handshake.  The agent's versions come
	 * from the call's metadata, or failing that from the response header every
	 * response message carries.  A business answer that has neither is from
	 * something that does not follow the contract; a health answer without
	 * them is allowed, because health is exempt.
	 */
	DlErrCode CheckVersions(const char *operation,
							const grpc::ClientContext &context,
							const v1::ResponseHeader *header, bool required)
	{
		std::string server_text;
		std::string minimum_text;
		Version		client;
		Version		oldest;
		Version		server;
		Version		minimum;
		std::string message;

		if (!find_metadata(context, kServerVersionKey, &server_text) && header != nullptr)
			server_text = header->server_version();
		if (!find_metadata(context, kMinClientVersionKey, &minimum_text) && header != nullptr)
			minimum_text = header->min_client_version();

		if (server_text.empty() && minimum_text.empty() && !required)
			return DL_OK;

		parse_version(kClientVersion, &client);
		parse_version(kOldestServerVersion, &oldest);

		if (!parse_version(server_text, &server) ||
			!parse_version(minimum_text, &minimum))
			message = "the datalake agent did not say which contract version it "
				"speaks (server version \"" + server_text +
				"\", minimum client version \"" + minimum_text +
				"\"); this client speaks version " + kClientVersion;
		else if (server.major != client.major)
			message = "the datalake agent speaks contract version " + server_text +
				" and this client speaks version " + kClientVersion +
				"; major versions must match";
		else if (compare_minor(minimum, client) > 0)
			message = "the datalake agent speaks contract version " + server_text +
				" and accepts clients from version " + minimum_text +
				", but this client speaks version " + kClientVersion;
		else if (compare_minor(server, oldest) < 0)
			message = "the datalake agent speaks contract version " + server_text +
				", older than " + kOldestServerVersion +
				", the oldest this client (version " + kClientVersion +
				") works with";
		else
			return DL_OK;

		dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "version mismatch",
					 message.c_str());
		return DL_ERR_NOT_SUPPORTED;
	}

	/*
	 * Verify a Unix domain socket path before sending credentials over it:
	 * refuse symlinks/non-sockets and sockets owned by an untrusted OS user
	 * (allowing same UID, root, or same GID when not world-writable).  If the
	 * socket does not exist yet, let gRPC report the normal UNAVAILABLE error.
	 */
	DlErrCode CheckUnixSocket(const char *operation)
	{
		const char *path = std::strncmp(call_->endpoint, "unix://", 7) == 0
			? call_->endpoint + 7
			: call_->endpoint + 5;
		struct stat st;

		if (path[0] == '\0')
			return DL_OK;
		if (lstat(path, &st) != 0)
			return DL_OK;
		if (!S_ISSOCK(st.st_mode))
		{
			channels.erase(key_);
			std::string message = std::string("refusing to connect to datalake agent at ") +
				call_->endpoint + ": path is not a Unix domain socket";

			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr, message.c_str());
			return DL_ERR_INVALID_OPTION;
		}
		uid_t		me = geteuid();
		gid_t		mygid = getegid();
		bool		trusted = (st.st_uid == me) || (st.st_uid == 0) ||
			(st.st_gid == mygid && (st.st_mode & S_IWOTH) == 0);

		if (!trusted)
		{
			channels.erase(key_);
			std::string message = std::string("refusing to connect to datalake agent at ") +
				call_->endpoint + ": socket is owned by untrusted uid " +
				std::to_string(st.st_uid);

			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr, message.c_str());
			return DL_ERR_INVALID_OPTION;
		}
		return DL_OK;
	}

	void Forget()
	{
		if (!key_.empty())
		{
			auto		found = channels.find(key_);

			if (found != channels.end() && found->second == entry_)
				channels.erase(found);
		}
	}

	AgentCall  *call_;
	SignalBlock signals_;
	/*
	 * When the RPC in flight must be over, and until when it may be made again
	 * because the agent was not ready; a not-ready retry keeps both.
	 */
	std::chrono::system_clock::time_point deadline_;
	std::chrono::system_clock::time_point retry_deadline_;
	bool		retrying_ = false;
	Clock::time_point last_signal_check_ = Clock::now();
	bool		uds_ = true;
	std::string key_;
	std::shared_ptr<AgentChannel> entry_;
};

DlErrCode
fill_table(const AgentTableRef *ref, v1::TableIdentifier *table)
{
	if (ref == nullptr || ref->catalog == nullptr || ref->namespace_name == nullptr ||
		ref->table == nullptr || ref->catalog[0] == '\0' ||
		ref->namespace_name[0] == '\0' || ref->table[0] == '\0' ||
		ref->n_headers < 0 || (ref->n_headers > 0 && ref->headers == nullptr) ||
		ref->n_credentials < 0 ||
		(ref->n_credentials > 0 && ref->credentials == nullptr))
		return DL_ERR_INVALID_OPTION;
	table->set_prefix(ref->catalog);
	table->add_namespace_(ref->namespace_name);
	table->set_name(ref->table);
	return DL_OK;
}

template <typename Request>
DlErrCode
fill_request(const char *operation, const AgentTableRef *ref, Request *request)
{
	if (fill_table(ref, request->mutable_table()) != DL_OK)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
					 "the table is not fully named");
		return DL_ERR_INVALID_OPTION;
	}
	for (int i = 0; i < ref->n_headers; i++)
	{
		const DlKeyValue &kv = ref->headers[i];
		auto	   *header = request->add_headers();

		if (kv.key == nullptr || kv.value == nullptr)
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "a catalog option has no value");
			return DL_ERR_INVALID_OPTION;
		}

		/*
		 * A version the regression suite's stub engine invented: the table
		 * was created while the stub stood in for the agent, and nothing was
		 * written for it.  Said so here, rather than sent on to fail as a
		 * missing file.
		 */
		if (stub_engine_location(kv.value))
		{
			std::string message = std::string("table \"") + ref->namespace_name +
				"." + ref->table + "\" was created by the test stub engine, "
				"which wrote nothing for it";

			dl_error_set(DL_ERR_NOT_SUPPORTED, operation, nullptr, message.c_str());
			return DL_ERR_NOT_SUPPORTED;
		}
		header->set_key(kv.key);
		header->add_values(kv.value);
	}

	/* Credentials never go in a header: the contract keeps them apart. */
	auto	   *credentials = request->mutable_storage()->mutable_credentials();

	for (int i = 0; i < ref->n_credentials; i++)
	{
		const DlKeyValue &kv = ref->credentials[i];

		if (kv.key == nullptr || kv.value == nullptr)
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "a credential has no value");
			return DL_ERR_INVALID_OPTION;
		}
		(*credentials)[kv.key] = kv.value;
	}
	return DL_OK;
}

/*
 * What the C side sees of an exception: a code and a recorded reason, the way
 * DL_ABI_GUARD_END records it.  That macro lives in a header that includes the
 * server's, which this file must not.
 */
template <typename Body>
DlErrCode
guarded(const char *operation, Body body) noexcept
{
	try
	{
		return body();
	}
	catch (const std::bad_alloc &)
	{
		dl_error_set(DL_ERR_INTERNAL, operation, nullptr,
					 "out of memory in the datalake agent client");
	}
	catch (const std::exception &e)
	{
		dl_error_set(DL_ERR_INTERNAL, operation, nullptr, e.what());
	}
	catch (...)
	{
		dl_error_set(DL_ERR_INTERNAL, operation, nullptr, "unknown C++ exception");
	}
	return DL_ERR_INTERNAL;
}

}							/* namespace */

extern "C" DlErrCode
AgentRpcLoadTable(AgentCall *call, const AgentTableRef *ref, AgentTable *out)
{
	const char *operation = "LoadTable";

	return guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::LoadTableRequest request;
		v1::LoadTableResponse response;
		DlErrCode	rc;

		out->metadata_location = nullptr;
		out->table_uuid = nullptr;
		out->snapshot_id = -1;
		if ((rc = fill_request(operation, ref, &request)) != DL_OK ||
			(rc = session.Connect(operation)) != DL_OK)
			return rc;

		auto		stub = session.Stub();

		rc = session.Unary(operation,
						   [&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
							   return stub->AsyncLoadTable(context, request, queue);
						   }, &response);
		if (rc != DL_OK)
			return rc;
		out->metadata_location = malloc_string(response.metadata_location());
		out->table_uuid = malloc_string(response.table_uuid());
		out->snapshot_id = response.has_snapshot_id() ? response.snapshot_id() : -1;
		return DL_OK;
	});
}

extern "C" DlErrCode
AgentRpcCreateTable(AgentCall *call, const AgentTableRef *ref,
					const char *schema_json, const char *partition_spec_json,
					AgentTable *out)
{
	const char *operation = "CreateTable";

	return guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::CreateTableRequest request;
		v1::CreateTableResponse response;
		DlErrCode	rc;

		out->metadata_location = nullptr;
		out->table_uuid = nullptr;
		out->snapshot_id = -1;
		if ((rc = fill_request(operation, ref, &request)) != DL_OK)
			return rc;

		/*
		 * The schema and the partition spec go as Iceberg's JSON text, which
		 * the agent parses as Iceberg does.  An empty schema creates a
		 * zero-column schema; no spec creates an unpartitioned table.
		 */
		if (schema_json != nullptr && schema_json[0] != '\0')
			request.mutable_schema()->set_json(schema_json);
		if (partition_spec_json != nullptr && partition_spec_json[0] != '\0')
			request.mutable_partition_spec()->set_json(partition_spec_json);

		/*
		 * Where a table not yet created goes travels in a field of its own,
		 * not among the options it arrived with.
		 */
		{
			auto	   *headers = request.mutable_headers();

			for (int i = headers->size() - 1; i >= 0; i--)
			{
				if (headers->Get(i).key() == "table_location")
				{
					request.set_location(headers->Get(i).values(0));
					headers->DeleteSubrange(i, 1);
				}
			}
		}

		if ((rc = session.Connect(operation)) != DL_OK)
			return rc;

		auto		stub = session.Stub();

		rc = session.Unary(operation,
						   [&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
							   return stub->AsyncCreateTable(context, request, queue);
						   }, &response);
		if (rc != DL_OK)
			return rc;
		out->metadata_location = malloc_string(response.metadata_location());
		out->table_uuid = malloc_string(response.table_uuid());
		out->snapshot_id = response.has_snapshot_id() ? response.snapshot_id() : -1;
		return DL_OK;
	});
}

extern "C" DlErrCode
AgentRpcDropTable(AgentCall *call, const AgentTableRef *ref, bool purge,
				  const char *expected_table_uuid)
{
	const char *operation = "DropTable";

	return guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::DropTableRequest request;
		v1::DropTableResponse response;
		DlErrCode	rc;

		if ((rc = fill_request(operation, ref, &request)) != DL_OK ||
			(rc = session.Connect(operation)) != DL_OK)
			return rc;
		request.set_purge(purge);
		if (expected_table_uuid != nullptr)
			request.set_expected_table_uuid(expected_table_uuid);

		auto		stub = session.Stub();

		rc = session.Unary(operation,
						   [&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
							   return stub->AsyncDropTable(context, request, queue);
						   }, &response);
		if (rc != DL_OK)
			return rc;
		if (!response.dropped())
		{
			dl_error_set(DL_ERR_NOT_FOUND, operation, nullptr,
						 "the datalake agent found no table to drop");
			return DL_ERR_NOT_FOUND;
		}
		return DL_OK;
	});
}

extern "C" DlErrCode
AgentRpcTableExists(AgentCall *call, const AgentTableRef *ref, bool *exists)
{
	const char *operation = "TableExists";

	return guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::TableExistsRequest request;
		v1::TableExistsResponse response;
		DlErrCode	rc;

		*exists = false;
		if ((rc = fill_request(operation, ref, &request)) != DL_OK ||
			(rc = session.Connect(operation)) != DL_OK)
			return rc;

		auto		stub = session.Stub();

		rc = session.Unary(operation,
						   [&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
							   return stub->AsyncTableExists(context, request, queue);
						   }, &response);
		if (rc != DL_OK)
			return rc;
		*exists = response.exists();
		return DL_OK;
	});
}

/*
 * The files of a staged write into a request's repeated FileMeta, refusing
 * what the agent would refuse less clearly: a file with no path, or one that
 * is neither data nor a position delete.
 */
static DlErrCode
fill_files(const char *operation, const AgentDataFile *files, int nfiles,
		   google::protobuf::RepeatedPtrField<v1::FileMeta> *out)
{
	for (int i = 0; i < nfiles; i++)
	{
		v1::FileMeta *file = out->Add();

		if (files[i].path == nullptr || files[i].path[0] == '\0')
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "a written file has no path");
			return DL_ERR_INVALID_OPTION;
		}
		if (files[i].content != 0 && files[i].content != 1)
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "a written file is neither data nor position deletes");
			return DL_ERR_INVALID_OPTION;
		}
		file->set_path(files[i].path);
		file->set_format(v1::FILE_FORMAT_PARQUET);
		file->set_file_size(files[i].file_size);
		file->set_record_count(files[i].record_count);
		file->set_content(files[i].content == 0 ? v1::FILE_CONTENT_DATA :
						  v1::FILE_CONTENT_POSITION_DELETES);
		if (files[i].partition_json != nullptr)
			file->set_partition_json(files[i].partition_json);
	}
	return DL_OK;
}

/*
 * Append and Update differ in their messages and in one field, so the request
 * is built by the caller's `fill` and the rest is shared: the checks, the
 * call, and the staged metadata file the answer has to name.
 */
template <typename Request, typename Response, typename Start>
static DlErrCode
stage_write(AgentCall *call, const char *operation, const AgentTableRef *ref,
			const AgentDataFile *files, int nfiles, const char *operation_id,
			const char *expected_table_uuid, Request *request, Start start,
			char **staging_id)
{
	Session		session(call);
	Response	response;
	DlErrCode	rc;

	*staging_id = nullptr;
	if ((rc = fill_request(operation, ref, request)) != DL_OK)
		return rc;
	if (operation_id == nullptr || operation_id[0] == '\0' ||
		expected_table_uuid == nullptr || expected_table_uuid[0] == '\0' ||
		nfiles <= 0 || files == nullptr)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
					 "a staged write needs its files, an operation id and the table's UUID");
		return DL_ERR_INVALID_OPTION;
	}
	if ((rc = fill_files(operation, files, nfiles, request->mutable_data_files())) != DL_OK)
		return rc;
	request->set_operation_id(operation_id);
	request->set_expected_table_uuid(expected_table_uuid);

	if ((rc = session.Connect(operation)) != DL_OK)
		return rc;

	auto		stub = session.Stub();

	rc = session.Unary(operation,
					   [&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
						   return start(stub.get(), context, *request, queue);
					   }, &response);
	if (rc != DL_OK)
		return rc;
	if (response.staging_id().empty())
	{
		std::string message = std::string("the datalake agent staged the ") +
			operation + " but named no metadata file";

		dl_error_set(DL_ERR_INTERNAL, operation, nullptr, message.c_str());
		return DL_ERR_INTERNAL;
	}
	*staging_id = malloc_string(response.staging_id());
	return DL_OK;
}

extern "C" DlErrCode
AgentRpcAppend(AgentCall *call, const AgentTableRef *ref,
			   const AgentDataFile *files, int nfiles,
			   const char *operation_id, const char *expected_table_uuid,
			   char **staging_id)
{
	const char *operation = "Append";

	*staging_id = nullptr;
	for (int i = 0; files != nullptr && i < nfiles; i++)
	{
		if (files[i].content != 0)
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "an append adds data files only");
			return DL_ERR_INVALID_OPTION;
		}
	}

	return guarded(operation, [&]() -> DlErrCode {
		v1::AppendRequest request;

		return stage_write<v1::AppendRequest, v1::AppendResponse>(
			call, operation, ref, files, nfiles, operation_id,
			expected_table_uuid, &request,
			[](auto *stub, grpc::ClientContext *context,
			   const v1::AppendRequest &req, grpc::CompletionQueue *queue) {
				return stub->AsyncAppend(context, req, queue);
			}, staging_id);
	});
}

extern "C" DlErrCode
AgentRpcUpdate(AgentCall *call, const AgentTableRef *ref,
			   const AgentDataFile *files, int nfiles,
			   const char *operation_id, const char *expected_table_uuid,
			   int64_t starting_snapshot_id, char **staging_id)
{
	const char *operation = "Update";

	*staging_id = nullptr;

	return guarded(operation, [&]() -> DlErrCode {
		v1::UpdateRequest request;

		/* Absent says the version the statement read had no snapshot. */
		if (starting_snapshot_id != -1)
			request.set_starting_snapshot_id(starting_snapshot_id);
		return stage_write<v1::UpdateRequest, v1::UpdateResponse>(
			call, operation, ref, files, nfiles, operation_id,
			expected_table_uuid, &request,
			[](auto *stub, grpc::ClientContext *context,
			   const v1::UpdateRequest &req, grpc::CompletionQueue *queue) {
				return stub->AsyncUpdate(context, req, queue);
			}, staging_id);
	});
}

extern "C" DlErrCode
AgentRpcGetFragment(AgentCall *call, const AgentTableRef *ref,
					const char *metadata_location, int64_t split_size,
					AgentPlan *plan)
{
	const char *operation = "GetFragment";
	std::vector<AgentFragment> planned;
	std::vector<char *> delete_paths;

	*plan = AgentPlan{nullptr, 0, nullptr, 0};

	DlErrCode	rc = guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::GetFragmentRequest request;
		/* Each delete file once, whichever batch named it first. */
		std::unordered_map<std::string, int> delete_index;
		DlErrCode	rc;

		if ((rc = fill_request(operation, ref, &request)) != DL_OK)
			return rc;
		if (metadata_location == nullptr || metadata_location[0] == '\0')
		{
			dl_error_set(DL_ERR_INVALID_OPTION, operation, nullptr,
						 "planning a scan needs the version to plan");
			return DL_ERR_INVALID_OPTION;
		}
		request.set_metadata_location(metadata_location);
		(*request.mutable_scan_options()->mutable_fields())["split_size"]
			.set_string_value(std::to_string(split_size));

		if ((rc = session.Connect(operation)) != DL_OK)
			return rc;

		auto		stub = session.Stub();

		return session.ServerStream<v1::FragmentBatch>(
			operation,
			[&](grpc::ClientContext *context, grpc::CompletionQueue *queue) {
				return stub->PrepareAsyncGetFragment(context, request, queue);
			},
			[&](const v1::FragmentBatch &batch) -> DlErrCode {
				/* A batch's pool, as positions in the plan's. */
				std::vector<int> pool;

				for (const v1::DeleteFileRef &file : batch.delete_pool())
				{
					if (file.content() != v1::FILE_CONTENT_POSITION_DELETES)
					{
						dl_error_set(DL_ERR_NOT_SUPPORTED, operation, nullptr,
									 "the table has equality delete files, which "
									 "cannot be read yet");
						return DL_ERR_NOT_SUPPORTED;
					}
					if (file.format() != v1::FILE_FORMAT_PARQUET)
					{
						std::string message = "\"" + file.path() + "\" is a " +
							v1::FileFormat_Name(file.format()) +
							" delete file; only Parquet files can be read";

						dl_error_set(DL_ERR_NOT_SUPPORTED, operation, nullptr,
									 message.c_str());
						return DL_ERR_NOT_SUPPORTED;
					}

					auto		found = delete_index.find(file.path());

					if (found != delete_index.end())
						pool.push_back(found->second);
					else
					{
						char	   *path = malloc_string(file.path());

						delete_paths.push_back(path);
						delete_index.emplace(file.path(),
											 static_cast<int>(delete_paths.size()) - 1);
						pool.push_back(static_cast<int>(delete_paths.size()) - 1);
					}
				}

				/*
				 * For each delete file of the batch, the fragment that last
				 * named it, as the size of the plan once that fragment was in
				 * it: a fragment that names one twice is refused.
				 */
				std::vector<size_t> named_by(pool.size(), 0);

				for (const v1::Fragment &fragment : batch.fragments())
				{
					if (fragment.split_start() != 0 ||
						(fragment.has_split_length() &&
						 fragment.split_length() < fragment.file_size()))
					{
						dl_error_set(DL_ERR_NOT_SUPPORTED, operation, nullptr,
									 "the datalake agent planned part of a file, "
									 "which cannot be read yet");
						return DL_ERR_NOT_SUPPORTED;
					}
					if (fragment.format() != v1::FILE_FORMAT_PARQUET)
					{
						std::string message = "\"" + fragment.data_file_path() +
							"\" is a " + v1::FileFormat_Name(fragment.format()) +
							" file; only Parquet files can be read";

						dl_error_set(DL_ERR_NOT_SUPPORTED, operation, nullptr,
									 message.c_str());
						return DL_ERR_NOT_SUPPORTED;
					}

					AgentFragment out = {nullptr, fragment.file_size(),
										 fragment.record_count(), nullptr, 0, nullptr};

					/* Pushed first, so that a failure below still frees it. */
					planned.push_back(out);
					AgentFragment &kept = planned.back();

					kept.path = malloc_string(fragment.data_file_path());
					if (!fragment.partition_json().empty())
						kept.partition_json = malloc_string(fragment.partition_json());
					if (fragment.delete_indexes_size() > 0)
					{
						kept.deletes = static_cast<int *>(
							std::malloc(fragment.delete_indexes_size() * sizeof(int)));
						if (kept.deletes == nullptr)
							throw std::bad_alloc();
						for (int index : fragment.delete_indexes())
						{
							if (index < 0 || index >= static_cast<int>(pool.size()))
							{
								dl_error_set(DL_ERR_INTERNAL, operation, nullptr,
											 "the datalake agent named a delete file "
											 "its batch does not have");
								return DL_ERR_INTERNAL;
							}
							if (named_by[index] == planned.size())
							{
								dl_error_set(DL_ERR_INTERNAL, operation, nullptr,
											 "the datalake agent named the same delete "
											 "file twice for one data file");
								return DL_ERR_INTERNAL;
							}
							named_by[index] = planned.size();
							kept.deletes[kept.ndeletes++] = pool[index];
						}
					}
				}
				return DL_OK;
			});
	});

	if (rc == DL_OK)
	{
		plan->fragments = static_cast<AgentFragment *>(
			std::malloc(std::max<size_t>(planned.size(), 1) * sizeof(AgentFragment)));
		plan->delete_paths = static_cast<char **>(
			std::malloc(std::max<size_t>(delete_paths.size(), 1) * sizeof(char *)));
		if (plan->fragments == nullptr || plan->delete_paths == nullptr)
		{
			std::free(plan->fragments);
			std::free(plan->delete_paths);
			*plan = AgentPlan{nullptr, 0, nullptr, 0};
			dl_error_set(DL_ERR_INTERNAL, operation, nullptr,
						 "out of memory in the datalake agent client");
			rc = DL_ERR_INTERNAL;
		}
		else
		{
			if (!planned.empty())
				std::memcpy(plan->fragments, planned.data(),
							planned.size() * sizeof(AgentFragment));
			plan->nfragments = static_cast<int>(planned.size());
			if (!delete_paths.empty())
				std::memcpy(plan->delete_paths, delete_paths.data(),
							delete_paths.size() * sizeof(char *));
			plan->ndelete_paths = static_cast<int>(delete_paths.size());
			return DL_OK;
		}
	}
	for (AgentFragment &fragment : planned)
	{
		std::free(fragment.path);
		std::free(fragment.partition_json);
		std::free(fragment.deletes);
	}
	for (char *path : delete_paths)
		std::free(path);
	return rc;
}

extern "C" void
AgentRpcFreePlan(AgentPlan *plan)
{
	if (plan == nullptr)
		return;
	for (int i = 0; i < plan->nfragments; i++)
	{
		std::free(plan->fragments[i].path);
		std::free(plan->fragments[i].partition_json);
		std::free(plan->fragments[i].deletes);
	}
	for (int i = 0; i < plan->ndelete_paths; i++)
		std::free(plan->delete_paths[i]);
	std::free(plan->fragments);
	std::free(plan->delete_paths);
	*plan = AgentPlan{nullptr, 0, nullptr, 0};
}

extern "C" void
AgentRpcFreeTable(AgentTable *table)
{
	if (table == nullptr)
		return;
	std::free(table->metadata_location);
	std::free(table->table_uuid);
	table->metadata_location = nullptr;
	table->table_uuid = nullptr;
}

extern "C" int
AgentRpcChannelCount(void)
{
	return static_cast<int>(channels.size());
}

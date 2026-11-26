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

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <new>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <google/protobuf/wire_format_lite.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/grpcpp.h>

#include "iceberg_catalog.grpc.pb.h"

#include "meta/engine_agent/agent_rpc.h"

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
 * A call that has been cancelled is still waited for until gRPC is done with
 * it, since it refers to memory that would otherwise go away underneath it.
 * gRPC ends a cancelled call at once; if one is still not over after this
 * long, the server log is told, and again at every multiple of it.
 */
constexpr int kStuckReportMs = 10000;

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
	/*
	 * The agent has said which contract version it speaks, and it fits.  This
	 * holds as long as the channel does: an agent replaced by one of another
	 * version between two calls, with gRPC reconnecting on its own, is found
	 * out only by the answer to the next call.
	 */
	bool		versions_known = false;
};

/*
 * Allocated once and never freed.  A map destroyed with the other statics at
 * backend exit would destroy its channels after gRPC's own statics may
 * already be gone, and with no signals blocked; leaving them to the exit
 * costs nothing, since the process is going away.
 */
std::map<std::string, std::shared_ptr<AgentChannel>> &channels =
	*new std::map<std::string, std::shared_ptr<AgentChannel>>();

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
	 *
	 * A call that changes something (`changes`) goes only to an agent whose
	 * version is known to fit.  An agent that left its versions off the health
	 * answer, or has no health service, is checked on its first business
	 * answer -- after the call has run.  For a read that is harmless; a
	 * CreateTable or DropTable would by then have been applied by an agent
	 * whose answer this client goes on to reject.
	 */
	DlErrCode Connect(const char *operation, bool changes = false)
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
		{
			DlErrCode	rc = Handshake();

			if (rc != DL_OK)
				return rc;
		}

		if (changes && !entry_->versions_known)
		{
			std::string message = std::string("the datalake agent at ") +
				call_->endpoint + " has not said which contract version it " +
				"speaks, and a change is sent only to an agent whose version is " +
				"known to fit; this client speaks version " + kClientVersion;

			dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "version unknown",
						 message.c_str());
			return DL_ERR_NOT_SUPPORTED;
		}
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
							 true, &entry_->versions_known);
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

	void Prepare(grpc::ClientContext *context)
	{
		/* A retry keeps the deadline of the RPC it repeats. */
		if (!retrying_)
			deadline_ = std::chrono::system_clock::now() +
				std::chrono::milliseconds(call_->timeout_ms);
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
		Clock::time_point abandoned;
		bool		abandoning = false;
		void	   *tag;
		bool		ok;

		stuck_reports_ = 0;
		for (;;)
		{
			auto		result = queue->AsyncNext(&tag, &ok,
												  std::chrono::system_clock::now() +
												  std::chrono::milliseconds(kPollMs));

			if (result != grpc::CompletionQueue::TIMEOUT)
				break;

			/*
			 * Signals are let in even while the call is being abandoned, so
			 * that one that ends the process at once (SIGQUIT) still does.
			 */
			signals_.Deliver();
			if (abandoning)
			{
				ReportStuck(abandoned);
				continue;
			}

			if (call_->cancel_requested != nullptr && call_->cancel_requested())
			{
				call_->cancelled = true;
				context->TryCancel();
				abandoning = true;
				abandoned = Clock::now();
			}
			else if (Clock::now() >= backstop)
			{
				context->TryCancel();
				abandoning = true;
				abandoned = Clock::now();
			}
		}

		queue->Shutdown();
		if (!abandoning)
			abandoned = Clock::now();
		for (;;)
		{
			auto		result = queue->AsyncNext(&tag, &ok,
												  std::chrono::system_clock::now() +
												  std::chrono::milliseconds(kPollMs));

			if (result == grpc::CompletionQueue::SHUTDOWN)
				break;
			if (result == grpc::CompletionQueue::TIMEOUT)
			{
				signals_.Deliver();
				ReportStuck(abandoned);
			}
		}
	}

	/*
	 * Tell the server log about a call gRPC has not let go of, at every
	 * kStuckReportMs since `since`.  The log is all there is to tell: nothing
	 * here may raise an error, and returning would leave gRPC writing into
	 * memory that is gone.
	 */
	void ReportStuck(Clock::time_point since)
	{
		auto		waited = std::chrono::duration_cast<std::chrono::milliseconds>(
			Clock::now() - since).count();

		if (waited < (stuck_reports_ + 1) * static_cast<long long>(kStuckReportMs))
			return;
		stuck_reports_++;
		std::fprintf(stderr,
					 "datalake_fdw: gRPC has not released a call to the datalake "
					 "agent at %s for %lld s; still waiting (process %d)\n",
					 call_->endpoint, static_cast<long long>(waited / 1000),
					 static_cast<int>(getpid()));
	}

	/*
	 * Waits kNotReadyRetryMs before an RPC is made again because the agent was
	 * not ready, looking up for a cancel meanwhile.  False, and no retry, when
	 * the deadline would pass first or a cancel came in.
	 */
	bool WaitToRetry()
	{
		if (deadline_ - std::chrono::system_clock::now() <=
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
		if (has_detail && !detail.correlation_id().empty())
			dl_error_set_correlation_id(detail.correlation_id().c_str());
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
	 * leaves off this answer is checked on the first business answer instead,
	 * and until then Connect() sends nothing that changes anything.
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

		rc = CheckVersions(operation, *context, nullptr, false,
						   &entry_->versions_known);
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
	 * them is allowed, because health is exempt.  `known` is set once versions
	 * were found and fit.
	 */
	DlErrCode CheckVersions(const char *operation,
							const grpc::ClientContext &context,
							const v1::ResponseHeader *header, bool required,
							bool *known = nullptr)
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
		{
			if (known != nullptr)
				*known = true;
			return DL_OK;
		}

		dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "version mismatch",
					 message.c_str());
		return DL_ERR_NOT_SUPPORTED;
	}

	/*
	 * Verify a Unix domain socket path before sending credentials over it:
	 * refuse symlinks/non-sockets and sockets owned by an untrusted OS user
	 * (allowing same UID, root, or same GID when not world-writable).
	 *
	 * A path that cannot be examined -- most often because the agent is not
	 * running and its socket is gone -- is reported as an agent that cannot be
	 * reached, and nothing connects to it.  Letting gRPC try would connect by
	 * name to whatever is there by then, and in a shared directory such as
	 * /tmp another user could have put a socket there in between.  Once the
	 * agent's own socket exists, the sticky bit on such a directory keeps
	 * other users from replacing it.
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
		{
			int			err = errno;
			std::string message = std::string("cannot reach the datalake agent at ") +
				call_->endpoint + ": " + std::strerror(err);

			channels.erase(key_);
			dl_error_set(map_status_code(grpc::StatusCode::UNAVAILABLE), operation,
						 status_name(grpc::StatusCode::UNAVAILABLE), message.c_str());
			return map_status_code(grpc::StatusCode::UNAVAILABLE);
		}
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
	/* When the RPC in flight must be over; a not-ready retry keeps it. */
	std::chrono::system_clock::time_point deadline_;
	bool		retrying_ = false;
	bool		uds_ = true;
	/* How many times ReportStuck() has written to the log for this call. */
	long long	stuck_reports_ = 0;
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
		return DL_OK;
	});
}

extern "C" DlErrCode
AgentRpcCreateTable(AgentCall *call, const AgentTableRef *ref,
					const char *schema_json, AgentTable *out)
{
	const char *operation = "CreateTable";

	return guarded(operation, [&]() -> DlErrCode {
		Session		session(call);
		v1::CreateTableRequest request;
		v1::CreateTableResponse response;
		DlErrCode	rc;

		out->metadata_location = nullptr;
		out->table_uuid = nullptr;
		if ((rc = fill_request(operation, ref, &request)) != DL_OK)
			return rc;

		/*
		 * The schema goes as Iceberg's JSON text, which the agent parses as
		 * Iceberg does.  An empty schema creates a zero-column schema.
		 */
		if (schema_json != nullptr && schema_json[0] != '\0')
			request.mutable_schema()->set_json(schema_json);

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

		if ((rc = session.Connect(operation, true)) != DL_OK)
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
			(rc = session.Connect(operation, true)) != DL_OK)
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

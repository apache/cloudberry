# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# contrib/datalake_fdw/Makefile

MODULE_big = datalake_fdw

# A second extension, so that installing datalake_fdw does not put the test
# entry points in a production database.  One library, so they reach internals.
EXTENSION = datalake_fdw datalake_fdw_test
DATA = datalake_fdw--1.0.sql datalake_fdw_test--1.0.sql

OBJS = \
	src/am_iceberg/pg_iceberg_am_handler.o \
	src/am_iceberg/pg_iceberg_extensible.o \
	src/am_iceberg/pg_iceberg_ddl.o \
	src/am_iceberg/pg_iceberg_options.o \
	src/am_iceberg/pg_iceberg_guc.o \
	src/am_iceberg/pg_iceberg_reject.o \
	src/am_iceberg/pg_iceberg_schema.o \
	src/am_iceberg/pg_iceberg_modify.o \
	src/am_iceberg/pg_iceberg_data_writer.o \
	src/am_iceberg/pg_iceberg_delete_writer.o \
	src/am_iceberg/pg_iceberg_tracker.o \
	src/am_iceberg/pg_iceberg_dispatch.o \
	src/am_iceberg/pg_iceberg_scan.o \
	src/am_iceberg/pg_iceberg_partition.o \
	src/iceberg_catalog_fdw/iceberg_catalog_fdw.o \
	src/iceberg_catalog_fdw/iceberg_catalog_option.o \
	src/iceberg_volume_fdw/iceberg_volume_fdw.o \
	src/iceberg_volume_fdw/iceberg_volume_option.o \
	src/meta/meta_engine_registry.o \
	src/meta/meta_engine_init.o \
	src/meta/engine_stub/stub_engine.o \
	src/meta/engine_builtin/builtin_catalog.o \
	src/meta/engine_agent/agent_engine.o \
	src/format/format_registry.o \
	src/format/arrow_support.o \
	src/format/arrow_memory_pool.o \
	src/format/arrow_builder.o \
	src/format/arrow_decode.o \
	src/format/decimal.o \
	src/format/parquet/parquet_format.o \
	src/format/parquet/parquet_read.o \
	src/format/parquet/parquet_write.o \
	src/common/dl_err.o \
	src/common/dl_resource.o \
	src/common/dl_option_util.o \
	src/common/parser_option.o \
	src/common/file_system_wrapper.o \
	src/common/local_file_system.o \
	src/common/s3_file_system.o \
	src/common/backend_registry.o \
	src/test/storage_bad_registration.o \
	src/test/datalake_fdw_test.o \
	src/test/meta_engine_test.o

HEADERS = \
	src/common/storage_backend.h \
	src/common/storage_backend_register.h \
	src/common/datalake_location.h \
	src/common/dl_kv.h \
	src/common/dl_err.h

# libparquet is written in terms of Arrow's types, so linking one links both.
PKG_CONFIG ?= pkg-config
ARROW_MODULES = arrow parquet
HAVE_ARROW := $(shell $(PKG_CONFIG) --exists $(ARROW_MODULES) 2>/dev/null && echo yes)
# Without the filter, whichever C++ standard Arrow's .pc file names wins: these
# land in CPPFLAGS, which pgxs.mk puts after CXXFLAGS on the command line.  The
# Arrow project's own packages say -std=c++11, and their headers then fail to
# compile against themselves.
ARROW_CPPFLAGS := $(filter-out -std=%,\
	$(shell $(PKG_CONFIG) --cflags $(ARROW_MODULES) 2>/dev/null))
ARROW_LIBS := $(shell $(PKG_CONFIG) --libs $(ARROW_MODULES) 2>/dev/null)

# Arrow 23 moved its headers to C++20 (std::span, std::bit_width); older ones
# are written for C++17, which every compiler this builds with has.  C++20
# deprecates ++ and -- on a volatile, and the server's own headers do that
# (HOLD_INTERRUPTS in miscadmin.h), so that one warning is not ours to fix.
ARROW_VERSION_MAJOR := $(firstword $(subst ., ,\
	$(shell $(PKG_CONFIG) --modversion arrow 2>/dev/null)))
ifeq ($(shell test "0$(ARROW_VERSION_MAJOR)" -ge 23 && echo yes),yes)
DL_CXX_STD = -std=c++20 -Wno-volatile
else
DL_CXX_STD = -std=c++17
endif

# This has to refuse at parse time.  A recipe hung off `all` would run after
# pgxs.mk's own all-lib, so the compiler would fail on a missing arrow/api.h
# first and this would never be reached.  Not for the clean targets, because
# contrib/Makefile recurses here for those even when the module is not
# configured in.
ifneq ($(HAVE_ARROW),yes)
ifeq ($(filter clean distclean maintainer-clean,$(MAKECMDGOALS)),)
$(error datalake_fdw needs the Apache Arrow and Parquet C++ libraries, and \
pkg-config found neither "arrow" nor "parquet".  They are libarrow-devel and \
parquet-libs-devel on Rocky and RHEL, libarrow-dev and libparquet-dev on \
Debian and Ubuntu)
endif
endif

# The AWS SDK for C++, which the s3 backend is built on.  No distribution
# packages it, so it is found by prefix rather than by pkg-config: either the
# one named on the command line, or the usual places a hand-built one lands.
# Without it the module still builds, and opening an s3:// location is what
# reports that it was left out.
AWS_SDK_SEARCH = /usr/local /opt/datalake
ifeq ($(origin AWS_SDK_PREFIX),undefined)
AWS_SDK_PREFIX := $(firstword $(foreach d,$(AWS_SDK_SEARCH),\
	$(if $(wildcard $(d)/include/aws/s3/S3Client.h),$(d))))
else
# Named explicitly and wrong is a mistake to report, not to work around.
ifeq ($(wildcard $(AWS_SDK_PREFIX)/include/aws/s3/S3Client.h),)
ifeq ($(filter clean distclean maintainer-clean,$(MAKECMDGOALS)),)
$(error AWS_SDK_PREFIX=$(AWS_SDK_PREFIX) has no include/aws/s3/S3Client.h)
endif
endif
endif

ifneq ($(AWS_SDK_PREFIX),)
AWS_SDK_CPPFLAGS = -DDL_HAVE_AWS_SDK -I$(AWS_SDK_PREFIX)/include
# One group, because these static archives refer to each other both ways.
# -Bstatic, because a prefix that also holds shared SDK libraries would
# otherwise bind those, and this module promises to add no runtime dependency
# beyond the system libraries the SDK itself needs.
AWS_SDK_LIBS = -L$(AWS_SDK_PREFIX)/lib64 -L$(AWS_SDK_PREFIX)/lib \
	-Wl,-Bstatic \
	-Wl,--start-group \
	-laws-cpp-sdk-s3 -laws-cpp-sdk-core \
	-laws-crt-cpp -laws-c-s3 -laws-c-auth -laws-c-http -laws-c-io \
	-laws-c-cal -laws-c-compression -laws-c-mqtt -laws-c-event-stream \
	-laws-c-sdkutils -laws-c-common -laws-checksums -ls2n \
	-Wl,--end-group \
	-Wl,-Bdynamic \
	-lssl -lcrypto -lz -lcurl
else
AWS_SDK_CPPFLAGS =
AWS_SDK_LIBS =
ifeq ($(filter clean distclean maintainer-clean,$(MAKECMDGOALS)),)
$(info NOTICE: the AWS SDK for C++ was not found in $(AWS_SDK_SEARCH), so \
datalake_fdw is being built without the s3 storage backend.  Point \
AWS_SDK_PREFIX at an installed SDK to build with it.)
endif
endif

# gRPC, which the agent engine reaches the datalake agent through.  Found by
# pkg-config, with the protoc and plugin that go with it, and the contract it
# is generated from: contrib/datalake_agent/proto, beside this directory, plus
# fragment.proto from this module's own meta/.  Nothing generated is committed;
# the stubs are made here, at build time, the way the agent makes its own.
#
# Without gRPC the module still builds, and the agent engine is still the one
# registered: every call to it then reports that it was left out, the way an
# s3:// location does without the AWS SDK.  DATALAKE_GRPC=yes makes a missing
# gRPC an error instead, and DATALAKE_GRPC=no builds without it on purpose.
DATALAKE_GRPC ?= auto
# srcdir is not defined until pgxs.mk is included, and this is decided before.
DL_MAKEFILE_DIR := $(patsubst %/,%,$(dir $(abspath $(lastword $(MAKEFILE_LIST)))))
DATALAKE_PROTO_DIR ?= $(DL_MAKEFILE_DIR)/../datalake_agent/proto
PROTOC ?= protoc
ifndef GRPC_CPP_PLUGIN
GRPC_CPP_PLUGIN := $(shell command -v grpc_cpp_plugin 2>/dev/null)
endif
GRPC_GEN_DIR = src/meta/engine_agent/generated
FAKE_AGENT_DIR = test/fake_agent
FAKE_AGENT = $(FAKE_AGENT_DIR)/fake_agent

ifneq ($(DATALAKE_GRPC),no)
HAVE_GRPC := $(shell $(PKG_CONFIG) --exists grpc++ protobuf 2>/dev/null && \
	command -v $(PROTOC) >/dev/null 2>&1 && test -n "$(GRPC_CPP_PLUGIN)" && \
	test -f $(DATALAKE_PROTO_DIR)/iceberg_catalog.proto && echo yes)
endif

ifeq ($(filter clean distclean maintainer-clean,$(MAKECMDGOALS)),)
ifeq ($(DATALAKE_GRPC)$(HAVE_GRPC),yes)
$(error DATALAKE_GRPC=yes, but gRPC is not usable here: this needs pkg-config \
to find grpc++ and protobuf, protoc and grpc_cpp_plugin on the PATH, and the \
contract in $(DATALAKE_PROTO_DIR).  They are grpc-devel, grpc-plugins, \
protobuf-devel and protobuf-compiler on Rocky and RHEL (EPEL and CRB))
endif
ifneq ($(DATALAKE_GRPC),no)
ifneq ($(HAVE_GRPC),yes)
$(info NOTICE: gRPC was not found, so datalake_fdw is being built without the \
client for the datalake agent.  Install grpc++, protobuf, protoc and \
grpc_cpp_plugin to build with it.)
endif
endif
endif

ifeq ($(HAVE_GRPC),yes)
GRPC_PROTOS = common fragment iceberg_catalog
GRPC_GEN_SRCS = $(patsubst %,$(GRPC_GEN_DIR)/%.pb.cc,$(GRPC_PROTOS)) \
	$(GRPC_GEN_DIR)/iceberg_catalog.grpc.pb.cc
GRPC_GEN_OBJS = $(GRPC_GEN_SRCS:.cc=.o)
OBJS += src/meta/engine_agent/agent_rpc.o $(GRPC_GEN_OBJS)
GRPC_CPPFLAGS := -DDL_HAVE_GRPC -I$(GRPC_GEN_DIR) $(filter-out -std=%,\
	$(shell $(PKG_CONFIG) --cflags grpc++ protobuf 2>/dev/null))
GRPC_LIBS := $(shell $(PKG_CONFIG) --libs grpc++ protobuf 2>/dev/null)
else
GRPC_CPPFLAGS :=
GRPC_LIBS :=
endif

# Use the documented PGXS knobs: pgxs.mk appends these AFTER the flags configure
# chose, so optimization/warning settings survive.  A pre-include
# "override CFLAGS +=" would give CFLAGS override origin and silently discard
# Makefile.global's own "CFLAGS = @CFLAGS@" assignment.
PG_CFLAGS = -fvisibility=hidden
PG_CXXFLAGS = -fvisibility=hidden -fvisibility-inlines-hidden $(DL_CXX_STD)
PG_CPPFLAGS = -I$(srcdir)/src $(ARROW_CPPFLAGS) $(AWS_SDK_CPPFLAGS) $(GRPC_CPPFLAGS)

# The regression cases live with the rest of the test material rather than in a
# second place of their own; pg_regress is pointed at them.  REGRESS_OPTS is
# expanded after the --inputdir that Makefile.global supplies, so this wins.
#
# _PG_init refuses to run outside shared_preload_libraries, so any server used
# to test this module has to be started with it.  For an in-tree "make check"
# that is what the temp-config supplies.  For "make installcheck" -- which is
# what CI runs, against a cluster created with the library already preloaded --
# pg_regress ignores it.  Note that "make check" exists in-tree only; under PGXS
# pgxs.mk refuses the target outright.
REGRESS = iceberg_am_ddl iceberg_am_reject iceberg_am_acl iceberg_am_builtin iceberg_am_partition
REGRESS_OPTS = --temp-config=$(srcdir)/datalake_fdw.conf \
	--inputdir=$(srcdir)/test/automation/sqlrepo/smoke/iceberg_am

# A second category, and pg_regress takes one --inputdir, so it is a second run.
FORMAT_PARQUET_REGRESS = parquet_roundtrip
FORMAT_PARQUET_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/format_parquet
STORAGE_LOCAL_REGRESS = storage_local
STORAGE_LOCAL_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/storage_local
# The s3 category needs a service to talk to, so it runs where one is named.
STORAGE_S3_REGRESS = storage_s3
# Thousands of requests, so it runs where someone asked for it rather than on
# every build; CI does, a local gate does not.
ifneq ($(DATALAKE_TEST_S3_PAGINATION),)
STORAGE_S3_REGRESS += storage_s3_pagination
endif
STORAGE_S3_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/storage_s3
# One body of storage behaviour, run against each backend that can be reached.
STORAGE_CONFORMANCE_REGRESS = conformance_file conformance_dltest volume_resolve
STORAGE_CONFORMANCE_S3_REGRESS = conformance_s3
STORAGE_CONFORMANCE_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/storage_conformance
# One body of metadata engine behaviour, run against each engine.  The stub is
# always there.  The agent half needs the gRPC client, and something to talk
# to: the test agent under test/fake_agent, started around the run, or a real
# agent named by DATALAKE_TEST_AGENT_ENDPOINT for the conformance body and,
# with DATALAKE_TEST_AGENT_PID, for the plumbing.
META_CONFORMANCE_REGRESS = meta_conformance_stub
ifeq ($(HAVE_GRPC),yes)
META_AGENT_REGRESS = meta_conformance_agent agent_plumbing
# The plumbing again, against a real agent, which the run stops and resumes to
# make slow; so it needs to be told which process that is.
ifneq ($(DATALAKE_TEST_AGENT_ENDPOINT),)
ifneq ($(DATALAKE_TEST_AGENT_PID),)
META_AGENT_REGRESS += agent_real_plumbing
endif
# The lifecycle by metadata location, which a real agent serves and the
# test agent does not; it needs an S3 service for the tables it creates.
ifneq ($(DATALAKE_TEST_S3_ENDPOINT),)
META_AGENT_REGRESS += agent_location
endif
endif
else
META_AGENT_REGRESS = agent_without_grpc
endif
META_CONFORMANCE_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/meta_conformance

EXTRA_CLEAN = exports_darwin.list exports.map $(GRPC_GEN_DIR) $(FAKE_AGENT) \
	$(FAKE_AGENT_DIR)/generated

# Keep the aggregate target as make's default goal.
all:

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/datalake_fdw
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# The one file that reads the extras of a segment's 'y' message, which libpq
# keeps in its internal header -- installed under includedir_internal, and
# found in the source tree otherwise.  It includes libpq-fe.h by name.  Its
# bitcode, which a server built with LLVM has made too, needs the same.
ifdef USE_PGXS
src/am_iceberg/pg_iceberg_dispatch.o src/am_iceberg/pg_iceberg_dispatch.bc: \
	override CPPFLAGS += -I$(includedir_internal) -I$(includedir)
else
src/am_iceberg/pg_iceberg_dispatch.o src/am_iceberg/pg_iceberg_dispatch.bc: \
	override CPPFLAGS += -I$(libpq_srcdir)
endif

# Everything below needs variables that Makefile.global defines (PORTNAME), and
# SHLIB_LINK additions still apply because the link recipe expands it when it
# runs.

# Shared libraries are linked with $(CC) (see src/Makefile.shlib COMPILER), so a
# module containing C++ translation units must pull in the C++ runtime itself.
SHLIB_LINK += -lstdc++ $(ARROW_LIBS) $(AWS_SDK_LIBS) $(GRPC_LIBS)

# The export list is the single place that decides what stays visible -- which
# now also means none of Arrow's symbols become symbols this module offers.
ifeq ($(PORTNAME), darwin)
EXPORT_LIST = exports_darwin.list
SHLIB_LINK += -Wl,-exported_symbols_list,exports_darwin.list

exports_darwin.list: exports.txt
	sed -e '/^[[:space:]]*#/d' -e '/^[[:space:]]*$$/d' -e 's/^/_/' $< > $@
else
EXPORT_LIST = exports.map
SHLIB_LINK += -Wl,--version-script=exports.map -Wl,--exclude-libs,ALL

exports.map: exports.txt
	{ echo '{ global:'; sed -e '/^[[:space:]]*#/d' -e '/^[[:space:]]*$$/d' -e 's/$$/;/' $<; echo 'local: *; };'; } > $@
endif

all: $(EXPORT_LIST)
$(shlib): $(EXPORT_LIST)

# A backend in a library of its own, which the regression suite preloads and a
# production server never has.  It is a module rather than another object here
# because that is the only way it can prove what it exists to prove: that a
# backend outside this library, built against the installed headers alone, can
# register and be used.  Its cases -- storage_local and conformance_dltest --
# therefore need it in shared_preload_libraries beside datalake_fdw.
#
# The module shares this library's headers, so it is compiled to the same C++
# standard; it is handed down rather than chosen twice.
DLTEST_MAKE = $(MAKE) -C dltest $(if $(USE_PGXS),USE_PGXS=1 PG_CONFIG=$(PG_CONFIG),) \
	DL_CXX_STD='$(DL_CXX_STD)'

all: dltest-all
install: dltest-install
clean distclean maintainer-clean: dltest-clean

# The "+" marks these as recursive: make looks for $(MAKE) in the recipe text
# to decide whether to hand down the jobserver, and it is behind a variable
# here, so without it a parallel build warns and drops to -j1.
dltest-all:
	+$(DLTEST_MAKE) all

# After dltest-all, not beside it: install also depends on all, and under -j
# the two recursive makes would otherwise build the same objects at once.
dltest-install: dltest-all
	+$(DLTEST_MAKE) install

dltest-clean:
	+$(DLTEST_MAKE) clean

.PHONY: dltest-all dltest-install dltest-clean

# Hung off check and installcheck so that both get both categories.  REGRESS_OPTS
# has to come along: pgxs.mk is where --dbname=$(CONTRIB_TESTDB) is added to it,
# and without that pg_regress falls back to "regression" -- which it DROPs and
# recreates, taking the core suite's database with it.  The second --inputdir
# wins over the one in REGRESS_OPTS.  submake and REGRESS_PREP are the same
# prerequisites pgxs.mk gives its own targets, so that a parallel make cannot
# start pg_regress before it has been built.
# Each category is a separate pg_regress run against the same database, so
# they have to go one at a time: "make -j" would otherwise start both, and
# two runs creating the same extension in the same database race.  The
# categories are chained through their prerequisites rather than listed side
# by side, which is what keeps the order under a parallel make.
installcheck: installcheck-builtin-concurrent

# Two writers racing for one Builtin table's pointer: two sessions, one held
# open across the other's statement, which only a script can drive here.
installcheck-builtin-concurrent: installcheck-meta
	bash $(srcdir)/test/automation/sqlrepo/smoke/iceberg_am/builtin_concurrent.sh

.PHONY: installcheck-builtin-concurrent

# Builtin tables end to end, against the agent and an S3 service.  Not part
# of installcheck: it needs a cluster that registered the agent itself, where
# everything else above needs one that registered the stub in its place.
BUILTIN_AGENT_REGRESS = builtin_agent builtin_agent_rw builtin_agent_dml \
	builtin_agent_partition
BUILTIN_AGENT_INPUTDIR = $(srcdir)/test/automation/sqlrepo/smoke/builtin_agent

installcheck-builtin-agent: submake $(REGRESS_PREP)
ifeq ($(HAVE_GRPC),yes)
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(BUILTIN_AGENT_INPUTDIR) $(BUILTIN_AGENT_REGRESS)
	bash $(BUILTIN_AGENT_INPUTDIR)/insert_concurrent.sh
	bash $(BUILTIN_AGENT_INPUTDIR)/dml_concurrent.sh
else
	@echo "NOTICE: built without gRPC, skipping the Builtin tests against the agent"
endif

.PHONY: installcheck-builtin-agent

installcheck-format-parquet: submake $(REGRESS_PREP)
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(FORMAT_PARQUET_INPUTDIR) $(FORMAT_PARQUET_REGRESS)

.PHONY: installcheck-format-parquet

installcheck-storage-local: submake $(REGRESS_PREP) installcheck-format-parquet
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_LOCAL_INPUTDIR) $(STORAGE_LOCAL_REGRESS)

.PHONY: installcheck-storage-local

installcheck-storage-s3: submake $(REGRESS_PREP) installcheck-storage-local
ifeq ($(DATALAKE_TEST_S3_ENDPOINT),)
	@echo "NOTICE: DATALAKE_TEST_S3_ENDPOINT is not set, skipping the s3 storage tests"
else
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_S3_INPUTDIR) $(STORAGE_S3_REGRESS)
endif

.PHONY: installcheck-storage-s3

installcheck-storage-conformance: submake $(REGRESS_PREP) installcheck-storage-s3
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_CONFORMANCE_INPUTDIR) $(STORAGE_CONFORMANCE_REGRESS)
ifneq ($(DATALAKE_TEST_S3_ENDPOINT),)
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_CONFORMANCE_INPUTDIR) $(STORAGE_CONFORMANCE_S3_REGRESS)
endif

.PHONY: installcheck-storage-conformance

# The test agents are started for the run and stopped after it whatever the
# outcome, so a failed run does not leave them holding their sockets.
FAKE_AGENTS = $(srcdir)/$(FAKE_AGENT_DIR)/fake_agents.sh

installcheck-meta: submake $(REGRESS_PREP) installcheck-storage-conformance \
	$(if $(filter yes,$(HAVE_GRPC)),$(FAKE_AGENT))
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_CONFORMANCE_REGRESS)
ifeq ($(HAVE_GRPC),yes)
	$(FAKE_AGENTS) start $(FAKE_AGENT)
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_AGENT_REGRESS); \
	status=$$?; $(FAKE_AGENTS) stop; exit $$status
else
	$(pg_regress_installcheck) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_AGENT_REGRESS)
endif

.PHONY: installcheck-meta

ifeq ($(HAVE_GRPC),yes)
# The client stubs, generated from the contract.  One stamp stands for every
# file protoc writes, so that a parallel make runs it once.  The contract uses
# proto3 optional fields, which protoc 3.12 to 3.14 -- Rocky 9 ships 3.14 --
# compile only when asked to; later versions accept the flag and ignore it.
$(GRPC_GEN_DIR)/.stamp: $(DATALAKE_PROTO_DIR)/common.proto \
		$(DATALAKE_PROTO_DIR)/iceberg_catalog.proto $(srcdir)/src/meta/fragment.proto
	@mkdir -p $(GRPC_GEN_DIR)
	$(PROTOC) --experimental_allow_proto3_optional \
		-I$(DATALAKE_PROTO_DIR) -I$(srcdir)/src/meta \
		--cpp_out=$(GRPC_GEN_DIR) --grpc_out=$(GRPC_GEN_DIR) \
		--plugin=protoc-gen-grpc=$(GRPC_CPP_PLUGIN) \
		common.proto fragment.proto iceberg_catalog.proto
	@touch $@

$(GRPC_GEN_SRCS): $(GRPC_GEN_DIR)/.stamp ;
src/meta/engine_agent/agent_rpc.o: $(GRPC_GEN_DIR)/.stamp

# Generated code is not ours to fix, so its warnings are not shown.
$(GRPC_GEN_DIR)/%.o: $(GRPC_GEN_DIR)/%.cc
	$(CXX) $(CXXFLAGS) $(CPPFLAGS) -w -c -o $@ $<

# A server built with LLVM has PGXS make each object's bitcode as well, and
# its rules make that only from a .c or a .cpp.  The bitcode is compiled the
# way PGXS compiles C++ bitcode, in the standard the objects are.
$(GRPC_GEN_DIR)/%.bc: $(GRPC_GEN_DIR)/%.cc
	$(COMPILE.cxx.bc) $(DL_CXX_STD) -w -o $@ $<
src/meta/engine_agent/agent_rpc.bc: $(GRPC_GEN_DIR)/.stamp

# The test agent: never installed, built only for installcheck.  It links the
# same generated contract, and a health service of its own.
$(FAKE_AGENT_DIR)/generated/.stamp: $(srcdir)/$(FAKE_AGENT_DIR)/health.proto
	@mkdir -p $(FAKE_AGENT_DIR)/generated
	$(PROTOC) -I$(srcdir)/$(FAKE_AGENT_DIR) \
		--cpp_out=$(FAKE_AGENT_DIR)/generated --grpc_out=$(FAKE_AGENT_DIR)/generated \
		--plugin=protoc-gen-grpc=$(GRPC_CPP_PLUGIN) health.proto
	@touch $@

$(FAKE_AGENT): $(srcdir)/$(FAKE_AGENT_DIR)/fake_agent.cpp $(GRPC_GEN_OBJS) \
		$(FAKE_AGENT_DIR)/generated/.stamp
	$(CXX) $(DL_CXX_STD) -g -O1 -w -I$(GRPC_GEN_DIR) -I$(FAKE_AGENT_DIR)/generated \
		$(filter-out -std=%,$(shell $(PKG_CONFIG) --cflags grpc++ protobuf)) \
		-o $@ $< $(FAKE_AGENT_DIR)/generated/health.pb.cc \
		$(FAKE_AGENT_DIR)/generated/health.grpc.pb.cc $(GRPC_GEN_OBJS) \
		$(GRPC_LIBS) -lpthread
endif

# "make check" is in-tree only -- under PGXS pgxs.mk refuses the target -- and
# it is the only run that supplies the temp-config that preloads this module.
ifndef USE_PGXS
# Chained for the same reason as installcheck above, and here it matters more:
# every category would otherwise start its own temp instance in ./tmp_check.
check: check-meta

check-format-parquet: submake $(REGRESS_PREP)
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(FORMAT_PARQUET_INPUTDIR) $(FORMAT_PARQUET_REGRESS)

.PHONY: check-format-parquet

check-storage-local: submake $(REGRESS_PREP) check-format-parquet
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_LOCAL_INPUTDIR) $(STORAGE_LOCAL_REGRESS)

.PHONY: check-storage-local

check-storage-s3: submake $(REGRESS_PREP) check-storage-local
ifeq ($(DATALAKE_TEST_S3_ENDPOINT),)
	@echo "NOTICE: DATALAKE_TEST_S3_ENDPOINT is not set, skipping the s3 storage tests"
else
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_S3_INPUTDIR) $(STORAGE_S3_REGRESS)
endif

.PHONY: check-storage-s3

check-storage-conformance: submake $(REGRESS_PREP) check-storage-s3
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_CONFORMANCE_INPUTDIR) $(STORAGE_CONFORMANCE_REGRESS)
ifneq ($(DATALAKE_TEST_S3_ENDPOINT),)
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(STORAGE_CONFORMANCE_INPUTDIR) $(STORAGE_CONFORMANCE_S3_REGRESS)
endif

.PHONY: check-storage-conformance

check-meta: submake $(REGRESS_PREP) check-storage-conformance \
	$(if $(filter yes,$(HAVE_GRPC)),$(FAKE_AGENT))
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_CONFORMANCE_REGRESS)
ifeq ($(HAVE_GRPC),yes)
	$(FAKE_AGENTS) start $(FAKE_AGENT)
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_AGENT_REGRESS); \
	status=$$?; $(FAKE_AGENTS) stop; exit $$status
else
	$(pg_regress_check) $(REGRESS_OPTS) \
		--inputdir=$(META_CONFORMANCE_INPUTDIR) $(META_AGENT_REGRESS)
endif

.PHONY: check-meta
endif

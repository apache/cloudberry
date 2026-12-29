# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

MODULE_big = catalogless
OBJS = src/init.o src/nodes.o src/registry.o src/storage.o src/parse.o \
	src/scan.o src/execution.o src/utility.o
EXTENSION = catalogless
DATA = catalogless--1.0.sql
PGFILEDESC = "catalogless - session-local distributed temporary results"
PG_CPPFLAGS = -I$(srcdir)/include
REGRESS = catalogless_extension catalogless_temp catalogless_security catalogless_readonly \
	catalogless_subxact catalogless_workfiles catalogless_session \
	catalogless_relation catalogless_orca
REGRESS_OPTS = --load-extension=catalogless

ifdef USE_PGXS
PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = gpcontrib/catalogless
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

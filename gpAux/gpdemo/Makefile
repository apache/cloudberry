# ----------------------------------------------------------------------
# Makefile for Apache Cloudberry Demo
# ----------------------------------------------------------------------

#
# INCLUDES
#

top_builddir = ../..
-include $(top_builddir)/src/Makefile.global

# Cloudberry: demo_cluster.sh creates the gpfdists certificates when gpfdist
# and OpenSSL are built.  Pass the configure results it checks; make does not
# put Makefile variables in the environment of a recipe unless exported.
export enable_gpfdist
export with_ssl

SHELL := /usr/bin/env bash

all:
	$(MAKE) clean
	$(MAKE) check
	$(MAKE) create-demo-cluster
	$(MAKE) probe

cluster create-demo-cluster:
	@source gpdemo-defaults.sh && ./demo_cluster.sh
	@echo ""

probe:
	@source gpdemo-defaults.sh && ./probe_config.sh
	@echo ""

check:
	@source gpdemo-defaults.sh && ./demo_cluster.sh -c
	@echo ""

clean destroy-demo-cluster:
	@echo "======================================================================"
	@echo "Deleting cluster.... "
	@echo "======================================================================"
	@source gpdemo-defaults.sh && ./demo_cluster.sh -d
	@echo ""

.PHONY: all cluster create-demo-cluster create-segwalrep-cluster probe clean check clean destroy-demo-cluster

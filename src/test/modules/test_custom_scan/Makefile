# src/test/modules/test_custom_scan/Makefile

MODULE_big = test_custom_scan
OBJS = \
	$(WIN32RES) \
	test_custom_scan.o
PGFILEDESC = "test_custom_scan - plan nodes below a custom scan"

REGRESS = test_custom_scan

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_custom_scan
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

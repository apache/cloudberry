# src/test/modules/test_parse_relation_hooks/Makefile

MODULE_big = test_parse_relation_hooks
OBJS = \
	$(WIN32RES) \
	test_parse_relation_hooks.o
PGFILEDESC = "test_parse_relation_hooks - test parser relation providers"

REGRESS = test_parse_relation_hooks

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_parse_relation_hooks
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

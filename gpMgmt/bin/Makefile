# gpMgmt/bin/Makefile

default: install

top_builddir=../..
ifneq "$(wildcard $(top_builddir)/src/Makefile.global)" ""
include $(top_builddir)/src/Makefile.global
endif

SUBDIRS = stream gpcheckcat_modules gpconfig_modules gpssh_modules gppylib lib
SUBDIRS += ifaddrs

$(recurse)

PROGRAMS= analyzedb gpactivatestandby gpaddmirrors gpcheckcat gpcheckperf \
	gpcheckresgroupimpl gpconfig gpdeletesystem gpexpand gpshrink gpinitstandby \
	gpinitsystem gpload gpload.py gplogfilter gpmovemirrors \
	gppkg gprecoverseg gpreload gpsync gpsd gpssh gpssh-exkeys gpstart \
	gpstate gpstop minirepro gpmemwatcher gpmemreport gpdemo gpdirtableload \
	gpcheckresgroupv2impl

	GPDEMO_LIBS = gpdemo-defaults.sh lalshell generate_certs.sh demo_cluster.sh \
					probe_config.sh README

installdirs:
	$(MKDIR_P) '$(DESTDIR)$(bindir)/lib'
	$(MKDIR_P) '$(DESTDIR)$(bindir)/lib/gpdemo'

installprograms: installdirs
	for file in $(PROGRAMS); do \
		$(INSTALL_SCRIPT) $$file '$(DESTDIR)$(bindir)/'$$file ; \
		$(PERL) $(top_builddir)/putversion '$(DESTDIR)$(bindir)/'$$file ; \
	done
	# install dependencies of gpdemo
	for file in $(GPDEMO_LIBS); do \
		$(INSTALL_SCRIPT) $(top_builddir)/gpAux/gpdemo/$$file '$(DESTDIR)$(bindir)/lib/gpdemo/'$$file ; \
	done
	# Symlink gpcheckcat from bin to bin/lib to maintain backward compatibility
	if [ ! -L $(DESTDIR)$(bindir)/lib/gpcheckcat  ]; then \
		cd $(DESTDIR)$(bindir)/lib/ && $(LN_S) ../gpcheckcat gpcheckcat; \
	fi
	$(INSTALL_DATA) gpload.bat '$(DESTDIR)$(bindir)/gpload.bat'

uninstall:
	for file in $(PROGRAMS); do \
		rm -f '$(DESTDIR)$(bindir)/'$$file ; \
	done
	for file in $(GPDEMO_LIBS); do \
		rm -f '$(DESTDIR)$(bindir)/lib/gpdemo/'$$file ; \
	done
	rm -f '$(DESTDIR)$(bindir)/gpload.bat'

#
# SOURCE DIRECTORIES
#
SRC=$(CURDIR)
PYLIB_SRC=$(SRC)/pythonSrc
PYLIB_SRC_EXT=$(PYLIB_SRC)/ext
SBIN_DIR=$(SRC)/../sbin
SERVER_SRC=$(SRC)
SERVER_SBIN=$(SERVER_SRC)/../sbin


#
# INSTALL DIRECTORY
#
LIB_DIR=$(SRC)/lib
PYLIB_DIR=$(SRC)/ext

core:
	python3 gpconfig_modules/parse_guc_metadata.py $(DESTDIR)$(prefix)

ifeq ($(with_pythonsrc_ext), yes)
install: installdirs installprograms core psutil pygresql pyyaml
else
install: installdirs installprograms core
endif

#
# Python Libraries
#
# Download Python source packages using pip3 download
# This replaces the previously bundled tar.gz files to comply with Apache Release policy
#
PYGRESQL_VERSION=5.2.5
PSUTIL_VERSION=7.2.2
PYYAML_VERSION=6.0.1
# Official SHA-256 digests published by PyPI for the source archives above
# (https://pypi.org/pypi/<package>/<version>/json).
PYGRESQL_SHA256=3bfbae14f74a2b121abcd04898a5f420899e26a285993362b1ed7e2b67944353
PSUTIL_SHA256=0746f5f8d406af344fd547f1c8daa5f5c33dbc293bb8d6a16d80b4bb88f59372
PYYAML_SHA256=bfdf460b1736c775f2ba9f6a92bca30bc2095067b8a9d77876d1fad6cc3b4a43
# sha256sum comes from GNU coreutils; macOS ships shasum instead.  Both accept
# the same "<digest>  <file>" check format.
SHA256SUM := $(shell command -v sha256sum 2>/dev/null || { command -v shasum >/dev/null 2>&1 && echo 'shasum -a 256'; })

download-python-deps:
	@echo "--- Downloading Python dependencies for gpMgmt modules"
	@if [ -z "$(SHA256SUM)" ]; then \
		echo "ERROR: sha256sum or shasum is required to verify downloads" >&2; \
		exit 1; \
	fi
	@mkdir -p $(PYLIB_SRC_EXT)
	# Download psutil using curl (only if not exists)
	@if [ ! -f $(PYLIB_SRC_EXT)/psutil-$(PSUTIL_VERSION).tar.gz ]; then \
		echo "Downloading psutil-$(PSUTIL_VERSION).tar.gz..."; \
		curl -sSL https://files.pythonhosted.org/packages/source/p/psutil/psutil-$(PSUTIL_VERSION).tar.gz -o $(PYLIB_SRC_EXT)/psutil-$(PSUTIL_VERSION).tar.gz; \
	else \
		echo "psutil-$(PSUTIL_VERSION).tar.gz already exists, skipping download"; \
	fi
	@echo "$(PSUTIL_SHA256)  $(PYLIB_SRC_EXT)/psutil-$(PSUTIL_VERSION).tar.gz" | $(SHA256SUM) -c - || { rm -f $(PYLIB_SRC_EXT)/psutil-$(PSUTIL_VERSION).tar.gz; exit 1; }
	# Download PyYAML using curl (only if not exists)
	@if [ ! -f $(PYLIB_SRC_EXT)/PyYAML-$(PYYAML_VERSION).tar.gz ]; then \
		echo "Downloading PyYAML-$(PYYAML_VERSION).tar.gz..."; \
		curl -sSL https://files.pythonhosted.org/packages/source/P/PyYAML/PyYAML-$(PYYAML_VERSION).tar.gz -o $(PYLIB_SRC_EXT)/PyYAML-$(PYYAML_VERSION).tar.gz; \
	else \
		echo "PyYAML-$(PYYAML_VERSION).tar.gz already exists, skipping download"; \
	fi
	@echo "$(PYYAML_SHA256)  $(PYLIB_SRC_EXT)/PyYAML-$(PYYAML_VERSION).tar.gz" | $(SHA256SUM) -c - || { rm -f $(PYLIB_SRC_EXT)/PyYAML-$(PYYAML_VERSION).tar.gz; exit 1; }
	# Download PyGreSQL using curl (only if not exists)
	@if [ ! -f $(PYLIB_SRC_EXT)/PyGreSQL-$(PYGRESQL_VERSION).tar.gz ]; then \
		echo "Downloading PyGreSQL-$(PYGRESQL_VERSION).tar.gz..."; \
		curl -sSL https://files.pythonhosted.org/packages/source/P/PyGreSQL/PyGreSQL-$(PYGRESQL_VERSION).tar.gz -o $(PYLIB_SRC_EXT)/PyGreSQL-$(PYGRESQL_VERSION).tar.gz; \
	else \
		echo "PyGreSQL-$(PYGRESQL_VERSION).tar.gz already exists, skipping download"; \
	fi
	@echo "$(PYGRESQL_SHA256)  $(PYLIB_SRC_EXT)/PyGreSQL-$(PYGRESQL_VERSION).tar.gz" | $(SHA256SUM) -c - || { rm -f $(PYLIB_SRC_EXT)/PyGreSQL-$(PYGRESQL_VERSION).tar.gz; exit 1; }
	# Install wheel and cython for PyYAML building (only if not exists)
	@if python3 -c "import wheel" >/dev/null 2>&1; then \
		echo "wheel already exists, skipping installation"; \
	else \
		echo "Installing wheel..."; \
		pip3 install --user wheel 2>/dev/null || pip3 install --user --break-system-packages wheel; \
	fi
	@if python3 -c "import cython" >/dev/null 2>&1; then \
		echo "cython already exists, skipping installation"; \
	else \
		echo "Installing cython..."; \
		pip3 install --user "cython<3.0.0" 2>/dev/null || pip3 install --user --break-system-packages "cython<3.0.0"; \
	fi

#
# PyGreSQL
#
PYGRESQL_DIR=PyGreSQL-$(PYGRESQL_VERSION)
pygresql: download-python-deps
	@echo "--- PyGreSQL"
	cd $(PYLIB_SRC_EXT)/ && $(TAR) xzf $(PYGRESQL_DIR).tar.gz
	cd $(PYLIB_SRC_EXT)/$(PYGRESQL_DIR)/ && PATH=$(DESTDIR)$(bindir):$$PATH LDFLAGS='$(LDFLAGS) $(PYGRESQL_LDFLAGS)' python3 setup.py build
	rm -f $(PYLIB_DIR)/_pg*.so
	cp -r $(PYLIB_SRC_EXT)/$(PYGRESQL_DIR)/build/lib*-3*/* $(PYLIB_DIR)/

#
# PSUTIL
#
PSUTIL_DIR=psutil-$(PSUTIL_VERSION)
psutil: download-python-deps
	@echo "--- psutil"
	cd $(PYLIB_SRC_EXT)/ && $(TAR) xzf $(PSUTIL_DIR).tar.gz
	cd $(PYLIB_SRC_EXT)/$(PSUTIL_DIR)/ && env -u CC python3 setup.py build
	rm -rf $(PYLIB_DIR)/psutil
	cp -r $(PYLIB_SRC_EXT)/$(PSUTIL_DIR)/build/lib.*/psutil $(PYLIB_DIR)

#
# PYYAML
#
PYYAML_DIR=PyYAML-$(PYYAML_VERSION)

pyyaml: download-python-deps
	@echo "--- pyyaml"
	cd $(PYLIB_SRC_EXT)/ && $(TAR) xzf $(PYYAML_DIR).tar.gz
	cd $(PYLIB_SRC_EXT)/$(PYYAML_DIR)/ && env -u CC CFLAGS="-w" python3 setup.py build
	rm -rf $(PYLIB_DIR)/yaml
	rm -f $(PYLIB_DIR)/_yaml*.so
	cp -r $(PYLIB_SRC_EXT)/$(PYYAML_DIR)/build/lib*-3*/* $(PYLIB_DIR)/

# -----------------------------------------------------------------------------
#
# Ruff installation
#
# We dynamically retrieve the latest Ruff binary using the official install script.
# No tarballs or source files for Ruff are stored in this repository.
# This simplifies maintenance and ensures the linter is up-to-date.
#
# Note: Internet access is required for the initial installation.
# -----------------------------------------------------------------------------
RUFF_INSTALL_DIR ?= $(HOME)/.local/bin
RUFF_BIN=$(RUFF_INSTALL_DIR)/ruff

ruff:
	@if [ ! -x "$(RUFF_BIN)" ]; then \
		echo "--- Installing ruff linter"; \
		mkdir -p $(RUFF_INSTALL_DIR); \
		curl -LsSf https://astral.sh/ruff/install.sh | BIN_DIR=$(RUFF_INSTALL_DIR) sh; \
		echo "--- ruff installed at $(RUFF_BIN)"; \
	else \
		echo "--- ruff already installed at $(RUFF_BIN)"; \
	fi
	@$(RUFF_BIN) --version

PYTHON_FILES=`grep -l --exclude=Makefile \
		      --exclude=ruff.txt \
		      --exclude=gplogfilter \
		      "/bin/env python3" *`\
	      `grep -l "/bin/env python3" \
		       $(SRC)/../sbin/*`\
	      `find ./gppylib -name "*.py"`\
	      `find $(SRC)/../sbin -name "*.py"`

checkcode: ruff
	@echo "Running ruff on management scripts..."
	@RUST_LOG=error $(RUFF_BIN) check -v $(PYTHON_FILES) > $(SRC)/ruff.txt || true
	@echo "Ruff lint completed. Results saved to $(SRC)/ruff.txt"

check:
	@echo "Running pure unit and also "unit" tests that require cluster to be up..."
	@TMPDIR=/tmp PYTHONPATH=$(SERVER_SRC):$(SERVER_SBIN):$(PYTHONPATH):$(SRC)/ext:$(SBIN_DIR):$(LIB_DIR) \
	gppylib/gpunit discover --verbose -s $(SRC)/gppylib -p "test_unit*.py" 2> $(SRC)/../gpMgmt_testunit_results.log 1> $(SRC)/../gpMgmt_testunit_output.log
	@TMPDIR=/tmp PYTHONPATH=$(SERVER_SRC):$(SERVER_SBIN):$(PYTHONPATH):$(SRC)/ext:$(SBIN_DIR):$(LIB_DIR) \
	gppylib/gpunit discover --verbose -s $(SRC)/gppylib -p "test_cluster*.py" 2>> $(SRC)/../gpMgmt_testunit_results.log 1>> $(SRC)/../gpMgmt_testunit_output.log

unitdevel:
	@echo "Running pure unit tests..."
	PYTHONPATH=$(SERVER_SRC):$(SERVER_SBIN):$(PYTHONPATH):$(SRC)/ext:$(SBIN_DIR):$(LIB_DIR) \
	    python3 -m unittest discover --verbose -s $(SRC)/gppylib -p "test_unit*.py"


.PHONY: installcheck-bash
installcheck-bash:
	./test/suite.bash

.PHONY: installcheck
installcheck: installcheck-bash
	$(MAKE) -C gpload_test $@

clean distclean:
	rm -rf $(RUFF_BIN) $(SRC)/ruff.txt $(SRC)/.ruff_cache
	rm -rf $(PYLIB_SRC_EXT)/*.tar.gz $(PYLIB_SRC_EXT)/*.zip $(PYLIB_SRC_EXT)/*.whl
	rm -rf $(PYLIB_SRC_EXT)/*/
	rm -rf *.pyc
	rm -f analyzedbc gpactivatestandbyc gpaddmirrorsc gpcheckcatc \
		  gpcheckperfc gpcheckresgroupimplc gpchecksubnetcfgc gpconfigc \
		  gpdeletesystemc gpexpandc gpshrinkc gpinitstandbyc gplogfilterc gpmovemirrorsc \
		  gppkgc gprecoversegc gpreloadc gpscpc gpsyncc gpsdc gpssh-exkeysc gpsshc \
		  gpstartc gpstatec gpstopc minireproc gpcheckresgroupv2implc
	rm -f gpconfig_modules/gucs_disallowed_in_file.txt

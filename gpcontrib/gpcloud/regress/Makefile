top_builddir = ../../..
subdir = gpcontrib/gpcloud/regress
pgxs_dir = $(top_builddir)

# Cloudberry: the tests run against a local S3 service, see ../README.md.  The
# keys are those of a throwaway test server.
GPCLOUD_TEST_ENDPOINT ?= 127.0.0.1:8333
GPCLOUD_TEST_HTTPS_ENDPOINT ?= 127.0.0.1:8334
GPCLOUD_TEST_BUCKET ?= gpcloud-test
GPCLOUD_TEST_ACCESS_KEY ?= gpcloud
GPCLOUD_TEST_SECRET_KEY ?= gpcloud-secret
export GPCLOUD_TEST_ENDPOINT GPCLOUD_TEST_HTTPS_ENDPOINT GPCLOUD_TEST_BUCKET
export GPCLOUD_TEST_ACCESS_KEY GPCLOUD_TEST_SECRET_KEY

config_file := $(CURDIR)/s3.conf
random_dir := $(shell date +%Y%m%d)-$(shell cat /dev/urandom | env LC_ALL=C tr -dc 'a-zA-Z0-9' | fold -w 8 | head -n 1)
write_dir := regress/s3write/$(random_dir)

installcheck: prepare
	$(pgxs_dir)/src/test/regress/pg_regress --schedule=regress_schedule --init-file=$(top_builddir)/src/test/regress/init_file --init-file=init_file --inputdir=source_replaced --outputdir=.
	./gpcheckcloud_regress.sh $(config_file)

# Cloudberry: every step here is needed by the tests, so none may fail.
prepare:
	@echo "The sub-directory for this test instance is: $(write_dir)"
	rm -rf source_replaced
	mkdir -p source_replaced
	cp ../bin/dummyHTTPServer.py source_replaced/
	cp -rf input output source_replaced/
	./generate_config_file.sh $(config_file)
	python3 prepare_test_data.py
	perl -p -i -e 's|\@config_file\@|$(config_file)|g; s|\@endpoint\@|$(GPCLOUD_TEST_ENDPOINT)|g; s|\@https_endpoint\@|$(GPCLOUD_TEST_HTTPS_ENDPOINT)|g; s|\@bucket\@|$(GPCLOUD_TEST_BUCKET)|g; s|\@write_dir\@|$(write_dir)|g' source_replaced/input/*.source source_replaced/output/*.source

clean:
	rm -rf source_replaced sql expected results regression.* s3.conf md5sums

.PHONY: installcheck prepare clean

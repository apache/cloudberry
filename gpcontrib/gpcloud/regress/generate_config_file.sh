#!/bin/bash

BASENAME=$(basename "$0")

if [ "$#" != "1" ]; then
	echo "Usage: $BASENAME /path/to/config_file"
	exit 1
fi

if [ -z "$GPCLOUD_TEST_ENDPOINT" ] || [ -z "$GPCLOUD_TEST_ACCESS_KEY" ] || [ -z "$GPCLOUD_TEST_SECRET_KEY" ]; then
	echo "Error: \$GPCLOUD_TEST_ENDPOINT, \$GPCLOUD_TEST_ACCESS_KEY and \$GPCLOUD_TEST_SECRET_KEY must be set."
	exit 1
fi

# Cloudberry: chunksize is a little more than the minimum of 8MB, so that a
# chunk doesn't end where a buffer of the reader ends.
# section NAME ENCRYPTION SECRET [SETTING]...
section() {
	cat <<-EOF
	[$1]
	accessid = "$GPCLOUD_TEST_ACCESS_KEY"
	secret = "$3"
	threadnum = 3
	chunksize = 8388609
	encryption = $2
	EOF
	shift 3
	for setting in "$@"; do
		echo "$setting"
	done
	echo
}

secret=$GPCLOUD_TEST_SECRET_KEY

umask 077
rm -f "$1"
{
	section default false "$secret"
	section no_autocompress false "$secret" "autocompress = false"
	section sse_s3 false "$secret" "server_side_encryption = sse-s3"

	# The proxy is the S3 service itself.  It gets the requests for
	# s3-REGION.amazonaws.com, so they never leave this host.
	section proxy false "$secret" "proxy = http://$GPCLOUD_TEST_ENDPOINT"

	# nothing listens on this port
	section wrong_proxy false "$secret" "proxy = socks5://127.0.0.1:1"

	section wrong_secret false wrong-secret
	section https true "$secret" "verifycert = false"
	section https_verify true "$secret" "verifycert = true"
} > "$1"

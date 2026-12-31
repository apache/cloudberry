#!/bin/bash

EXIT_CODE=0
# Cloudberry: "make prepare" makes the configuration file and the objects, and
# writes their MD5 sums to the file md5sums.
CONFIG_FILE=${1:-$PWD/s3.conf}
S3_URL=s3://$GPCLOUD_TEST_ENDPOINT/$GPCLOUD_TEST_BUCKET/regress
HTTPS_URL=s3://$GPCLOUD_TEST_HTTPS_ENDPOINT/$GPCLOUD_TEST_BUCKET/regress
AWS_URL=s3://s3-us-east-1.amazonaws.com/$GPCLOUD_TEST_BUCKET/regress
[ -n "`command -v gpcheckcloud`" ] && GPCHECKCLOUD=gpcheckcloud || GPCHECKCLOUD=../bin/gpcheckcloud/gpcheckcloud
RANDOM_PREFIX=gpcheckcloud-$(date +%Y%m%d)-$(cat /dev/urandom | env LC_CTYPE=C tr -dc 'a-zA-Z0-9' | fold -w 8 | head -n 1)

md5of() {
	awk -v prefix="$1" '$1 == prefix { print $2 }' md5sums
}

echo "Preparing data to upload..."
dd if=/dev/urandom of=/tmp/gpcheckcloud.small bs=6 count=1 &> /dev/null
dd if=/dev/urandom of=/tmp/gpcheckcloud.large bs=78MB count=1 &> /dev/null
echo -ne "\n" >> /tmp/gpcheckcloud.small
echo -ne "\n" >> /tmp/gpcheckcloud.large

MD5SUM_SMALL=`cat /tmp/gpcheckcloud.small |openssl md5 |cut -d ' ' -f 2`
MD5SUM_LARGE=`cat /tmp/gpcheckcloud.large |openssl md5 |cut -d ' ' -f 2`

startTimer() {
	startTime=`date +%s`
}

printTimer() {
	currentTime=`date +%s`
	echo \($(($currentTime - $startTime))sec\)
	startTime=$currentTime
}

startTimer
echo "Uploading data..."
$GPCHECKCLOUD -u /tmp/gpcheckcloud.small "$S3_URL/s3write/$RANDOM_PREFIX/small/ config=$CONFIG_FILE" \
	&& echo upload small file ... ok `printTimer` || { EXIT_CODE=1; echo upload small file ... failed `printTimer`; }
$GPCHECKCLOUD -u /tmp/gpcheckcloud.large "$S3_URL/s3write/$RANDOM_PREFIX/large/ config=$CONFIG_FILE" \
	&& echo upload large file ... ok `printTimer` || { EXIT_CODE=1; echo upload large file ... failed `printTimer`; }

echo "Downloading and checking hashsum..."
CHECK_CASES=(
# gpcheckcloud
"$S3_URL/s3write/$RANDOM_PREFIX/small/ $MD5SUM_SMALL"
"$S3_URL/s3write/$RANDOM_PREFIX/large/ $MD5SUM_LARGE"
# normal files
"$S3_URL/small17/data0014 `md5of small17/data0014`"
"$S3_URL/gzipped/data0001.gz `md5of gzipped/data0001.gz`"
"$S3_URL/threebytes/ `md5of threebytes/`"
"$S3_URL/small17/ `md5of small17/`"
"$S3_URL/normal/xac `md5of normal/xac`"
"$S3_URL/gzipped/ `md5of gzipped/`"
"$S3_URL/gzipped_normal1/ `md5of gzipped_normal1/`"
"$S3_URL/deflate_normal1/ `md5of deflate_normal1/`"
"$S3_URL/gpcheckcloud_newline/ `md5of gpcheckcloud_newline/`"
"$S3_URL/2001files/ `md5of 2001files/`"
# other sections of the configuration file
"$HTTPS_URL/small17/ `md5of small17/` https"
"$AWS_URL/small17/ `md5of small17/` proxy"
)

startTimer
for ((i=0; i<${#CHECK_CASES[@]}; i++))
do
	PREFIX=`echo ${CHECK_CASES[$i]} |cut -d' ' -f 1`
	DIGEST=`echo ${CHECK_CASES[$i]} |cut -d' ' -f 2`
	SECTION=`echo ${CHECK_CASES[$i]} |cut -d' ' -f 3`
	ACTUAL=`set -o pipefail; $GPCHECKCLOUD -d "$PREFIX config=$CONFIG_FILE section=${SECTION:-default}" 2>/dev/null |openssl md5 |cut -d ' ' -f 2` \
		&& [ "$ACTUAL" = "$DIGEST" ] \
		&& echo test $PREFIX ... ok `printTimer` || { EXIT_CODE=1; echo test $PREFIX ... failed `printTimer`; }
done

echo "Testing expected failures..."
FAILED_CASES=(
"-d s3://$GPCLOUD_TEST_ENDPOINT/$GPCLOUD_TEST_BUCKET-nonexistent/"
"-d $S3_URL/small17/ wrong_secret"
"-d $HTTPS_URL/small17/ https_verify"
"-u $S3_URL/s3write/$RANDOM_PREFIX/refused/ wrong_secret"
"-u s3://$GPCLOUD_TEST_ENDPOINT/$GPCLOUD_TEST_BUCKET-deny-part/"
"-u s3://$GPCLOUD_TEST_ENDPOINT/$GPCLOUD_TEST_BUCKET-deny-complete/"
)

startTimer
for ((i=0; i<${#FAILED_CASES[@]}; i++))
do
	read ACTION PREFIX SECTION <<< "${FAILED_CASES[$i]}"
	[ "$ACTION" = "-u" ] && ARGS=(-u /tmp/gpcheckcloud.small) || ARGS=(-d)
	$GPCHECKCLOUD "${ARGS[@]}" "$PREFIX config=$CONFIG_FILE section=${SECTION:-default}" &>/dev/null
	RC=$?
	# Cloudberry: it must report the failure, and not by a crash.
	[ "$RC" -gt "0" ] && [ "$RC" -lt "128" ] && echo test $ACTION $PREFIX $SECTION ... ok `printTimer` || { EXIT_CODE=1; echo test $ACTION $PREFIX $SECTION ... failed `printTimer`; }
done

exit $EXIT_CODE

## Build

`make -B` to build the extension for GPDB.

`make -B gpcheckcloud` to build `gpcheckcloud`.

## Test

### Run Unit Tests

`make test`

They need `python3` and the port 8553, but no S3 service.  `make -C test test`
does the same without `clang-format`.

### Run Regression Tests

`make -C regress installcheck`

The tests need a running cluster and a local S3 service.  They create the
buckets and the objects themselves, and never contact AWS.  CI uses
[SeaweedFS](https://github.com/seaweedfs/seaweedfs) 4.47, which is one binary:

```
mkdir -p /tmp/seaweedfs
cat > /tmp/seaweedfs/s3.json <<EOF
{"identities":[{"name":"gpcloud",
  "credentials":[{"accessKey":"gpcloud","secretKey":"gpcloud-secret"}],
  "actions":["Admin","Read","Write","List","Tagging"]}]}
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=127.0.0.1 \
    -addext subjectAltName=IP:127.0.0.1 \
    -keyout /tmp/seaweedfs/key.pem -out /tmp/seaweedfs/cert.pem
WEED_S3_SSE_KEY=gpcloud weed server -dir=/tmp/seaweedfs -ip=127.0.0.1 \
    -volume.max=100 -filer -s3 -s3.port=8333 -s3.port.https=8334 \
    -s3.port.iceberg=0 -s3.cert.file=/tmp/seaweedfs/cert.pem \
    -s3.key.file=/tmp/seaweedfs/key.pem -s3.config=/tmp/seaweedfs/s3.json
```

If the service runs elsewhere, set `GPCLOUD_TEST_ENDPOINT`,
`GPCLOUD_TEST_HTTPS_ENDPOINT`, `GPCLOUD_TEST_BUCKET`,
`GPCLOUD_TEST_ACCESS_KEY` and `GPCLOUD_TEST_SECRET_KEY`; the defaults are in
`regress/Makefile`.

### Test Code Coverage

`make coverage`

## Coding Style

Based on Google C++ style, especially:

- No tabs, 4 spaces only.
- CamelCase for classes, camelCase for methods and variables.
- Avoid pointers, use references as much as possible, unless returning NULL.
- Use exceptions properly, instead of checking returning values everywhere.

#!/usr/bin/env python3
#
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
"""Create the buckets and the objects that gpcloud's regression tests read.

The original tests read a bucket of Pivotal that is gone.  This makes small
objects with the same names and the same properties.  The contents only depend
on this script, because the expected output has their row counts and sums.

It uses nothing but the standard library: the hosts that run the tests have no
S3 client.
"""

import datetime
import gzip
import hashlib
import hmac
import http.client
import io
import json
import os
import sys
import time
import urllib.parse
import zlib
from concurrent.futures import ThreadPoolExecutor

ENDPOINT = os.environ["GPCLOUD_TEST_ENDPOINT"]
BUCKET = os.environ["GPCLOUD_TEST_BUCKET"]
ACCESS_KEY = os.environ["GPCLOUD_TEST_ACCESS_KEY"]
SECRET_KEY = os.environ["GPCLOUD_TEST_SECRET_KEY"]
REGION = "us-east-1"

HEADER = b"date,time,open,high,low,volume\n"


def request(method, path, body=b"", query=""):
    """Send one request with signature version 4, return (status, body)."""
    now = datetime.datetime.now(datetime.timezone.utc)
    timestamp = now.strftime("%Y%m%dT%H%M%SZ")
    date = timestamp[:8]
    path = urllib.parse.quote(path)
    digest = hashlib.sha256(body).hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = "\n".join([
        method, path, query,
        "host:" + ENDPOINT,
        "x-amz-content-sha256:" + digest,
        "x-amz-date:" + timestamp,
        "", signed, digest])
    scope = "/".join([date, REGION, "s3", "aws4_request"])
    to_sign = "\n".join(["AWS4-HMAC-SHA256", timestamp, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + SECRET_KEY).encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()

    connection = http.client.HTTPConnection(ENDPOINT, timeout=60)
    try:
        connection.request(method, path + ("?" + query if query else ""), body, {
            "Host": ENDPOINT,
            "x-amz-content-sha256": digest,
            "x-amz-date": timestamp,
            "Authorization": "AWS4-HMAC-SHA256 Credential=%s/%s,"
                             "SignedHeaders=%s,Signature=%s"
                             % (ACCESS_KEY, scope, signed, signature)})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def must(method, path, body=b"", query="", accept=(200, 204)):
    status, answer = request(method, path, body, query)
    if status not in accept:
        sys.exit("%s %s failed: HTTP status %d: %s"
                 % (method, path, status, answer.decode(errors="replace")))


def wait_for_service():
    """The port may be open for some time before the service works."""
    deadline = time.monotonic() + 60
    while True:
        try:
            # 409: it exists since an earlier run
            status, answer = request("PUT", "/" + BUCKET)
            if status in (200, 409):
                return
            problem = "HTTP status %d: %s" % (status, answer.decode(errors="replace"))
        except OSError as e:
            problem = str(e)
        if time.monotonic() > deadline:
            sys.exit("cannot create bucket %s on the S3 service at %s: %s"
                     % (BUCKET, ENDPOINT, problem))
        time.sleep(1)


def create_bucket(suffix, action=None, condition=None):
    """Create a bucket, and deny an action in it."""
    bucket = BUCKET + suffix
    must("PUT", "/" + bucket, accept=(200, 409))
    if action:
        statement = {"Effect": "Deny", "Principal": "*", "Action": action,
                     "Resource": "arn:aws:s3:::%s/*" % bucket}
        if condition:
            statement["Condition"] = condition
        policy = {"Version": "2012-10-17", "Statement": [statement]}
        must("PUT", "/" + bucket, json.dumps(policy).encode(), "policy=")


def stock(rows, seed=0, eol="\n"):
    """Rows of (date text, time text, open, high, low float, volume int).

    No sum that the tests round may end with .5: the order in which the segments
    add the floats would decide.
    """
    lines = []
    for i in range(seed, seed + rows):
        price = 2000 + i * 38 % 4999
        lines.append("%02d/%02d/2010,%02d:%02d:%02d,%d.%02d,%d.%02d,%d.%02d,%d" % (
            i % 12 + 1, i % 28 + 1, i % 7 + 9, i % 60, i * 7 % 60,
            price // 100, price % 100,
            (price + 3) // 100, (price + 3) % 100,
            (price - 5) // 100, (price - 5) % 100,
            i * 7 % 40000))
    return (eol.join(lines) + eol).encode()


def airline(rows, bad_every=0):
    """Rows of 29 columns.  Every bad_every'th row has one column less."""
    good = ",".join(["2002", "1", "%d", "3", "%d"] + ["value%02d" % c for c in range(5, 29)])
    bad = good.rpartition(",")[0]
    return "".join((bad if bad_every and i % bad_every == 0 else good)
                   % (i % 31 + 1, i) + "\n" for i in range(1, rows + 1)).encode()


def gzipped(data, level=9):
    """gzip.compress() has no mtime before Python 3.8."""
    out = io.BytesIO()
    with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=level, mtime=0) as f:
        f.write(data)
    return out.getvalue()


def test_objects():
    """Return {key: contents} of the test bucket."""
    # about 20MB, three chunks
    big = stock(420000, 5)
    lines = stock(10, 500).splitlines(keepends=True)

    objects = {
        "normal/xaa": stock(5000),
        "normal/xab": stock(20000, 1000),
        "normal/xac": big,
        "normal/xad": stock(1),
        "normal/xao": stock(30000, 7),
        # 7 good rows, and 3 with missing columns
        "baddata/baddata0": b"".join(lines[:7])
                            + lines[7].rsplit(b",", 2)[0] + b"\n"
                            + lines[8].rsplit(b",", 1)[0] + b"\n"
                            + lines[9].rsplit(b",", 3)[0] + b"\n",
        "emptyfile/empty": b"",
        "oneline/oneline": lines[0],
        "1correct1wrong/data": lines[0] + b"whatever," + lines[1],
        "hugefile/airlinedata2.csv": airline(150000, 16),
        "hugefile_correct_data/airlinedata1.csv": airline(150000),
        "gzipped/data0001.gz": gzipped(stock(1000)),
        "gzipped/data0002.gz": gzipped(stock(1000, 1000)),
        "gzipped_normal1/data.gz": gzipped(big, 1),
        "gzipped_2002and2003/2002.csv.gz": gzipped(airline(50000), 1),
        "gzipped_2002and2003/2003.csv.gz": gzipped(airline(60000), 1),
        "deflate_normal1/data.deflate": zlib.compress(big, 1),
        "deflate_2002and2003/2002.csv.deflate": zlib.compress(airline(50000), 1),
        "deflate_2002and2003/2003.csv.deflate": zlib.compress(airline(60000), 1),
        "threebytes/threebytes": b"abc",
        "gpcheckcloud_newline/data0": b"no newline",
        "gpcheckcloud_newline/data1": b"no newline either",
    }
    for i in range(17):
        objects["small17/data%04d" % i] = stock(100, i * 100)
    for i in range(2001):
        objects["2001files/data%04d" % i] = stock(1, i)
    # more files than segments, so that some segment reads several
    for i in range(10):
        rows = stock(100, i * 100)
        objects["csv_with_header/data%d" % i] = HEADER + rows
        objects["csv_without_header/data%d" % i] = rows
        objects["csv_with_header_crlf/data%d" % i] = \
            (HEADER + rows).replace(b"\n", b"\r\n")
        objects["no_eol_at_eof/data%d" % i] = b"%d\n%d" % (i, i + 100)
    return objects


def expected_download(objects, prefix, eol=b"\n"):
    """What "gpcheckcloud -d" writes for a prefix."""
    result = b""
    for key in sorted(objects):
        if not key.startswith(prefix) or not objects[key]:
            continue
        data = objects[key]
        if key.endswith(".gz"):
            data = gzip.decompress(data)
        elif key.endswith(".deflate"):
            data = zlib.decompress(data)
        result += data if data.endswith((b"\r", b"\n")) else data + eol
    return result


def main():
    wait_for_service()
    # for a URL without prefix
    create_bucket("-root")
    # refuses objects without server side encryption
    create_bucket("-encrypted", "s3:CreateMultipartUpload",
                  {"StringNotEquals": {"s3:x-amz-server-side-encryption": "AES256"}})
    # for errors in the middle and at the end of an upload.  Not every service
    # knows these actions, on AWS they are all s3:PutObject.
    create_bucket("-deny-part", "s3:UploadPart")
    create_bucket("-deny-complete", "s3:CompleteMultipartUpload")

    objects = test_objects()
    uploads = [("/%s/regress/%s" % (BUCKET, key), data) for key, data in objects.items()]
    uploads += [("/%s-root/%s" % (BUCKET, key.rpartition("/")[2]), data)
                for key, data in objects.items() if key.startswith("small17/")]
    with ThreadPoolExecutor(8) as pool:
        # list() raises the exceptions of the threads
        list(pool.map(lambda upload: must("PUT", *upload), uploads))

    # for gpcheckcloud_regress.sh
    with open("md5sums", "w") as f:
        for prefix in ("small17/data0014", "small17/", "threebytes/", "normal/xac",
                       "gzipped/data0001.gz", "gzipped/", "gzipped_normal1/",
                       "deflate_normal1/", "gpcheckcloud_newline/", "2001files/"):
            f.write("%s %s\n" % (prefix, hashlib.md5(
                expected_download(objects, prefix)).hexdigest()))

    print("uploaded %d objects, %d bytes"
          % (len(uploads), sum(len(data) for _, data in uploads)))


if __name__ == "__main__":
    main()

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

"""Benchmark one installed catalogless build using the libpq environment."""

import argparse
import json
import statistics
import sys
import time

import psycopg2


def measure(cur, sql, expected=None):
    start = time.perf_counter_ns()
    cur.execute(sql)
    result = cur.fetchone() if cur.description else cur.rowcount
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if expected is not None and result != expected:
        raise ValueError(f"{sql}: expected {expected}, got {result}")
    return round(elapsed, 3)


def benchmark(cur, kind, rows, width, repeats):
    payload = f", repeat('w', {width}) AS v" if width else ""
    cur.execute(f"CREATE TEMP TABLE src USING heap AS SELECT i, i%19 AS j{payload} "
                f"FROM generate_series(1, {rows}) i DISTRIBUTED BY (i)")
    cur.execute("ANALYZE src")
    cur.execute("CREATE TEMP TABLE r WITH (catalogless) AS "
                "SELECT * FROM src DISTRIBUTED BY (i)")
    digest = "count(*), sum(i)" + (", sum(octet_length(v))" if width else "")
    expected = (rows, rows * (rows + 1) // 2) + ((rows * width,) if width else ())
    measure(cur, f"SELECT {digest} FROM catalogless.r", expected)

    create = "CREATE TEMP TABLE x WITH (catalogless) AS SELECT"
    expr = "i+0 AS i, j+1 AS j" + (", v" if width else "")
    cases = {
        "read": (f"SELECT {digest} FROM catalogless.r", expected),
        "heap": (f"{create} * FROM src DISTRIBUTED BY (i)", rows),
        "expr": (f"{create} {expr} FROM src DISTRIBUTED BY (i)", rows),
        "copy": (f"{create} * FROM catalogless.r DISTRIBUTED BY (i)", rows),
    }
    if kind == "narrow":
        cases["count"] = ("SELECT count(*) FROM catalogless.r", (rows,))
        cases["whole"] = ("SELECT count(r.*) FROM catalogless.r", (rows,))

    samples = {key: [] for key in cases}
    order = list(cases)
    for run in range(repeats + 1):
        for key in order:
            sql, check = cases[key]
            ms = measure(cur, sql, check)
            if key in ("heap", "expr", "copy"):
                if not run:
                    measure(cur, f"SELECT {digest} FROM catalogless.x", expected)
                cur.execute("DROP TABLE catalogless.x")
            if run:
                samples[key].append(ms)
        order = order[1:] + order[:1]
    cur.execute("DROP TABLE catalogless.r, pg_temp.src")
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=7)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")

    db = psycopg2.connect("")
    db.autocommit = True
    results = {}
    try:
        with db.cursor() as cur:
            cur.execute("SET catalogless.enable=on; SET optimizer=off; SET jit=off; "
                        "SET search_path=pg_temp, pg_catalog; SET statement_timeout='100s'; "
                        "SET client_min_messages=warning")
            for kind, rows, width in [("tiny", 1000, 0), ("narrow", 900000, 0),
                                      ("medium", 360000, 128), ("wide", 95000, 1536)]:
                samples = benchmark(cur, kind, rows, width, args.repeats)
                results[kind] = dict(n=rows, width=width, ms=samples)
                print(kind, {k: statistics.median(v) for k, v in samples.items()},
                      file=sys.stderr)
    finally:
        db.close()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

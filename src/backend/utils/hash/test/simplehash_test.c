/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "postgres.h"

typedef struct
{
	uint32		key;
	uint8		status;
} TestEntry;

#define SH_PREFIX intset
#define SH_ELEMENT_TYPE TestEntry
#define SH_KEY_TYPE uint32
#define SH_KEY key
#define SH_HASH_KEY(tb, key) (key)
#define SH_EQUAL(tb, a, b) ((a) == (b))
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

static void
test_coll_stat_by_bucket(void **state)
{
	intset_hash *tb = intset_create(CurrentMemoryContext, 6, NULL);
	uint32		max_length = 0;
	uint32		total;
	uint32		count;
	bool		found;

	/*
	 * In eight slots, keys 7 and 15 share bucket 7 and wrap around to
	 * slot 0.  Keys 0 and 8 share bucket 0 and occupy slots 1 and 2.
	 * The two middle entries have equal displacement but different homes.
	 */
	intset_insert(tb, 7, &found);
	intset_insert(tb, 15, &found);
	intset_insert(tb, 0, &found);
	intset_insert(tb, 8, &found);
	intset_coll_stat(tb, &max_length, &total, &count);
	assert_int_equal(total, 4);
	assert_int_equal(count, 2);
	assert_int_equal(max_length, 2);

	/* After growth every key has its own bucket. Keep the prior peak. */
	intset_grow(tb, 16);
	intset_coll_stat(tb, &max_length, &total, &count);
	assert_int_equal(total, 4);
	assert_int_equal(count, 4);
	assert_int_equal(max_length, 2);

	intset_destroy(tb);
}

int
main(int argc, char *argv[])
{
	const UnitTest tests[] = {
		unit_test(test_coll_stat_by_bucket)
	};

	cmockery_parse_arguments(argc, argv);
	MemoryContextInit();

	return run_tests(tests);
}

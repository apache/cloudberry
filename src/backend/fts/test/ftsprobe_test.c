/*-------------------------------------------------------------------------
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * ftsprobe_test.c
 *	  Unit tests for FTS probe retry waiting in src/backend/fts/ftsprobe.c.
 *
 *-------------------------------------------------------------------------
 */

#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "postgres.h"
#ifdef USE_INTERNAL_FTS
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

/* Actual function body */
#include "../ftsprobe.c"

/*
 * Virtual clock and test control state for wrapped backend helpers.
 * Real timestamp.o functions (TimestampDifferenceMilliseconds and
 * TimestampDifferenceExceeds) run against fake_now so arithmetic and
 * boundary rounding are exercised without mocking them away.
 */
static TimestampTz fake_now = 0;
static sigjmp_buf proc_exit_jmpbuf;
static bool catch_proc_exit = false;
static int	proc_exit_code = -1;
static int	process_interrupts_calls = 0;

extern TimestampTz __wrap_GetCurrentTimestamp(void);
extern void __wrap_ProcessInterrupts(void);
extern void __wrap_proc_exit(int code);

TimestampTz
__wrap_GetCurrentTimestamp(void)
{
	return fake_now;
}

void
__wrap_ProcessInterrupts(void)
{
	process_interrupts_calls++;
	InterruptPending = false;
}

void
__wrap_proc_exit(int code)
{
	proc_exit_code = code;
	if (catch_proc_exit)
		siglongjmp(proc_exit_jmpbuf, 1);
	fail();
}

static void
advance_clock_on_wait(void *data)
{
	long		delta_ms = *(long *) data;

	fake_now = TimestampTzPlusMilliseconds(fake_now, delta_ms);
}

static void
init_segment_config(CdbComponentDatabaseInfo *segInfo,
					GpSegConfigEntry *config,
					int16 dbid, int16 segindex,
					char role, char mode, char status)
{
	memset(segInfo, 0, sizeof(*segInfo));
	memset(config, 0, sizeof(*config));

	config->dbid = dbid;
	config->segindex = segindex;
	config->role = role;
	config->preferred_role = role;
	config->mode = mode;
	config->status = status;
	config->port = 7002;
	config->hostip = "127.0.0.1";

	segInfo->config = config;
}

/*
 * Regression test for Apache Cloudberry issue 2478:
 * When nfds == 0 and all unfinished segments are in *_RETRY_WAIT, ftsPoll()
 * must sleep via WaitLatch() until the earliest retry deadline (1000 ms after
 * retryStartTime per processRetry()) instead of returning immediately and
 * busy-spinning at 100% CPU.
 */
static void
test_ftsPoll_waits_for_earliest_retry(void **state)
{
	fts_segment_info segs[4];
	fts_context context;

	memset(segs, 0, sizeof(segs));
	context.num_pairs = 4;
	context.perSegInfos = segs;

	/* Finished segment must be ignored when computing earliest retry time. */
	segs[0].state = FTS_RESPONSE_PROCESSED;
	segs[0].retryStartTime = 1000000;

	/*
	 * Three segments in all retry-wait states: segs[3] is due earliest
	 * (10000000 + 1000 ms).
	 */
	segs[1].state = FTS_PROMOTE_RETRY_WAIT;
	segs[1].retryStartTime = 10400000;
	segs[2].state = FTS_PROBE_RETRY_WAIT;
	segs[2].retryStartTime = 10200000;
	segs[3].state = FTS_SYNCREP_OFF_RETRY_WAIT;
	segs[3].retryStartTime = 10000000;

	/*
	 * Current time is 300 ms after segs[3].retryStartTime -> expect 700 ms
	 * wait.
	 */
	fake_now = 10300000;
	InterruptPending = false;
	process_interrupts_calls = 0;

	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 700L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return(WaitLatch, WL_TIMEOUT);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	ftsPoll(&context);
	assert_int_equal(process_interrupts_calls, 0);
}

/*
 * Sub-millisecond remaining delays must round up to 1 ms via
 * TimestampDifferenceMilliseconds() instead of truncating to 0 and
 * busy-spinning during the final millisecond before retry.
 */
static void
test_ftsPoll_rounds_up_submillisecond_wait(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_PROBE_RETRY_WAIT;
	seg.retryStartTime = 10000000;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	/* 500 us before the 11000000 deadline -> expect 1 ms wait. */
	fake_now = 10999500;
	InterruptPending = false;

	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 1L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return(WaitLatch, WL_TIMEOUT);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	ftsPoll(&context);
}

/*
 * When the earliest retry deadline has already elapsed, ftsPoll() must return
 * immediately without calling WaitLatch() so processRetry() advances it now.
 */
static void
test_ftsPoll_skips_wait_when_retry_already_due(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_SYNCREP_OFF_RETRY_WAIT;
	seg.retryStartTime = 10000000;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	/* Exactly 1000 ms elapsed -> timeout is 0, no WaitLatch call expected. */
	fake_now = 11000000;

	ftsPoll(&context);
}

/*
 * When another segment is in a non-wait active state (e.g. FTS_PROBE_FAILED
 * just returned by ftsConnectStart()), ftsPoll() must not sleep and block
 * processRetry()/processResponse() from advancing that segment.
 */
static void
test_ftsPoll_skips_wait_when_other_segment_ready(void **state)
{
	fts_segment_info segs[2];
	fts_context context;

	memset(segs, 0, sizeof(segs));
	segs[0].state = FTS_PROBE_RETRY_WAIT;
	segs[0].retryStartTime = 10000000;
	segs[1].state = FTS_PROBE_FAILED;

	context.num_pairs = 2;
	context.perSegInfos = segs;

	fake_now = 10100000;

	/* No WaitLatch call expected. */
	ftsPoll(&context);
}

/*
 * When every segment is already in FTS_RESPONSE_PROCESSED, ftsPoll() must not
 * call WaitLatch().
 */
static void
test_ftsPoll_skips_wait_when_all_processed(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_RESPONSE_PROCESSED;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	/*
	 * Use a negative TimestampTz (< initial earliest_retry = 0) so skipping
	 * WaitLatch() truly relies on the !has_retry_wait guard rather than
	 * timeout_ms <= 0.
	 */
	fake_now = -1000000;

	/* No WaitLatch call expected. */
	ftsPoll(&context);
}

/*
 * A backward system clock jump makes earliest_retry far ahead of now; each
 * WaitLatch() call must be capped to one retry interval (1000 ms) so a single
 * sleep cannot block the probe loop from rechecking clock progress or
 * !FtsIsActive().
 */
static void
test_ftsPoll_clamps_wait_on_backward_clock_jump(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_PROBE_RETRY_WAIT;
	seg.retryStartTime = 20000000;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	fake_now = 10000000;
	InterruptPending = false;

	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 1000L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return(WaitLatch, WL_TIMEOUT);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	ftsPoll(&context);
}

/*
 * Latch wakeups must reset the latch and check for interrupts (e.g. shutdown
 * or procsignal handling).
 */
static void
test_ftsPoll_handles_latch_interrupt(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_SYNCREP_OFF_RETRY_WAIT;
	seg.retryStartTime = 10000000;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	fake_now = 10250000;
	InterruptPending = true;
	process_interrupts_calls = 0;

	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 750L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return(WaitLatch, WL_LATCH_SET);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	ftsPoll(&context);
	assert_int_equal(process_interrupts_calls, 1);
}

/*
 * Postmaster death reported by WaitLatch() must trigger proc_exit(1) just like
 * FtsLoop() in src/backend/fts/fts.c.
 */
static void
test_ftsPoll_exits_on_postmaster_death(void **state)
{
	fts_segment_info seg;
	fts_context context;

	memset(&seg, 0, sizeof(seg));
	seg.state = FTS_PROMOTE_RETRY_WAIT;
	seg.retryStartTime = 10000000;

	context.num_pairs = 1;
	context.perSegInfos = &seg;

	fake_now = 10200000;
	proc_exit_code = -1;
	catch_proc_exit = true;

	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 800L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return(WaitLatch, WL_POSTMASTER_DEATH);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	if (sigsetjmp(proc_exit_jmpbuf, 1) == 0)
	{
		ftsPoll(&context);
		catch_proc_exit = false;
		fail();
	}

	catch_proc_exit = false;
	assert_int_equal(proc_exit_code, 1);
}

/*
 * End-to-end probe loop regression test for Apache Cloudberry issue 2478:
 * In double fault (mirror down, primary unreachable with CONNECTION_BAD) and
 * gp_fts_probe_retries = 2, FtsWalRepMessageSegments() must perform 3 connect
 * attempts with 2 WaitLatch() sleeps (one per retry wait) and zero busy-wait
 * spinning, then finish cleanly.
 */
static void
test_FtsWalRepMessageSegments_waits_between_retries(void **state)
{
	CdbComponentDatabases cdbs;
	CdbComponentDatabaseInfo segs[2];
	GpSegConfigEntry configs[2];
	PGconn		bad_conn;
	long		step_ms = 1000L;
	int			saved_retries = gp_fts_probe_retries;
	bool		updated;

	memset(&cdbs, 0, sizeof(cdbs));
	memset(&bad_conn, 0, sizeof(bad_conn));
	bad_conn.status = CONNECTION_BAD;

	/* Content 0 in double fault: primary up in catalog, mirror already down. */
	init_segment_config(&segs[0], &configs[0], 2, 0,
						GP_SEGMENT_CONFIGURATION_ROLE_PRIMARY,
						GP_SEGMENT_CONFIGURATION_MODE_NOTINSYNC,
						GP_SEGMENT_CONFIGURATION_STATUS_UP);
	init_segment_config(&segs[1], &configs[1], 5, 0,
						GP_SEGMENT_CONFIGURATION_ROLE_MIRROR,
						GP_SEGMENT_CONFIGURATION_MODE_NOTINSYNC,
						GP_SEGMENT_CONFIGURATION_STATUS_DOWN);

	cdbs.total_segments = 1;
	cdbs.total_segment_dbs = 2;
	cdbs.segment_db_info = segs;

	gp_fts_probe_retries = 2;
	fake_now = 50000000;
	InterruptPending = false;

	will_return_count(FtsIsActive, true, -1);

	/* Expect 1 initial attempt + 2 retries = 3 failed PQconnectStart calls. */
	expect_any_count(PQconnectStart, conninfo, 3);
	will_return_count(PQconnectStart, &bad_conn, 3);

	expect_any_count(PQerrorMessage, conn, 3);
	will_return_count(PQerrorMessage, "connection refused", 3);

	expect_any_count(PQfinish, conn, 3);
	will_be_called_count(PQfinish, 3);

	/* Expect exactly 2 retry waits of 1000 ms via WaitLatch() + ResetLatch(). */
	for (int retry = 0; retry < 2; retry++)
	{
		expect_value(WaitLatch, latch, MyLatch);
		expect_value(WaitLatch, wakeEvents,
					 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
		expect_value(WaitLatch, timeout, 1000L);
		expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
		will_return_with_sideeffect(WaitLatch, WL_TIMEOUT,
									&advance_clock_on_wait, &step_ms);

		expect_value(ResetLatch, latch, MyLatch);
		will_be_called(ResetLatch);
	}

	updated = FtsWalRepMessageSegments(&cdbs);
	gp_fts_probe_retries = saved_retries;

	assert_false(updated);
}

/*
 * Verify that an early latch wakeup (such as FtsNotifyProber() / SIGINT
 * arriving mid-wait) sleeps only for the remaining time until the retry
 * deadline instead of restarting a full 1000 ms wait or busy-spinning.
 */
static void
test_FtsWalRepMessageSegments_resumes_remaining_wait_after_latch(void **state)
{
	CdbComponentDatabases cdbs;
	CdbComponentDatabaseInfo segs[2];
	GpSegConfigEntry configs[2];
	PGconn		bad_conn;
	long		first_part_ms = 400L;
	long		second_part_ms = 600L;
	int			saved_retries = gp_fts_probe_retries;
	bool		updated;

	memset(&cdbs, 0, sizeof(cdbs));
	memset(&bad_conn, 0, sizeof(bad_conn));
	bad_conn.status = CONNECTION_BAD;

	init_segment_config(&segs[0], &configs[0], 2, 0,
						GP_SEGMENT_CONFIGURATION_ROLE_PRIMARY,
						GP_SEGMENT_CONFIGURATION_MODE_NOTINSYNC,
						GP_SEGMENT_CONFIGURATION_STATUS_UP);
	init_segment_config(&segs[1], &configs[1], 5, 0,
						GP_SEGMENT_CONFIGURATION_ROLE_MIRROR,
						GP_SEGMENT_CONFIGURATION_MODE_NOTINSYNC,
						GP_SEGMENT_CONFIGURATION_STATUS_DOWN);

	cdbs.total_segments = 1;
	cdbs.total_segment_dbs = 2;
	cdbs.segment_db_info = segs;

	gp_fts_probe_retries = 1;
	fake_now = 60000000;
	InterruptPending = false;

	will_return_count(FtsIsActive, true, -1);

	/* 1 initial attempt + 1 retry = 2 failed PQconnectStart calls. */
	expect_any_count(PQconnectStart, conninfo, 2);
	will_return_count(PQconnectStart, &bad_conn, 2);

	expect_any_count(PQerrorMessage, conn, 2);
	will_return_count(PQerrorMessage, "connection refused", 2);

	expect_any_count(PQfinish, conn, 2);
	will_be_called_count(PQfinish, 2);

	/* First WaitLatch wakes early at 400 ms due to WL_LATCH_SET. */
	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 1000L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return_with_sideeffect(WaitLatch, WL_LATCH_SET,
								&advance_clock_on_wait, &first_part_ms);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	/* Second WaitLatch must wait only the remaining 600 ms. */
	expect_value(WaitLatch, latch, MyLatch);
	expect_value(WaitLatch, wakeEvents,
				 WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	expect_value(WaitLatch, timeout, 600L);
	expect_value(WaitLatch, wait_event_info, WAIT_EVENT_FTS_PROBE_MAIN);
	will_return_with_sideeffect(WaitLatch, WL_TIMEOUT,
								&advance_clock_on_wait, &second_part_ms);

	expect_value(ResetLatch, latch, MyLatch);
	will_be_called(ResetLatch);

	updated = FtsWalRepMessageSegments(&cdbs);
	gp_fts_probe_retries = saved_retries;

	assert_false(updated);
}

int
main(int argc, char *argv[])
{
	cmockery_parse_arguments(argc, argv);

	const UnitTest tests[] = {
		unit_test(test_ftsPoll_waits_for_earliest_retry),
		unit_test(test_ftsPoll_rounds_up_submillisecond_wait),
		unit_test(test_ftsPoll_skips_wait_when_retry_already_due),
		unit_test(test_ftsPoll_skips_wait_when_other_segment_ready),
		unit_test(test_ftsPoll_skips_wait_when_all_processed),
		unit_test(test_ftsPoll_clamps_wait_on_backward_clock_jump),
		unit_test(test_ftsPoll_handles_latch_interrupt),
		unit_test(test_ftsPoll_exits_on_postmaster_death),
		unit_test(test_FtsWalRepMessageSegments_waits_between_retries),
		unit_test(test_FtsWalRepMessageSegments_resumes_remaining_wait_after_latch)
	};

	MemoryContextInit();
	return run_tests(tests);
}

#else

#include "utils/timestamp.h"

/*
 * src/backend/mock.mk scans the raw test source for __wrap_* symbols to emit
 * linker --defsym flags, so provide minimal stubs when USE_INTERNAL_FTS is not
 * enabled.
 */
extern TimestampTz __wrap_GetCurrentTimestamp(void);
extern void __wrap_ProcessInterrupts(void);
extern void __wrap_proc_exit(int code);

TimestampTz
__wrap_GetCurrentTimestamp(void)
{
	return 0;
}

void
__wrap_ProcessInterrupts(void)
{
}

void
__wrap_proc_exit(int code)
{
	exit(code);
}

int
main(int argc, char *argv[])
{
	return 0;
}

#endif							/* USE_INTERNAL_FTS */

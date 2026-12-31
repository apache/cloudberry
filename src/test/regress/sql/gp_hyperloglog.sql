-- A normal aggregate produces a state that can be validated and read.
SELECT round(gp_hyperloglog_get_estimate(
             gp_hyperloglog_accum(i)::text::gp_hyperloglog_estimator)::numeric, 2)
FROM generate_series(1, 10) AS i;

-- A maximum-size valid packed estimator survives a text round trip.
SELECT gp_hyperloglog_get_estimate(
       (encode(decode('12080200ffffffff' || repeat('00', 262209), 'hex'),
               'base64')::gp_hyperloglog_estimator)::text
       ::gp_hyperloglog_estimator) IS NOT NULL;

-- The estimate scales with the number of registers up to the largest b.
SELECT b,
       round(gp_hyperloglog_get_estimate(
           encode(decode(lpad(to_hex(b), 2, '0') || '080200ffffffff'
                         || repeat('01', (2^b)::int) || repeat('00', 65), 'hex'),
                  'base64')::gp_hyperloglog_estimator)::numeric, 0) AS estimate
FROM generate_series(15, 18) AS b;

-- Merging two compatible aggregate states still produces a valid estimate.
WITH left_estimator AS (
    SELECT gp_hyperloglog_accum(i)::text::gp_hyperloglog_estimator AS state
    FROM generate_series(1, 1000) AS i
), right_estimator AS (
    SELECT gp_hyperloglog_accum(i)::text::gp_hyperloglog_estimator AS state
    FROM generate_series(1001, 2000) AS i
)
SELECT gp_hyperloglog_get_estimate(
           gp_hyperloglog_merge(left_estimator.state, right_estimator.state))
       BETWEEN 1800 AND 2200
FROM left_estimator, right_estimator;

-- Reject a packed state whose register array is too short for its dimensions.
SELECT encode(decode('05040200ffffffff' || repeat('00', 72), 'hex'), 'base64')::gp_hyperloglog_estimator;

-- Reject unsupported dimensions before computing shifts or indexing tables.
SELECT encode(decode('7f040200ffffffff' || repeat('00', 72), 'hex'), 'base64')::gp_hyperloglog_estimator;

-- Reject b=64 specifically before its shift/index calculations.
SELECT encode(decode('40040200ffffffff' || repeat('00', 72), 'hex'), 'base64')::gp_hyperloglog_estimator;

-- Reject malformed compressed input before calling the PGLZ decompressor.
SELECT encode(decode('fb040200ffffffff' || repeat('00', 64) || '0100' || repeat('00', 4), 'hex'), 'base64')::gp_hyperloglog_estimator;

-- Unpacked register values must fit the lookup table's register width.
SELECT encode(decode('04040202ffffffff' || repeat('00', 64) || 'ff' || repeat('00', 19), 'hex'), 'base64')::gp_hyperloglog_estimator;

-- Merging counters with different dimensions would otherwise read past one
-- of the register arrays.
SELECT gp_hyperloglog_merge(
       encode(decode('04040200ffffffff' || repeat('00', 76), 'hex'), 'base64')::gp_hyperloglog_estimator,
       encode(decode('05040200ffffffff' || repeat('00', 84), 'hex'), 'base64')::gp_hyperloglog_estimator);

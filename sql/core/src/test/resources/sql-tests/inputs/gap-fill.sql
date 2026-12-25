--CONFIG_DIM1 spark.sql.codegen.wholeStage=true
--CONFIG_DIM1 spark.sql.codegen.wholeStage=false,spark.sql.codegen.factoryMode=CODEGEN_ONLY
--CONFIG_DIM1 spark.sql.codegen.wholeStage=false,spark.sql.codegen.factoryMode=NO_CODEGEN
--SET spark.sql.operatorPipeSyntaxEnabled=true
--SET spark.sql.timestampNanosTypes.enabled=true

SET spark.sql.gapFillRelationOperator.enabled = true;

-- Without FILL, added rows are NULL. Each device has its own range. The row at 7 minutes past
-- midnight is not on the grid, so a row is also added at midnight.
SELECT device_id, ts, battery_pct, is_gen
FROM VALUES
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90),
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 75),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:07:00', 60),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:30:00', 50)
  AS T(device_id, ts, battery_pct)
GAP FILL (
  PARTITION BY device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  IS_GENERATED AS is_gen)
ORDER BY device_id, ts;

-- PARTITION BY can name two columns, and each pair of their values is one series.
SELECT region, device_id, ts, battery_pct, is_gen
FROM VALUES
  ('eu', 'p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90),
  ('eu', 'p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 75),
  ('eu', 'p2', TIMESTAMP_NTZ '2026-01-01 00:00:00', 40),
  ('eu', 'p2', TIMESTAMP_NTZ '2026-01-01 00:30:00', 30),
  ('us', 'p1', TIMESTAMP_NTZ '2026-01-01 00:15:00', 60),
  ('us', 'p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 50)
  AS T(region, device_id, ts, battery_pct)
GAP FILL (
  PARTITION BY region, device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  IS_GENERATED AS is_gen)
ORDER BY region, device_id, ts;

-- Without PARTITION BY, all rows form one series. RANGE BETWEEN extends the range past the data.
-- FFILL carries the last value forward, and LINEAR gives NULL at both edges.
SELECT ts, ffill_pct, linear_pct
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:15:00', 60, 60),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', 55, 55)
  AS T(ts, ffill_pct, linear_pct)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 01:00:00'
  FILL (ffill_pct FFILL, linear_pct LINEAR))
ORDER BY ts;

-- The same with FFILL only. The added rows get NULL in linear_pct.
SELECT ts, ffill_pct, linear_pct
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:15:00', 60, 60),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', 55, 55)
  AS T(ts, ffill_pct, linear_pct)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 01:00:00'
  FILL (ffill_pct FFILL))
ORDER BY ts;

-- The first gap is filled. The second gap is longer than MAX GAP, so no rows are added in it.
SELECT ts, battery_pct
FROM VALUES
  ('p4', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90),
  ('p4', TIMESTAMP_NTZ '2026-01-01 00:30:00', 85),
  ('p4', TIMESTAMP_NTZ '2026-01-01 01:30:00', 60)
  AS T(device_id, ts, battery_pct)
GAP FILL (
  PARTITION BY device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  MAX GAP INTERVAL 40 MINUTES
  FILL (battery_pct FORWARD FILL))
ORDER BY ts;

-- Aggregate the readings into bins first, then fill the empty bins.
WITH per_bucket AS (
  SELECT device_id, TIME_BUCKET(INTERVAL 15 MINUTES, ts) AS ts, avg(battery_pct) AS battery_pct
  FROM VALUES
    ('p1', TIMESTAMP_NTZ '2026-01-01 00:02:00', 91),
    ('p1', TIMESTAMP_NTZ '2026-01-01 00:08:00', 89),
    ('p1', TIMESTAMP_NTZ '2026-01-01 00:50:00', 72)
    AS T(device_id, ts, battery_pct)
  GROUP BY ALL)
SELECT device_id, ts, battery_pct, is_gen
FROM per_bucket GAP FILL (
  PARTITION BY device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  FILL (battery_pct LINEAR)
  IS_GENERATED AS is_gen)
ORDER BY device_id, ts;

-- ALIGN TO moves the grid by 5 minutes. The bin width, origin and constant are expressions.
SELECT device_id, ts, bin_start, battery_pct, status, note, is_gen
FROM VALUES
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:05:00', 90, 'charging', 'start'),
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:50:00', 75, 'idle', 'end'),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:12:00', 60, 'idle', 'only')
  AS T(device_id, ts, battery_pct, status, note)
GAP FILL (
  PARTITION BY device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 5 MINUTES * 3
  ALIGN TO TIMESTAMP_NTZ '1970-01-01 00:00:00' + INTERVAL 5 MINUTES
  FILL (battery_pct LINEAR, status CONSTANT upper('unknown'))
  BIN_START
  IS_GENERATED AS is_gen)
ORDER BY device_id, ts;

-- The same, with CONSTANT and NULL in place of LINEAR.
SELECT device_id, ts, bin_start, battery_pct, status, note, is_gen
FROM VALUES
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:05:00', 90, 'charging', 'start'),
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:50:00', 75, 'idle', 'end'),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:12:00', 60, 'idle', 'only')
  AS T(device_id, ts, battery_pct, status, note)
GAP FILL (
  PARTITION BY device_id
  ORDER BY ts
  BIN WIDTH INTERVAL 5 MINUTES * 3
  ALIGN TO TIMESTAMP_NTZ '1970-01-01 00:00:00' + INTERVAL 5 MINUTES
  FILL (battery_pct CONSTANT -1, status CONSTANT upper('unknown'), note NULL)
  BIN_START
  IS_GENERATED AS is_gen)
ORDER BY device_id, ts;

-- A partition whose times are all NULL gets no added rows, also with RANGE BETWEEN. A row with a
-- NULL time is kept, and its bin start is NULL.
SELECT p, ts, v, bin_start, is_generated
FROM VALUES
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:15:00', 1),
  ('p1', CAST(NULL AS TIMESTAMP_NTZ), 2),
  ('p2', CAST(NULL AS TIMESTAMP_NTZ), 3),
  ('p2', CAST(NULL AS TIMESTAMP_NTZ), 4)
  AS T(p, ts, v)
GAP FILL (
  PARTITION BY p
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 01:00:00'
  FILL (v FFILL)
  BIN_START
  IS_GENERATED)
ORDER BY p, ts, v;

-- An empty input gives an empty result, also with RANGE BETWEEN.
SELECT *
FROM (
  SELECT * FROM VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1) AS T(p, ts, v)
  WHERE v > 1)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 01:00:00');

-- FFILL fills a TIMESTAMP_NTZ(9) column, here in the pipe form.
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00', '2026-01-01 00:00:00.123456789'),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', '2026-01-01 00:30:00.987654321')
  AS T(ts, s)
|> SELECT ts, CAST(s AS TIMESTAMP_NTZ(9)) AS t9
|> GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  FILL (t9 FFILL)
  IS_GENERATED)
|> SELECT ts, CAST(t9 AS STRING) AS t9, is_generated
|> ORDER BY ts;

-- TIMESTAMP bins of a day follow the session time zone, so the day of the clock change is 23
-- hours long.
SET TIME ZONE 'America/Los_Angeles';
SELECT ts, bin_start, is_generated
FROM VALUES
  (TIMESTAMP '2026-03-07 00:00:00'),
  (TIMESTAMP '2026-03-10 00:00:00')
  AS T(ts)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 1 DAY
  BIN_START
  IS_GENERATED)
ORDER BY ts;

-- BFILL takes the first non-NULL value after the gap.
SELECT ts, v, is_generated
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00', 1),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 01:00:00', 3)
  AS T(ts, v)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  FILL (v BFILL)
  IS_GENERATED)
ORDER BY ts;

-- LINEAR skips NULL values. Integers and DECIMAL are exact and rounded once, half away from
-- zero. DOUBLE is computed in DOUBLE.
SELECT ts, i, d, f, is_generated
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00', 0, 0.00BD, 0.0D),
  (TIMESTAMP_NTZ '2026-01-01 00:20:00', NULL, NULL, NULL),
  (TIMESTAMP_NTZ '2026-01-01 01:00:00', 1, 1.01BD, 1.0D)
  AS T(ts, i, d, f)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  FILL (i LINEAR, d LINEAR, f LINEAR)
  IS_GENERATED)
ORDER BY ts;

-- FLOAT LINEAR is computed in DOUBLE and rounded once to FLOAT. Between two -0.0 values it gives
-- 0.0, since -0.0 + 0.0 is 0.0. From -0.0 to the smallest negative FLOAT, the value at a third of
-- the gap rounds to zero from below, so it is -0.0.
SELECT k, ts, f, is_generated
FROM VALUES
  ('a', TIMESTAMP_NTZ '2026-01-01 00:00:00', CAST('-0.0' AS FLOAT)),
  ('a', TIMESTAMP_NTZ '2026-01-01 00:45:00', CAST('-0.0' AS FLOAT)),
  ('b', TIMESTAMP_NTZ '2026-01-01 00:00:00', CAST('-0.0' AS FLOAT)),
  ('b', TIMESTAMP_NTZ '2026-01-01 00:45:00', CAST('-1.4E-45' AS FLOAT))
  AS T(k, ts, f)
GAP FILL (
  PARTITION BY k
  ORDER BY ts
  BIN WIDTH INTERVAL 15 MINUTES
  FILL (f LINEAR)
  IS_GENERATED)
ORDER BY k, ts;

-- A DATE time column has whole day bins from DATE '1970-01-01'.
SELECT d, v, bin_start, is_generated
FROM VALUES
  (DATE '2026-01-01', 1),
  (DATE '2026-01-04', 4)
  AS T(d, v)
GAP FILL (
  ORDER BY d
  BIN WIDTH INTERVAL 1 DAY
  FILL (v FFILL)
  BIN_START
  IS_GENERATED)
ORDER BY d;

-- A DATE bin width can be written in hours, and MAX GAP counts 24 hours a day.
SELECT d, v, bin_start, is_generated
FROM VALUES
  (DATE '2026-01-03', 1),
  (DATE '2026-01-05', 2),
  (DATE '2026-01-10', 3)
  AS T(d, v)
GAP FILL (
  ORDER BY d
  BIN WIDTH INTERVAL '48' HOUR
  RANGE BETWEEN DATE '2026-01-01' AND DATE '2026-01-12'
  MAX GAP INTERVAL 2 DAYS
  FILL (v CONSTANT 0)
  BIN_START
  IS_GENERATED)
ORDER BY d;

-- An added row outside the years 1 to 9999 fails the query.
SELECT *
FROM VALUES
  (TIMESTAMP_NTZ '9999-12-31 00:00:00'),
  (TIMESTAMP_NTZ '9999-12-31 00:00:00' + INTERVAL 2 DAYS)
  AS T(ts)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 1 DAY);

-- One row would add a row for every second from the year 1 to the year 9999.
SELECT *
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00')
  AS T(ts)
GAP FILL (
  ORDER BY ts
  BIN WIDTH INTERVAL 1 SECOND
  RANGE BETWEEN TIMESTAMP_NTZ '0001-01-01 00:00:00' AND TIMESTAMP_NTZ '9999-12-31 00:00:00');

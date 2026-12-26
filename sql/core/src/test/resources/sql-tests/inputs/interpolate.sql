-- Tests for the INTERPOLATE_FFILL, INTERPOLATE_BFILL and INTERPOLATE_LINEAR window functions.

SET spark.sql.interpolateFunctions.enabled = true;

CREATE OR REPLACE TEMPORARY VIEW readings AS SELECT * FROM VALUES
  ('p1', NULL, 20),
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL),
  ('p1', TIMESTAMP_NTZ '2026-01-01 00:15:00', 10),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL),
  ('p2', TIMESTAMP_NTZ '2026-01-01 00:15:00', 30)
  AS t(device_id, ts, v);

-- FFILL, BFILL and LINEAR on the same rows.
SELECT ts, v,
  INTERPOLATE_FFILL(v) OVER (ORDER BY ts) AS ffill,
  INTERPOLATE_BFILL(v) OVER (ORDER BY ts) AS bfill,
  INTERPOLATE_LINEAR(v) OVER (ORDER BY ts) AS linear
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 00:15:00', 90),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 00:45:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 01:00:00', 75),
  (TIMESTAMP_NTZ '2026-01-01 01:15:00', NULL)
  AS t(ts, v)
ORDER BY ts;

-- Each device is filled on its own. The row with a NULL ts keeps its value 20, and it does not
-- fill the 00:00 row.
SELECT device_id, ts, v,
  INTERPOLATE_FFILL(v) OVER (PARTITION BY device_id ORDER BY ts) AS ffill,
  INTERPOLATE_BFILL(v) OVER (PARTITION BY device_id ORDER BY ts) AS bfill
FROM readings
ORDER BY device_id, ts;

-- With ORDER BY DESC, FFILL takes the value of the nearest later time.
SELECT device_id, ts, v,
  INTERPOLATE_FFILL(v) OVER (PARTITION BY device_id ORDER BY ts DESC) AS ffill,
  INTERPOLATE_BFILL(v) OVER (PARTITION BY device_id ORDER BY ts DESC NULLS FIRST) AS bfill,
  INTERPOLATE_LINEAR(v) OVER (PARTITION BY device_id ORDER BY ts DESC) AS linear
FROM readings
ORDER BY device_id, ts;

-- A named window, used by three functions, and a DATE ORDER BY.
SELECT dt, v, INTERPOLATE_FFILL(v) OVER w AS ffill, INTERPOLATE_BFILL(v) OVER w AS bfill,
  INTERPOLATE_LINEAR(v) OVER w AS linear
FROM VALUES (DATE '2026-01-01', 90), (DATE '2026-01-02', NULL), (DATE '2026-01-03', 80) AS t(dt, v)
WINDOW w AS (ORDER BY dt)
ORDER BY dt;

-- The column name of a call without an alias.
SELECT INTERPOLATE_FFILL(v) OVER (PARTITION BY device_id ORDER BY ts)
FROM readings WHERE device_id = 'p2';

-- A STRING value and a value over an aggregate.
SELECT ts, INTERPOLATE_FFILL(CAST(max(v) AS STRING)) OVER (ORDER BY ts) AS ffill
FROM readings WHERE device_id = 'p1'
GROUP BY ts
ORDER BY ts;

-- An aggregate ORDER BY expression in a GROUP BY query. d2 has no value, so FFILL takes the value
-- of d1, which has the earlier max(ts), BFILL takes the value of d3, and LINEAR takes 17, the value
-- at 00:10 on the line from 10 at 00:05 to 30 at 00:20.
SELECT device_id, max(ts) AS last_ts, max(v) AS v,
  INTERPOLATE_FFILL(max(v)) OVER (ORDER BY max(ts)) AS ffill,
  INTERPOLATE_BFILL(max(v)) OVER (ORDER BY max(ts)) AS bfill,
  INTERPOLATE_LINEAR(max(v)) OVER (ORDER BY max(ts)) AS linear
FROM VALUES
  ('d1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 10),
  ('d1', TIMESTAMP_NTZ '2026-01-01 00:05:00', NULL),
  ('d2', TIMESTAMP_NTZ '2026-01-01 00:10:00', NULL),
  ('d3', TIMESTAMP_NTZ '2026-01-01 00:20:00', 30)
  AS t(device_id, ts, v)
GROUP BY device_id
ORDER BY device_id;

-- LINEAR rounds a DECIMAL value once, half away from zero, and keeps its type.
SELECT ts, INTERPOLATE_LINEAR(v) OVER (ORDER BY ts) AS linear
FROM VALUES
  (TIMESTAMP_NTZ '2026-01-01 00:00:00', 1.00BD),
  (TIMESTAMP_NTZ '2026-01-01 00:10:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 00:15:00', NULL),
  (TIMESTAMP_NTZ '2026-01-01 00:30:00', 2.01BD)
  AS t(ts, v)
ORDER BY ts;

-- LINEAR takes a numeric value only.
SELECT INTERPOLATE_LINEAR(CAST(v AS STRING)) OVER (ORDER BY ts) FROM readings;

-- A window frame other than the frame of the function is not allowed, also in a named window.
SELECT INTERPOLATE_FFILL(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM readings;

SELECT INTERPOLATE_FFILL(v) OVER w
FROM readings
WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

-- The whole partition in RANGE is not allowed.
SELECT INTERPOLATE_BFILL(v)
  OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM readings;

-- The frame of the function is allowed, as LEAD and LAG allow their own frame. It is the frame
-- that a call gets when it has none: the rows up to the current row for FFILL, and the whole
-- partition in rows for BFILL and LINEAR.
SELECT device_id, ts, v,
  INTERPOLATE_FFILL(v) OVER (PARTITION BY device_id ORDER BY ts
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ffill,
  INTERPOLATE_BFILL(v) OVER w AS bfill,
  INTERPOLATE_LINEAR(v) OVER w AS linear
FROM readings
WINDOW w AS (PARTITION BY device_id ORDER BY ts
  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY device_id, ts;

-- The frame of BFILL and LINEAR is not allowed for FFILL, also in a named window.
SELECT INTERPOLATE_FFILL(v)
  OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM readings;

SELECT INTERPOLATE_FFILL(v) OVER w, INTERPOLATE_BFILL(v) OVER w
FROM readings
WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING);

-- The frame of FFILL is not allowed for BFILL and LINEAR.
SELECT INTERPOLATE_BFILL(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM readings;

-- LEAD and LAG raise the same error.
SELECT LEAD(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM readings;

-- Exactly one ORDER BY expression, of type TIMESTAMP, TIMESTAMP_NTZ or DATE.
SELECT INTERPOLATE_FFILL(v) OVER (ORDER BY ts, v) FROM readings;

SELECT INTERPOLATE_BFILL(v) OVER (ORDER BY v) FROM readings;

SELECT INTERPOLATE_FFILL(v) OVER (PARTITION BY device_id) FROM readings;

-- IGNORE NULLS, RESPECT NULLS and DISTINCT are not allowed.
SELECT INTERPOLATE_FFILL(v) IGNORE NULLS OVER (ORDER BY ts) FROM readings;

SELECT INTERPOLATE_BFILL(v) RESPECT NULLS OVER (ORDER BY ts) FROM readings;

SELECT INTERPOLATE_FFILL(v) RESPECT NULLS OVER (ORDER BY ts) FROM readings;

SELECT INTERPOLATE_FFILL(DISTINCT v) OVER (ORDER BY ts) FROM readings;

-- An INTERPOLATE function needs OVER.
SELECT INTERPOLATE_BFILL(v) FROM readings;

SELECT INTERPOLATE_FFILL(v) FROM readings;

-- The functions are off while the gate is off.
SET spark.sql.interpolateFunctions.enabled = false;

SELECT INTERPOLATE_FFILL(v) OVER (ORDER BY ts) FROM readings;

DROP VIEW readings;

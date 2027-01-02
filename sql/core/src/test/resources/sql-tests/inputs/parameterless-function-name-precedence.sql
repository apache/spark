-- Precedence between parameterless built-in functions and other resolution candidates
-- (column, LCA, outer reference, session variable). The outer-reference cases for
-- `current_time` are omitted because the value is non-deterministic; other `current_time`
-- patterns are covered (column-wins below, and the UDF-param case in the companion
-- sql-udf-name-precedence.sql).

CREATE OR REPLACE TEMPORARY VIEW v_user AS SELECT 'admin.admin' AS current_user;
CREATE OR REPLACE TEMPORARY VIEW v_time AS SELECT CAST(0 AS INT) AS current_time;

-- Column wins over parameterless function.
SELECT current_user FROM v_user;
SELECT current_time FROM v_time;

-- Parameterless function wins over LCA. Compared against `current_user()` (with alias) so
-- the golden stays stable across test envs that return different user names.
SELECT 'abc' AS current_user, current_user = current_user() AS function_won;

-- Parameterless function wins over outer reference.
SELECT (SELECT current_user) = current_user() AS function_won FROM v_user;

DECLARE current_user = 'abc';

-- Column wins over both the parameterless function and the session variable.
SELECT current_user, current_user FROM v_user;

DROP TEMPORARY VARIABLE current_user;

-- Parameterless function wins over outer reference (current_date / current_timestamp).
-- typeof keeps the golden stable across clock changes.
WITH t1 AS (SELECT 1 AS current_date)
SELECT typeof((SELECT current_date)) FROM t1;

WITH t1 AS (SELECT 1 AS current_timestamp)
SELECT typeof((SELECT current_timestamp)) FROM t1;

-- Parameterless function wins over outer reference (user / session_user).
WITH t1 AS (SELECT 1 AS user)
SELECT (SELECT user) = current_user() AS function_won FROM t1;

WITH t1 AS (SELECT 1 AS session_user)
SELECT (SELECT session_user) = current_user() AS function_won FROM t1;

-- grouping__id: the resolution rule applies but the function itself only makes sense
-- inside grouping analytics. Assert the rule fires structurally via type/error pattern.
SELECT typeof(grouping__id) FROM v_user GROUP BY current_user GROUPING SETS ((current_user));

-- The ORDER BY cases below pin the fixed-point analyzer. The single-pass resolver already picks
-- the same names, see SinglePassResolverDualRunSuite.
SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false;

-- In ORDER BY, a column below the SELECT list wins over the parameterless function.
SELECT a FROM (SELECT a, `current_date` FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`))
ORDER BY current_date, a;

-- In ORDER BY over an aggregate, a grouping column wins over the parameterless function.
SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
GROUP BY current_date ORDER BY current_date;

SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)
GROUP BY a ORDER BY max(current_date);

-- In ORDER BY, the parameterless function is used if there is no such column, or if the column
-- can not be used because it is not grouped.
SELECT a FROM VALUES (2), (1) AS t(a) ORDER BY current_date, a;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`)
GROUP BY a ORDER BY current_date, a;

-- Also where the type of the column that is not grouped does not fit where the name is used.
SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`)
GROUP BY a ORDER BY current_date < DATE '2030-01-01', a;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`)
GROUP BY a ORDER BY date_add(current_date, 1), a;

SET spark.sql.legacy.keepInputColumnCoercionOnReResolution=true;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`)
GROUP BY a ORDER BY current_date = '2020-01-01', a;

RESET spark.sql.legacy.keepInputColumnCoercionOnReResolution;

-- With grouping analytics, a grouping column wins over the parameterless function. The second
-- sort key shows which one is used: the column sorts the counts 2, 1 (3, 2, 1 with the NULL row
-- of ROLLUP), and the function would sort them by count.
SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
GROUP BY current_date GROUPING SETS ((current_date)) ORDER BY current_date, count(*);

SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
GROUP BY ROLLUP(current_date) ORDER BY current_date, count(*);

-- SORT BY, DISTRIBUTE BY and CLUSTER BY also use a column below the SELECT list. The analyzed
-- plans show the column.
SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) SORT BY current_date;

SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) DISTRIBUTE BY current_date;

SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) CLUSTER BY current_date;

SELECT /*+ REPARTITION(current_date) */ a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`);

SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
GROUP BY current_date DISTRIBUTE BY current_date;

-- A filter uses a column of its input before the parameterless function. SQL WHERE is below the
-- SELECT list, so it sees the column. HAVING sees a grouping column, and for a column that is
-- not grouped it uses the function. A pipe WHERE after a pipe SELECT sees only the columns of
-- that SELECT, so it uses the function. The column drops the row where it is NULL, and the
-- function keeps both rows.
SELECT a FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)
WHERE current_date IS NOT NULL;

SELECT a FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)
GROUP BY a, current_date HAVING current_date IS NOT NULL;

SELECT a FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)
GROUP BY a HAVING current_date IS NOT NULL;

FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)
|> SELECT a
|> WHERE current_date IS NOT NULL;

-- With the legacy parser config, HAVING without GROUP BY is a filter on top of the SELECT list,
-- so it uses the column below that list.
SET spark.sql.legacy.parser.havingWithoutGroupByAsWhere=true;

SELECT a FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)
HAVING current_date IS NOT NULL;

RESET spark.sql.legacy.parser.havingWithoutGroupByAsWhere;

-- A part of a sort key that is a whole grouping expression keeps its column. A column that is
-- only inside a grouping expression is not grouped, so its name is the parameterless function.
SELECT `current_date` + 1 AS x FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)
GROUP BY `current_date` + 1 ORDER BY current_date + 1 DESC;

SELECT `current_date` + 1 AS x FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)
GROUP BY `current_date` + 1 ORDER BY current_date < DATE '2030-01-01', x;

-- The other parameterless functions follow the same rule. The column sorts the counts 2, 1, and
-- the function would sort them by count.
SELECT count(*) FROM VALUES ('b'), ('a'), ('a') AS t(`user`) GROUP BY user ORDER BY user, count(*);

SELECT /*+ REPARTITION_BY_RANGE(current_date) */ a
FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`);

-- A column below the SELECT list whose type does not fit where the name is used now fails.
SELECT a FROM VALUES (1, 20) AS t(a, `current_date`) ORDER BY current_date < DATE '2030-01-01';

-- A column name matches with the case sensitivity of the session, and the parameterless
-- function is used when no column matches.
SET spark.sql.caseSensitive=true;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `CURRENT_DATE`) ORDER BY current_date, a;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `CURRENT_DATE`) ORDER BY CURRENT_DATE, a;

RESET spark.sql.caseSensitive;

-- When reserved keywords are enforced, the parser makes an unquoted name the function, and a
-- name quoted with backticks still uses the column. Reserved keywords need ANSI mode.
SET spark.sql.ansi.enabled=true;
SET spark.sql.ansi.enforceReservedKeywords=true;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`) ORDER BY current_date, a;

SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`) ORDER BY `current_date`, a;

RESET spark.sql.ansi.enforceReservedKeywords;
RESET spark.sql.ansi.enabled;

-- The legacy config brings back the parameterless function.
SET spark.sql.legacy.literalFunctionBeforeMissingColumn=true;

SELECT a FROM (SELECT a, `current_date` FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`))
ORDER BY current_date, a;

SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) CLUSTER BY current_date;

SELECT a FROM VALUES (1, 20) AS t(a, `current_date`) ORDER BY current_date < DATE '2030-01-01';

RESET spark.sql.legacy.literalFunctionBeforeMissingColumn;

RESET spark.sql.analyzer.singlePassResolver.enabledTentatively;

DROP VIEW v_user;
DROP VIEW v_time;

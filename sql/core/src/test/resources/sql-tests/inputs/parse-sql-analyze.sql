-- End-to-end coverage for parse_sql ANALYZE mode (SPARK-60621).
--SET spark.sql.function.parseSql.enabled=true

-- default PARSE and explicit PARSE agree
SELECT parse_sql('SELECT 1 AS a');
SELECT parse_sql('SELECT 1 AS a', 'PARSE');

-- ANALYZE types literals without catalog objects
SELECT parse_sql('SELECT 1 AS a', 'ANALYZE');
SELECT get_json_object(parse_sql('SELECT 1 AS a', 'analyze'), '$[0].select_list[0].type.name');

-- missing relation: parse succeeds, analyze reports JSON error
SELECT get_json_object(parse_sql('SELECT a FROM missing_parse_sql_analyze_t', 'ANALYZE'),
  '$[0].parse_success');
SELECT get_json_object(parse_sql('SELECT a FROM missing_parse_sql_analyze_t', 'ANALYZE'),
  '$[0].analyze_success');
SELECT get_json_object(parse_sql('SELECT a FROM missing_parse_sql_analyze_t', 'ANALYZE'),
  '$[0].error.errorClass');
SELECT get_json_object(parse_sql('SELECT a FROM missing_parse_sql_analyze_t', 'ANALYZE'),
  '$[0].source_table_references[0][0]');
SELECT get_json_object(parse_sql('SELECT a FROM missing_parse_sql_analyze_t', 'ANALYZE'),
  '$[0].source_table_references[0][1]');

CREATE OR REPLACE TEMP VIEW parse_sql_analyze_v AS SELECT 1 AS a, 'x' AS b;
SELECT parse_sql('SELECT a, b FROM parse_sql_analyze_v', 'ANALYZE');
DROP VIEW parse_sql_analyze_v;

CREATE TABLE parse_sql_analyze_t (a INT, b STRING) USING parquet;
SELECT parse_sql('SELECT count(a) AS c FROM parse_sql_analyze_t', 'ANALYZE');
DROP TABLE parse_sql_analyze_t;

-- invalid mode fails the query
SELECT parse_sql('SELECT 1', 'bogus');

-- named mode argument
SELECT get_json_object(parse_sql('SELECT 1 AS a', mode => 'ANALYZE'), '$[0].select_list[0].type.name');

-- ANALYZE inherits the invoker schema
CREATE DATABASE parse_sql_ctx_a;
CREATE TABLE parse_sql_ctx_a.t (a INT) USING parquet;
USE parse_sql_ctx_a;
SELECT get_json_object(parse_sql('SELECT a FROM t', 'ANALYZE'), '$[0].analyze_success');
SELECT get_json_object(parse_sql('SELECT a FROM t', 'ANALYZE'),
  '$[0].source_table_references[0][1]');
SELECT current_schema();
USE default;
DROP TABLE parse_sql_ctx_a.t;
DROP DATABASE parse_sql_ctx_a;

-- SQL script: locals by scope and label, FOR columns, and supplied relations
--QUERY-DELIMITER-START
SELECT parse_sql(
'BEGIN
   DECLARE n INT DEFAULT 0;
   outer_blk: BEGIN
     DECLARE n STRING DEFAULT ''x'';
     INSERT INTO parse_sql_script_t VALUES (1, n);
   END outer_blk;
   FOR r AS SELECT id, name FROM parse_sql_script_t AS s DO
     SET n = n + r.id;
   END FOR;
   SELECT n AS total, missing_v AS m;
 END',
 'ANALYZE',
 relations => array(named_struct('name', 'parse_sql_script_t', 'schema', 'id INT, name STRING')));
--QUERY-DELIMITER-END

-- A cursor can read a view created after DECLARE. Its question mark belongs to OPEN.
SET spark.sql.analyzer.singlePassResolver.enabled=false;
SET spark.sql.scripting.cursorEnabled=true;
--QUERY-DELIMITER-START
SELECT parse_sql(
  'BEGIN
     DECLARE c CURSOR FOR SELECT a + ? AS n FROM parse_sql_cursor_v;
     CREATE TEMP VIEW parse_sql_cursor_v AS SELECT 1 AS a;
     OPEN c USING 2;
     CLOSE c;
   END',
  'ANALYZE');
--QUERY-DELIMITER-END

-- As during execution, variables without a declared type have nullable nested values.
--QUERY-DELIMITER-START
SELECT parse_sql(
'BEGIN
   DECLARE v = array(1);
   FOR r AS SELECT named_struct(''x'', 1) AS s DO
     SELECT v, s;
   END FOR;
 END',
 'ANALYZE');
--QUERY-DELIMITER-END

-- A NULL default cannot fail, so the handler can use the cursor that is declared after it.
--QUERY-DELIMITER-START
SELECT parse_sql(
'BEGIN
   DECLARE v STRUCT<a: INT NOT NULL> DEFAULT NULL;
   DECLARE c CURSOR FOR SELECT 1 AS n;
   DECLARE EXIT HANDLER FOR SQLEXCEPTION CLOSE c;
   OPEN c;
   CLOSE c;
 END',
 'ANALYZE');
--QUERY-DELIMITER-END

-- This default can fail before the cursor is declared.
--QUERY-DELIMITER-START
SELECT parse_sql(
'BEGIN
   DECLARE v STRUCT<a: INT NOT NULL> DEFAULT named_struct(''a'', CAST(NULL AS INT));
   DECLARE c CURSOR FOR SELECT 1 AS n;
   DECLARE EXIT HANDLER FOR SQLEXCEPTION CLOSE c;
   OPEN c;
   CLOSE c;
 END',
 'ANALYZE');
--QUERY-DELIMITER-END

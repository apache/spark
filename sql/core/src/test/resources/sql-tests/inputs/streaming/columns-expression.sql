-- COLUMNS(...) in a streaming flow expands against the columns of the streaming source, as it
-- does for a batch query.

DROP TABLE IF EXISTS streaming_sql_golden_columns_expression_source;
DROP TABLE IF EXISTS streaming_sql_golden_columns_expression_sink;

CREATE TABLE streaming_sql_golden_columns_expression_source
  (id INT, temp_a DOUBLE, temp_b DOUBLE, note STRING) USING parquet;
INSERT INTO streaming_sql_golden_columns_expression_source
VALUES (1, 10.0D, 20.0D, 'x'), (2, NULL, 25.0D, 'y'), (3, 30.0D, 35.0D, NULL);

CREATE TABLE streaming_sql_golden_columns_expression_sink
  (id INT, temp_a DOUBLE, temp_b DOUBLE) USING parquet;

-- Keep the rows whose temp_ columns are all set, and write only the id and temp_ columns.
CREATE FLOW streaming_sql_golden_columns_expression_flow AS
INSERT INTO streaming_sql_golden_columns_expression_sink BY NAME
SELECT COLUMNS(c -> c = 'id' OR c LIKE 'temp%')
FROM STREAM(streaming_sql_golden_columns_expression_source)
WHERE COLUMNS('temp_.*') IS NOT NULL;

REFRESH FLOW streaming_sql_golden_columns_expression_flow;

SELECT * FROM streaming_sql_golden_columns_expression_sink ORDER BY id;

INSERT INTO streaming_sql_golden_columns_expression_source VALUES (4, 40.0D, 45.0D, 'z');

REFRESH FLOW streaming_sql_golden_columns_expression_flow;

SELECT * FROM streaming_sql_golden_columns_expression_sink ORDER BY id;

DROP TABLE streaming_sql_golden_columns_expression_source;
DROP TABLE streaming_sql_golden_columns_expression_sink;

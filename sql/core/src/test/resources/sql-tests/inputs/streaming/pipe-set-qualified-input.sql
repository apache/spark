-- Streaming flows in which a table alias refers to the original value of a column that |> SET
-- replaces or |> DROP removes.
DROP TABLE IF EXISTS streaming_sql_golden_pipe_set_input_source;
DROP TABLE IF EXISTS streaming_sql_golden_pipe_set_input_set_sink;
DROP TABLE IF EXISTS streaming_sql_golden_pipe_set_input_drop_sink;

CREATE TABLE streaming_sql_golden_pipe_set_input_source (id INT, uri STRING) USING parquet;
INSERT INTO streaming_sql_golden_pipe_set_input_source VALUES
  (1, '/API/v1/users'),
  (2, '/home');

CREATE TABLE streaming_sql_golden_pipe_set_input_set_sink (
  id INT, uri STRING, original_uri STRING) USING parquet;

CREATE TABLE streaming_sql_golden_pipe_set_input_drop_sink (id INT, uri STRING) USING parquet;

-- The alias refers to the value of the column before SET replaces it.
CREATE FLOW streaming_sql_golden_pipe_set_input_set_flow AS
INSERT INTO streaming_sql_golden_pipe_set_input_set_sink BY NAME
FROM STREAM(streaming_sql_golden_pipe_set_input_source) AS s
|> SET uri = lower(uri)
|> SELECT id, uri, s.uri AS original_uri;

-- A qualified star of the alias returns the original row, including the column DROP removes.
CREATE FLOW streaming_sql_golden_pipe_set_input_drop_flow AS
INSERT INTO streaming_sql_golden_pipe_set_input_drop_sink BY NAME
FROM STREAM(streaming_sql_golden_pipe_set_input_source) AS s
|> DROP uri
|> SELECT s.*;

REFRESH FLOW streaming_sql_golden_pipe_set_input_set_flow;

REFRESH FLOW streaming_sql_golden_pipe_set_input_drop_flow;

SELECT * FROM streaming_sql_golden_pipe_set_input_set_sink ORDER BY id;

SELECT * FROM streaming_sql_golden_pipe_set_input_drop_sink ORDER BY id;

DROP TABLE streaming_sql_golden_pipe_set_input_source;
DROP TABLE streaming_sql_golden_pipe_set_input_set_sink;
DROP TABLE streaming_sql_golden_pipe_set_input_drop_sink;

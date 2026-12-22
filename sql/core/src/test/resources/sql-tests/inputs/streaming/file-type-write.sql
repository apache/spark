-- A function that writes a file in a streaming query. The sink of a flow stores its result, so the
-- function is admitted. The files are written under the warehouse directory, and overwritten.
DROP TABLE IF EXISTS streaming_sql_golden_file_write_source;
DROP TABLE IF EXISTS streaming_sql_golden_file_write_sink;

CREATE TABLE streaming_sql_golden_file_write_source (id INT, name STRING) USING parquet;
INSERT INTO streaming_sql_golden_file_write_source VALUES (1, 'alpha'), (2, 'beta');

CREATE TABLE streaming_sql_golden_file_write_sink (id INT, f FILE EXTERNAL) USING parquet;

CREATE FLOW streaming_sql_golden_file_write_flow AS
INSERT INTO streaming_sql_golden_file_write_sink BY NAME
SELECT id, create_file(name, '${spark.sql.warehouse.dir}/streaming_file_write/' || CAST(id AS STRING) || '.txt', 'overwrite') AS f
FROM STREAM(streaming_sql_golden_file_write_source);

REFRESH FLOW streaming_sql_golden_file_write_flow;

SELECT id, CAST(f AS STRING), f.size, f.content_type FROM streaming_sql_golden_file_write_sink ORDER BY id;

DROP TABLE streaming_sql_golden_file_write_sink;
DROP TABLE streaming_sql_golden_file_write_source;

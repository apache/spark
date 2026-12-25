--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.ansi.enabled=true

DROP TABLE IF EXISTS streaming_sql_object_constructor_source;
DROP TABLE IF EXISTS streaming_sql_object_constructor_sink;

CREATE TABLE streaming_sql_object_constructor_source (id INT) USING parquet;
INSERT INTO streaming_sql_object_constructor_source VALUES (1), (2);
CREATE TABLE streaming_sql_object_constructor_sink (id INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_object_constructor_flow AS
INSERT INTO streaming_sql_object_constructor_sink BY NAME
SELECT id, typeof(object('id', id)) AS shape
FROM STREAM(streaming_sql_object_constructor_source);

REFRESH FLOW streaming_sql_object_constructor_flow;
SELECT * FROM streaming_sql_object_constructor_sink ORDER BY id;

DROP TABLE streaming_sql_object_constructor_source;
DROP TABLE streaming_sql_object_constructor_sink;

SELECT typeof(object());

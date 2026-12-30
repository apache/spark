SET spark.sql.uuidType.enabled=true;
CREATE TABLE uuid_json_source (i INT, s STRING) USING parquet;
INSERT INTO uuid_json_source VALUES
  (1, '{"id":"00112233445566778899AABBCCDDEEFF"}'),
  (2, '{"id":"invalid"}'),
  (3, NULL);
CREATE TABLE uuid_json_sink (i INT, s STRING) USING parquet;

CREATE FLOW uuid_json_flow AS
INSERT INTO uuid_json_sink BY NAME
SELECT i, to_json(from_json(s, 'id UUID'), map('ignoreNullFields', 'false')) AS s
FROM STREAM(uuid_json_source);

REFRESH FLOW uuid_json_flow;
SELECT * FROM uuid_json_sink ORDER BY i;
DROP TABLE uuid_json_source;
DROP TABLE uuid_json_sink;
SET spark.sql.uuidType.enabled=false;

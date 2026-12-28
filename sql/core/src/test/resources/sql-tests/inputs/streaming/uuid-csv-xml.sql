SET spark.sql.uuidType.enabled=true;
CREATE TABLE uuid_text_source (i INT, s STRING) USING parquet;
INSERT INTO uuid_text_source VALUES
  (1, '00112233445566778899AABBCCDDEEFF'),
  (2, 'invalid'),
  (3, NULL);
CREATE TABLE uuid_text_sink (i INT, s STRING) USING parquet;

CREATE FLOW uuid_text_flow AS
INSERT INTO uuid_text_sink BY NAME
SELECT i, to_csv(from_xml(to_xml(from_csv(s, 'id UUID')), 'id UUID')) AS s
FROM STREAM(uuid_text_source);

REFRESH FLOW uuid_text_flow;
SELECT * FROM uuid_text_sink ORDER BY i;
DROP TABLE uuid_text_source;
DROP TABLE uuid_text_sink;
SET spark.sql.uuidType.enabled=false;

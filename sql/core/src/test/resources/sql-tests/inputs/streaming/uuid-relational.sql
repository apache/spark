SET spark.sql.uuidType.enabled=true;
CREATE TABLE uuid_hash_source (pos INT, id UUID) USING parquet;
INSERT INTO uuid_hash_source VALUES
  (1, UUID '00112233445566778899AABBCCDDEEFF'),
  (2, UUID '00112233-4455-6677-8899-aabbccddeeff'),
  (3, NULL);
CREATE TABLE uuid_hash_sink (pos INT, h INT, x BIGINT) USING parquet;

CREATE FLOW uuid_hash_flow AS
INSERT INTO uuid_hash_sink BY NAME
SELECT pos, hash(id) AS h, xxhash64(id) AS x
FROM STREAM(uuid_hash_source);

REFRESH FLOW uuid_hash_flow;
SELECT * FROM uuid_hash_sink ORDER BY pos;
DROP TABLE uuid_hash_source;
DROP TABLE uuid_hash_sink;
SET spark.sql.uuidType.enabled=false;

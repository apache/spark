SET spark.sql.uuidType.enabled=true;

CREATE TABLE uuid_part_source (i INT, p UUID) USING parquet PARTITIONED BY (p);
INSERT INTO uuid_part_source VALUES
  (1, UUID '00112233445566778899AABBCCDDEEFF'),
  (2, NULL);
CREATE TABLE uuid_part_sink (i INT, p UUID) USING parquet PARTITIONED BY (p);

CREATE FLOW uuid_part_flow AS
INSERT INTO uuid_part_sink BY NAME
SELECT i, p FROM STREAM(uuid_part_source);

REFRESH FLOW uuid_part_flow;
SELECT i, p, typeof(p) FROM uuid_part_sink ORDER BY i;
SELECT i FROM uuid_part_sink WHERE p = UUID '00112233-4455-6677-8899-aabbccddeeff';
DROP TABLE uuid_part_source;
DROP TABLE uuid_part_sink;
SET spark.sql.uuidType.enabled=false;

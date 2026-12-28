SET spark.sql.uuidType.enabled=true;
CREATE TABLE uuid_cast_source (id INT, s STRING) USING parquet;
INSERT INTO uuid_cast_source VALUES (1, '00112233445566778899AABBCCDDEEFF'), (2, 'bad'), (3, NULL);
CREATE TABLE uuid_cast_sink (id INT, canonical STRING, via_variant STRING) USING parquet;

CREATE FLOW uuid_cast_flow AS
INSERT INTO uuid_cast_sink BY NAME
SELECT id, CAST(TRY_CAST(s AS UUID) AS STRING) AS canonical,
       CAST(CAST(CAST(TRY_CAST(s AS UUID) AS VARIANT) AS UUID) AS STRING) AS via_variant
FROM STREAM(uuid_cast_source);

REFRESH FLOW uuid_cast_flow;
SELECT * FROM uuid_cast_sink ORDER BY id;
DROP TABLE uuid_cast_source;
DROP TABLE uuid_cast_sink;
SET spark.sql.uuidType.enabled=false;

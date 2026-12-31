SET spark.sql.uuidType.enabled=true;
CREATE TABLE uuid_literal_source (id INT) USING parquet;
INSERT INTO uuid_literal_source VALUES (1), (2);
CREATE TABLE uuid_literal_sink (id INT, is_nil BOOLEAN) USING parquet;

CREATE FLOW uuid_literal_flow AS
INSERT INTO uuid_literal_sink BY NAME
SELECT id, IF(id = 1, UUID '00000000000000000000000000000000',
             UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff') =
           UUID '00000000-0000-0000-0000-000000000000' AS is_nil
FROM STREAM(uuid_literal_source);

REFRESH FLOW uuid_literal_flow;
SELECT * FROM uuid_literal_sink ORDER BY id;
DROP TABLE uuid_literal_source;
DROP TABLE uuid_literal_sink;
SET spark.sql.uuidType.enabled=false;

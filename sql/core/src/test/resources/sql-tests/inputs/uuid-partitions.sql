SET spark.sql.uuidType.enabled=true;

CREATE TABLE uuid_partitions (i INT, p UUID) USING parquet PARTITIONED BY (p);
INSERT INTO uuid_partitions VALUES
  (1, UUID '00112233445566778899AABBCCDDEEFF'),
  (2, NULL);
SHOW PARTITIONS uuid_partitions;
INSERT OVERWRITE uuid_partitions PARTITION (p='00112233445566778899AABBCCDDEEFF') SELECT 3;
SELECT i, p, typeof(p) FROM uuid_partitions ORDER BY i;
SELECT i FROM uuid_partitions WHERE p = UUID '00112233-4455-6677-8899-aabbccddeeff';
DROP TABLE uuid_partitions;

SET spark.sql.uuidType.enabled=false;

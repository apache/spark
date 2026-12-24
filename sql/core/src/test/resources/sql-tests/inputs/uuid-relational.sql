SET spark.sql.uuidType.enabled=true;
CREATE TEMPORARY VIEW uuid_keys AS SELECT * FROM VALUES
  (1, UUID '00000000-0000-0000-0000-000000000000'),
  (2, UUID '00112233445566778899AABBCCDDEEFF'),
  (3, UUID '00112233-4455-6677-8899-aabbccddeeff'),
  (4, UUID '80000000-0000-0000-0000-000000000000'),
  (5, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
  (6, CAST(NULL AS UUID))
  AS t(pos, id);

SELECT pos, hash(id), xxhash64(id), hash(17, id), xxhash64(17, id)
FROM uuid_keys ORDER BY pos;

SELECT id, count(*) FROM uuid_keys GROUP BY id ORDER BY id NULLS LAST;
SELECT count(DISTINCT id), min(id), max(id) FROM uuid_keys;
SELECT l.pos, r.pos FROM uuid_keys l JOIN uuid_keys r ON l.id = r.id ORDER BY l.pos, r.pos;
SELECT pos, row_number() OVER (PARTITION BY id ORDER BY pos),
       lag(id) OVER (ORDER BY id NULLS LAST, pos)
FROM uuid_keys ORDER BY pos;

SELECT id FROM uuid_keys EXCEPT ALL SELECT id FROM uuid_keys WHERE pos IN (1, 2)
ORDER BY id NULLS LAST;
SELECT id FROM uuid_keys INTERSECT SELECT id FROM uuid_keys WHERE pos >= 3
ORDER BY id NULLS LAST;
SELECT pos, array_contains(array(id), id), element_at(map(id, pos), id)
FROM uuid_keys WHERE id IS NOT NULL ORDER BY pos;

-- Read back a typed Parquet column, including NULL and both ends of the UUID range.
CREATE TABLE uuid_parquet_keys USING parquet AS SELECT pos, id FROM uuid_keys;
SELECT pos, typeof(id), id FROM uuid_parquet_keys ORDER BY pos;
DROP TABLE uuid_parquet_keys;

DROP VIEW uuid_keys;
SET spark.sql.uuidType.enabled=false;

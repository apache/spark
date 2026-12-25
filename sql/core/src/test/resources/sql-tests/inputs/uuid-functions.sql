--SET spark.sql.uuidType.enabled=true
--SET spark.sql.session.timeZone=UTC
--SET spark.sql.ansi.enabled=true

-- Keep generated values out of golden output.
SELECT typeof(uuid()), typeof(uuidv4()), typeof(uuidv7()),
       uuid_extract_version(uuidv4()), uuid_extract_version(uuidv7()),
       uuid_extract_timestamp(uuidv7()) IS NOT NULL;

SELECT count(*) FROM range(100)
WHERE CAST(uuidv4(12345) AS STRING) <> uuid(12345);

-- The first three values encode the same instant; the fourth is out of range.
-- Compare instants without letting the JDBC client's time zone affect the result.
SELECT n, uuid_extract_version(u), unix_micros(uuid_extract_timestamp(u)) AS micros
FROM VALUES
  (1, UUID 'c232ab00-9414-11ec-b3c8-9f6bdeced846'),
  (2, UUID '1ec9414c-232a-6b00-b3c8-9f6bdeced846'),
  (3, UUID '017f22e2-79b0-7cc3-98c4-dc0c0c07398f'),
  (4, UUID 'ffffffff-ffff-7fff-8fff-ffffffffffff'),
  (5, UUID '550e8400-e29b-41d4-a716-446655440000'),
  (6, UUID '01890f39-45c7-8abc-8def-0123456789ab'),
  (7, UUID '00000000-0000-0000-0000-000000000000'),
  (8, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
  (9, UUID '550e8400-e29b-41d4-2716-446655440000'),
  (10, UUID '00112233-4455-0677-8899-aabbccddeeff'),
  (11, UUID '00112233-4455-9677-8899-aabbccddeeff'),
  (12, CAST(NULL AS UUID))
AS t(n, u) ORDER BY n;

SELECT uuid_extract_version(CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID));
SELECT uuid_extract_version('550e8400-e29b-41d4-a716-446655440000');
SELECT uuidv7(1);

SET spark.sql.uuidType.enabled=false;
SELECT uuidv4();
SELECT typeof(uuid(1));

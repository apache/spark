-- With the preview off (the default), uuid remains an identifier and uuid() returns STRING.
SET spark.sql.uuidType.enabled=false;
SELECT uuid, typeof(uuid()) FROM VALUES (1) AS t(uuid);
SELECT UUID '00112233-4455-6677-8899-aabbccddeeff';

SET spark.sql.uuidType.enabled=true;
SELECT uuid, typeof(uuid(42)) FROM VALUES (1) AS t(uuid);
SELECT UUID '00112233445566778899AABBCCDDEEFF',
       typeof(UUID '00112233-4455-6677-8899-aabbccddeeff');
SELECT UUID ' 00112233-4455-6677-8899-AABBCCDDEEFF ' =
       UUID '00112233445566778899aabbccddeeff';
SELECT UUID '00000000-0000-0000-0000-000000000000' AS nil,
       UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff' AS max_value,
       UUID '00112233-4455-f677-0899-aabbccddeeff' AS reserved_bits;

CREATE TEMP VIEW uuid_schema_view AS SELECT UUID '00112233445566778899AABBCCDDEEFF' AS id;
DESCRIBE uuid_schema_view;
DROP VIEW uuid_schema_view;

-- Invalid typed literals fail before execution, even in an unused branch.
SELECT IF(false, UUID '550e8400-e29b-41d4-a716-44665544000g', NULL);
SELECT UUID '550e8400-e29b-41d4-a716-44665544 0000';
SELECT UUID '0011223344556677-8899aabbccddeeff';
SELECT UUID '';
SET spark.sql.uuidType.enabled=false;

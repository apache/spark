SET spark.sql.uuidType.enabled=false;
SELECT TRY_CAST('bad' AS UUID);

SET spark.sql.uuidType.enabled=true;
SET spark.sql.ansi.enabled=true;
SELECT CAST('00112233-4455-6677-8899-AABBCCDDEEFF' AS UUID) AS id,
       CAST('00112233445566778899aabbccddeeff' AS UUID) AS compact;
SELECT typeof(CAST(NULL AS UUID)), CAST(CAST(NULL AS UUID) AS STRING),
       CAST(UUID 'ffffffffffffffffffffffffffffffff' AS UUID) AS identity_value;

-- Both CHAR padding and surrounding whitespace in VARCHAR input are ignored.
SET spark.sql.charVarchar.standardSemantics.enabled=true;
SELECT CAST(CAST('00112233445566778899AABBCCDDEEFF' AS CHAR(40)) AS UUID) AS padded,
       CAST(CAST('00112233445566778899AABBCCDDEEFF' AS VARCHAR(40)) AS UUID) AS unpadded,
       TRY_CAST(CAST('00112233445566778899AABBCCDDEEFF ' AS VARCHAR(40)) AS UUID) AS extra_space;
SELECT CAST(id AS STRING), CAST(id AS VARCHAR(36)), length(CAST(id AS CHAR(40))),
       CAST(CAST(id AS CHAR(40)) AS UUID) = id
FROM VALUES (UUID '00112233445566778899AABBCCDDEEFF') AS t(id);
SELECT CAST(UUID '00112233445566778899AABBCCDDEEFF' AS VARCHAR(35));
SELECT TRY_CAST(UUID '00112233445566778899AABBCCDDEEFF' AS CHAR(35));
SET spark.sql.charVarchar.standardSemantics.enabled=false;

SELECT CAST('00112233 445566778899AABBCCDDEEFF' AS UUID);
SELECT TRY_CAST('not-a-uuid' AS UUID);
SET spark.sql.ansi.enabled=false;
SELECT CAST('not-a-uuid' AS UUID), TRY_CAST('not-a-uuid' AS UUID);
SET spark.sql.ansi.enabled=true;

-- Neither CAST nor TRY_CAST accepts unrelated types.
SELECT CAST(X'00112233445566778899AABBCCDDEEFF' AS UUID);
SELECT TRY_CAST(UUID '00112233445566778899AABBCCDDEEFF' AS BINARY);
SELECT TRY_CAST(1 AS UUID);

-- A native VARIANT UUID keeps its tag. A string uses the UUID parser on extraction.
SELECT schema_of_variant(v), CAST(v AS UUID) AS id
FROM (SELECT CAST(UUID '00112233445566778899AABBCCDDEEFF' AS VARIANT) AS v);
SELECT variant_get(parse_json('{"id":"00112233445566778899AABBCCDDEEFF"}'), '$.id', 'UUID') AS id;
SELECT TRY_CAST(parse_json('1') AS UUID), try_variant_get(parse_json('"bad"'), '$', 'UUID');

-- A comparison requires an explicit cast even for a well-formed string literal.
SELECT UUID '00112233445566778899AABBCCDDEEFF' = '00112233445566778899AABBCCDDEEFF';
SELECT UUID '00112233445566778899AABBCCDDEEFF' = CAST(s AS UUID)
FROM VALUES ('00112233445566778899AABBCCDDEEFF') AS t(s);
SET spark.sql.uuidType.enabled=false;

SET spark.sql.uuidType.enabled=true;

SELECT schema_of_json('{"id":"00112233-4455-6677-8899-aabbccddeeff"}') AS inferred;
SELECT to_json(from_json('{"id":"00112233445566778899AABBCCDDEEFF"}', 'id UUID')) AS canonical;
SELECT json_array(id, NULL) AS a, json_object('id': id) AS obj
FROM VALUES (UUID 'ffffffffffffffffffffffffffffffff') AS t(id);
SELECT from_json('{"id":"invalid"}', 'id UUID').id AS invalid,
       from_json('["00112233445566778899AABBCCDDEEFF",null]', 'ARRAY<UUID>') AS ids;
SELECT to_json(map(UUID '00112233445566778899AABBCCDDEEFF', 1));

SET spark.sql.uuidType.enabled=false;

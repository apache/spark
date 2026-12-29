-- The cast of a FILE to BINARY or STRING reads the bytes of the file. The files that these
-- queries refer to do not exist, so that the results do not depend on the machine: the reads
-- that succeed, the content of the files and the code generation modes are covered by
-- FileTypeContentSuite.
--SET spark.sql.fileType.enabled = true
--SET spark.sql.ansi.enabled = true
--SET spark.sql.stableDerivedColumnAlias.enabled = false

--SET spark.sql.codegen.wholeStage = true
--SET spark.sql.adaptive.enabled = false

CREATE TEMPORARY VIEW files AS
SELECT 1 AS id, CAST(named_struct('uri', 'file:///no/such/dir/a.bin', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f
UNION ALL
SELECT 2 AS id, CAST(named_struct('uri', 'file:///no/such/dir/b.bin', 'offset', 5L, 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f
UNION ALL
SELECT 3 AS id, CAST(named_struct('uri', 'file:///no/such/dir/c.bin', 'offset', CAST(NULL AS BIGINT), 'size', -1L, 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f
UNION ALL
SELECT 4 AS id, CAST(named_struct('uri', '', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f
UNION ALL
SELECT 5 AS id, CAST(NULL AS FILE) AS f
UNION ALL
SELECT 6 AS id, CAST(named_struct('uri', 'file:///no/such/dir/d.bin', 'offset', 0L, 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f
UNION ALL
SELECT 7 AS id, CAST(named_struct('uri', 'file:///no/such/dir/e.bin', 'offset', -1L, 'size', 2L, 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) AS f;

-- A read that fails throws, and a TRY_CAST gives NULL.
SELECT CAST(f AS BINARY) FROM files WHERE id = 1;
SELECT CAST(f AS STRING) FROM files WHERE id = 1;
SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 1;
SELECT TRY_CAST(f AS STRING) FROM files WHERE id = 1;
SELECT string(f) FROM files WHERE id = 1;
SELECT binary(f) FROM files WHERE id = 1;

-- A size is required whenever an offset is set, an offset of 0 included.
SELECT CAST(f AS BINARY) FROM files WHERE id = 2;
SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 2;
SELECT CAST(f AS BINARY) FROM files WHERE id = 6;
SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 6;

-- A negative size or offset is an error of the value, whether or not the file exists.
SELECT CAST(f AS STRING) FROM files WHERE id = 3;
SELECT TRY_CAST(f AS STRING) FROM files WHERE id = 3;
SELECT CAST(f AS STRING) FROM files WHERE id = 7;
SELECT TRY_CAST(f AS STRING) FROM files WHERE id = 7;

-- A value that references no data.
SELECT CAST(f AS BINARY) FROM files WHERE id = 4;
SELECT TRY_CAST(f AS BINARY) FROM files WHERE id = 4;

-- A NULL FILE is NULL.
SELECT CAST(f AS BINARY), CAST(f AS STRING), TRY_CAST(f AS STRING), string(f), binary(f)
FROM files WHERE id = 5;

-- The rows that are not selected, and a column that is not used, are not read.
SELECT id, CAST(f AS STRING) FROM files WHERE id = 5;
SELECT id FROM (SELECT id, CAST(f AS STRING) AS s FROM files) ORDER BY id;

-- The name and the type of the column are those of any other cast.
SELECT CAST(f AS BINARY), CAST(f AS STRING), TRY_CAST(f AS BINARY), CAST(f AS STRING COLLATE UTF8_LCASE)
FROM files WHERE id = 5;
SELECT typeof(CAST(f AS BINARY)), typeof(CAST(f AS STRING)), typeof(f) FROM files WHERE id = 5;

-- The plan shows the read of the bytes under the cast.
EXPLAIN EXTENDED SELECT CAST(f AS STRING) FROM files WHERE id = 1;

-- Planning does not read the files that the projections of the view refer to.
EXPLAIN EXTENDED SELECT id, CAST(f AS BINARY) FROM files;

-- Only a cast that is written reads; implicit casts and unsupported target types fail.
SELECT concat(f, 'x') FROM files;
SELECT f = 'x' FROM files;
SELECT f IN ('x', 'y') FROM files;
SELECT coalesce(f, 'x') FROM files;
SELECT upper(f) FROM files;
SELECT CAST(f AS INT) FROM files;
SELECT int(f) FROM files;
SELECT date(f) FROM files;
SELECT CAST(array(f) AS ARRAY<INT>) FROM files;

-- Nested reads preserve the container on TRY_CAST and render the contents for STRING.
SELECT TRY_CAST(array(f, CAST(NULL AS FILE)) AS ARRAY<STRING>) FROM files WHERE id = 1;
SELECT TRY_CAST(array(f) AS STRING) FROM files WHERE id = 1;
SELECT TRY_CAST(named_struct('x', f, 'i', 5) AS STRUCT<x: BINARY, i: INT>)
FROM files WHERE id = 1;
SELECT TRY_CAST(map('k', f) AS MAP<STRING, STRING>) FROM files WHERE id = 1;
SELECT CAST(array(f) AS ARRAY<STRING>) FROM files WHERE id = 1;
SELECT CAST(array(f) AS STRING) FROM files WHERE id = 5;
SELECT CAST(named_struct('x', f) AS STRUCT<x: BINARY>) FROM files WHERE id = 5;

DROP VIEW files;

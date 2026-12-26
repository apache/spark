-- TO_FILE and TRY_TO_FILE make a FILE value from a path. The paths that these queries look up do
-- not exist, or are the root directory, so that the results do not depend on the machine: the
-- lookups that succeed, the metadata of the files and the code generation modes are covered by
-- FileTypeToFileSuite.
--SET spark.sql.fileType.enabled = true
--SET spark.sql.ansi.enabled = true
--SET spark.sql.codegen.wholeStage = true
--SET spark.sql.adaptive.enabled = false
--SET spark.sql.constraintPropagation.enabled = true
--SET spark.sql.optimizer.avoidDoubleFilterEval = true
--SET spark.sql.legacy.inferFailableFiltersFromConstraints = false

CREATE TEMPORARY VIEW paths AS
SELECT 1 AS id, '/no/such/dir/a.txt' AS path
UNION ALL
SELECT 2 AS id, 'file:///no/such/dir/b.txt' AS path
UNION ALL
SELECT 3 AS id, '/' AS path
UNION ALL
SELECT 4 AS id, '' AS path
UNION ALL
SELECT 5 AS id, CAST(NULL AS STRING) AS path;

-- A missing file fails TO_FILE, and gives NULL for TRY_TO_FILE.
SELECT to_file(path) FROM paths WHERE id = 1;
SELECT to_file(path) FROM paths WHERE id = 2;
SELECT try_to_file(path) FROM paths WHERE id IN (1, 2);

-- A directory and an invalid path fail TO_FILE, and give NULL for TRY_TO_FILE.
SELECT to_file(path) FROM paths WHERE id = 3;
SELECT to_file(path) FROM paths WHERE id = 4;
SELECT id, try_to_file(path) FROM paths WHERE id IN (3, 4) ORDER BY id;

-- A NULL path is NULL.
SELECT to_file(path), try_to_file(path) FROM paths WHERE id = 5;
SELECT to_file(NULL), try_to_file(NULL);

-- TRY_TO_FILE gives NULL for every path here, and so do the fields of its result.
SELECT id, try_to_file(path) IS NULL, try_to_file(path).uri, try_to_file(path).size
FROM paths ORDER BY id;

-- The type of the result is a FILE of unknown mode, whose fields are the fields of a FILE.
SELECT typeof(to_file('/no/such/file')), typeof(try_to_file('/no/such/file'));
DESCRIBE QUERY SELECT to_file(path) AS f, try_to_file(path) AS t FROM paths;
DESCRIBE QUERY SELECT to_file(path).uri, to_file(path).offset, to_file(path).size,
  to_file(path).content_type, to_file(path).checksum FROM paths;

-- The argument is a STRING.
SELECT to_file(1);
SELECT try_to_file(X'01');
SELECT to_file(path, path) FROM paths;
SELECT to_file() FROM paths;

-- A filter that does not use the value is pushed below the projection that makes it, so the
-- rows it drops are not looked up, and a filter on the value stays above.
SELECT id, f FROM (SELECT id, to_file(path) AS f FROM paths) WHERE id = 5;
SELECT id FROM (SELECT id, try_to_file(path) AS f FROM paths) WHERE f IS NULL AND id > 2 ORDER BY id;
EXPLAIN EXTENDED SELECT id, f FROM (SELECT id, to_file(path) AS f FROM paths) WHERE id = 5;
EXPLAIN EXTENDED SELECT id FROM (SELECT id, try_to_file(path) AS f FROM paths) WHERE f.size > 0 AND id > 2;

-- A filter before TO_FILE in a condition keeps it from the rows it drops.
SELECT id FROM paths WHERE id = 5 AND to_file(path).size IS NULL;

-- A FILE from TO_FILE is written to a FILE EXTERNAL column, but not to a new column.
CREATE TABLE file_type_to_file_t (id INT, f FILE EXTERNAL) USING parquet;
INSERT INTO file_type_to_file_t SELECT id, try_to_file(path) FROM paths;
SELECT id, f FROM file_type_to_file_t ORDER BY id;
DROP TABLE file_type_to_file_t;
CREATE TABLE file_type_to_file_ctas USING parquet AS SELECT try_to_file(path) AS f FROM paths;

DROP VIEW paths;

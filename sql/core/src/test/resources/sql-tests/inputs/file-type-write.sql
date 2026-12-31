-- The functions that write a file: CREATE_FILE, COPY_FILE and TRY_COPY_FILE. The files are written
-- under the warehouse directory, and the first write of a file overwrites it, so that the golden
-- results do not depend on an earlier run. A query that stores nothing may not call the functions.
DROP TABLE IF EXISTS file_write_t;
DROP TABLE IF EXISTS file_write_copies;

CREATE TABLE file_write_t (id INT, f FILE EXTERNAL) USING parquet;

-- The function is rejected in a query that stores nothing, and writes no file.
SELECT create_file('hello', '${spark.sql.warehouse.dir}/file_write/nothing.txt');

-- An INSERT stores the result: the file is written, and the table keeps its reference.
INSERT INTO file_write_t SELECT 1, create_file('hello, world', '${spark.sql.warehouse.dir}/file_write/a.txt', 'overwrite');
SELECT id, CAST(f AS STRING), f.size, f.content_type FROM file_write_t WHERE id = 1;

-- Skip keeps the file that exists, and its reference has the size of that file and no content type.
-- The default mode fails for a file that exists, which the unit tests check with the path.
INSERT INTO file_write_t SELECT 3, create_file('skipped', '${spark.sql.warehouse.dir}/file_write/a.txt', 'SKIP');
SELECT id, f.size, f.content_type FROM file_write_t WHERE id = 3;

-- The content type is the one given. The arguments can be named, and the mode is case insensitive.
INSERT INTO file_write_t SELECT 4, create_file(content => 'a,b', destination_path => '${spark.sql.warehouse.dir}/file_write/rows.csv', if_file_exists => 'Overwrite', content_type => 'text/csv');
SELECT id, CAST(f AS STRING), f.size, f.content_type FROM file_write_t WHERE id = 4;

-- A NULL content gives NULL, without a write.
INSERT INTO file_write_t SELECT 5, create_file(CAST(NULL AS STRING), '${spark.sql.warehouse.dir}/file_write/null.txt', 'overwrite');
SELECT id, f IS NULL FROM file_write_t WHERE id = 5;

-- The content is required, and the destination path too.
SELECT create_file(destination_path => '${spark.sql.warehouse.dir}/file_write/x.txt');
INSERT INTO file_write_t SELECT 6, create_file('x', CAST(NULL AS STRING));

-- COPY_FILE copies the bytes of a file, and keeps its content type.
CREATE TABLE file_write_copies (id INT, f FILE EXTERNAL) USING parquet;
INSERT INTO file_write_copies SELECT id, copy_file(f, '${spark.sql.warehouse.dir}/file_write/copy.txt', 'overwrite') FROM file_write_t WHERE id = 1;
SELECT id, CAST(f AS STRING), f.content_type FROM file_write_copies;

-- TRY_COPY_FILE gives NULL for a source that does not exist, and COPY_FILE fails for it.
INSERT INTO file_write_copies SELECT 7, try_copy_file(CAST(named_struct('uri', 'file:///no/such/dir/source.bin', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE), '${spark.sql.warehouse.dir}/file_write/try.txt', 'overwrite');
SELECT id, f IS NULL FROM file_write_copies WHERE id = 7;
INSERT INTO file_write_copies SELECT 8, copy_file(CAST(named_struct('uri', 'file:///no/such/dir/source.bin', 'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE), '${spark.sql.warehouse.dir}/file_write/missing.txt', 'overwrite');

DROP TABLE file_write_copies;
DROP TABLE file_write_t;

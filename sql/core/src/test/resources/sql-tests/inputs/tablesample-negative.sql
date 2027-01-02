-- Negative testcases for tablesample
CREATE DATABASE mydb1;
USE mydb1;
CREATE TABLE t1 USING parquet AS SELECT 1 AS i1;

-- Negative tests: negative percentage
SELECT mydb1.t1 FROM t1 TABLESAMPLE (-1 PERCENT);

-- Negative tests:  percentage over 100
-- The TABLESAMPLE clause samples without replacement, so the value of PERCENT must not exceed 100
SELECT mydb1.t1 FROM t1 TABLESAMPLE (101 PERCENT);

-- Negative tests: bucket outside the range from 1 to the number of buckets
SELECT * FROM t1 TABLESAMPLE (BUCKET 0 OUT OF 4 ON i1);

-- Negative tests: the table does not have the column
SELECT * FROM t1 TABLESAMPLE (BUCKET 1 OUT OF 4 ON i2);

-- Negative tests: the values of a MAP column cannot be hashed
SELECT * FROM (SELECT map(1, 2) AS m) TABLESAMPLE (BUCKET 1 OUT OF 4 ON m);

-- reset
DROP DATABASE mydb1 CASCADE;

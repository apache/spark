-- test for misc functions

-- typeof
select typeof(null);
select typeof(true);
select typeof(1Y), typeof(1S), typeof(1), typeof(1L);
select typeof(cast(1.0 as float)), typeof(1.0D), typeof(1.2);
select typeof(date '1986-05-23'),  typeof(timestamp '1986-05-23'), typeof(interval '23 days');
select typeof(x'ABCD'), typeof('SPARK');
select typeof(array(1, 2)), typeof(map(1, 2)), typeof(named_struct('a', 1, 'b', 'spark'));

-- Spark-32793: Rewrite AssertTrue with RaiseError
SELECT assert_true(true), assert_true(boolean(1));
SELECT assert_true(false);
SELECT assert_true(boolean(0));
SELECT assert_true(null);
SELECT assert_true(boolean(null));
SELECT assert_true(false, 'custom error message');

CREATE TEMPORARY VIEW tbl_misc AS SELECT * FROM (VALUES (1), (8), (2)) AS T(v);
SELECT raise_error('error message');
SELECT if(v > 5, raise_error('too big: ' || v), v + 1) FROM tbl_misc;

-- Too many parameters
SELECT raise_error('error message', Map());

-- Too many parameters
SELECT raise_error('error message', 'some args');

-- Too few parameters
SELECT raise_error();

-- Passing null as message
SELECT raise_error(NULL);

-- Passing non-string type
SELECT raise_error(1);

-- Check legacy config disables printing of [USER_RAISED_EXCEPTION]
SET spark.sql.legacy.raiseErrorWithoutErrorClass=true;
SELECT assert_true(false);
SELECT raise_error('hello');
SET spark.sql.legacy.raiseErrorWithoutErrorClass=false;

-- Implicit alias of assert expression
SELECT assert_true(col1 <= col2) FROM VALUES ('2025-03-01', '2025-03-10');

-- hmac
SELECT hex(hmac('key', 'message'));
SELECT hex(hmac('key', 'message', 'SHA-256'));
SELECT hex(hmac('key', 'message', 'SHA-512'));
SELECT lower(hex(hmac('key', 'message', 'sha256')));
-- Chaining: the binary output of one hmac feeds in as the key of the next.
SELECT hex(hmac(hmac('key', 'message'), 'message2'));
-- Null propagation.
SELECT hmac(CAST(NULL AS BINARY), 'message');
SELECT hmac('key', CAST(NULL AS BINARY));
SELECT hmac('key', 'message', CAST(NULL AS STRING));
-- Unsupported algorithm.
SELECT hmac('key', 'message', 'SHA-3');

-- xxh3_64 and xxh3_128
SELECT xxh3_64('Spark');
SELECT xxh3_64(CAST('Spark' AS BINARY));
SELECT xxh3_128('Spark');
SELECT xxh3_128(CAST('Spark' AS BINARY));
-- Null propagation.
SELECT xxh3_64(CAST(NULL AS STRING));
SELECT xxh3_128(CAST(NULL AS BINARY));

-- farm_fingerprint
SELECT farm_fingerprint('Spark');
SELECT farm_fingerprint(CAST('Spark' AS BINARY));
SELECT farm_fingerprint('');
-- Matches BigQuery FARM_FINGERPRINT.
SELECT farm_fingerprint(concat(CAST(1 AS STRING), 'foo', CAST(true AS STRING)));
-- Null propagation.
SELECT farm_fingerprint(CAST(NULL AS STRING));
SELECT farm_fingerprint(CAST(NULL AS BINARY));
-- Non-string and non-binary input is rejected.
SELECT farm_fingerprint(1);
SELECT farm_fingerprint(array(1, 2));

-- uuidv7
SELECT typeof(uuidv7()), length(uuidv7()), uuidv7() <> uuidv7();
SELECT uuidv7() RLIKE '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$';
-- Too many parameters
SELECT uuidv7(1);
SELECT uuidv7('shift');

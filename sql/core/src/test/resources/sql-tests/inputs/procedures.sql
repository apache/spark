-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--    http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

--SET spark.sql.scripting.enabled=true
--SET spark.sql.sqlStoredProcedure.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.path.enabled=false
--SET spark.sql.legacy.v1IdentifierNoCatalog=false

--QUERY-DELIMITER-START
CREATE PROCEDURE p(IN a INT NOT NULL, IN b INT DEFAULT 2)
COMMENT 'test procedure' BEGIN SELECT a + b AS result; END
--QUERY-DELIMITER-END
SHOW PROCEDURES;
SHOW PROCEDURES IN default;
DESCRIBE PROCEDURE p;
SHOW CREATE PROCEDURE p;
CALL p(3);
CALL p(b => 4, a => 2);
CALL p();
--QUERY-DELIMITER-START
BEGIN CALL p(3); END
--QUERY-DELIMITER-END
--QUERY-DELIMITER-START
CREATE PROCEDURE p() BEGIN END
--QUERY-DELIMITER-END
--QUERY-DELIMITER-START
CREATE PROCEDURE IF NOT EXISTS p() BEGIN END
--QUERY-DELIMITER-END
CREATE FUNCTION p(x INT) RETURNS INT RETURN x;
DROP FUNCTION p;
--QUERY-DELIMITER-START
CREATE OR REPLACE PROCEDURE p() BEGIN SELECT 2; END
--QUERY-DELIMITER-END
DROP PROCEDURE p;
DROP PROCEDURE p;
DROP PROCEDURE IF EXISTS p;
--QUERY-DELIMITER-START
CREATE PROCEDURE p(a INT, a STRING) BEGIN END
--QUERY-DELIMITER-END
--QUERY-DELIMITER-START
CREATE PROCEDURE p(a INT DEFAULT 1, b INT) BEGIN END
--QUERY-DELIMITER-END
--QUERY-DELIMITER-START
CREATE PROCEDURE p(a INT DEFAULT missing) BEGIN END
--QUERY-DELIMITER-END

--QUERY-DELIMITER-START
CREATE PROCEDURE p(IN a INT, OUT b INT, INOUT c INT)
BEGIN SET b = coalesce(b, 100) + a; SET c = c + b; SELECT b + c AS result; END
--QUERY-DELIMITER-END
DECLARE VARIABLE out_value INT DEFAULT 9;
DECLARE VARIABLE inout_value INT DEFAULT 4;
DECLARE VARIABLE out_text STRING DEFAULT 'abc';
DECLARE VARIABLE out_big BIGINT DEFAULT 2147483648;
EXPLAIN CALL p(1, out_value, inout_value);
SELECT out_value, inout_value;
CALL p(3, c => inout_value, b => out_value);
SELECT out_value, inout_value;
CALL p(1, out_text, inout_value);
SELECT out_text, inout_value;
CALL p(1, out_big, inout_value);
SELECT out_big, inout_value;
CALL p(1, 2, inout_value);
CALL p(1, CAST(out_value AS INT), inout_value);
CALL p(1, out_value, out_value);
--QUERY-DELIMITER-START
BEGIN
  DECLARE result INT DEFAULT 7;
  DECLARE accumulator INT DEFAULT 1;
  CALL p(2, result, accumulator);
  SELECT result, accumulator;
END
--QUERY-DELIMITER-END
DROP TEMPORARY VARIABLE out_value;
DROP TEMPORARY VARIABLE inout_value;
DROP TEMPORARY VARIABLE out_text;
DROP TEMPORARY VARIABLE out_big;
DROP PROCEDURE p;
SELECT 1 AS done;

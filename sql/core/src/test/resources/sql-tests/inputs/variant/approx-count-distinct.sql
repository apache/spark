-- Test approx_count_distinct over VARIANT with codegen on and off.
--CONFIG_DIM1 spark.sql.codegen.wholeStage=true
--CONFIG_DIM1 spark.sql.codegen.wholeStage=false,spark.sql.codegen.factoryMode=CODEGEN_ONLY
--CONFIG_DIM1 spark.sql.codegen.wholeStage=false,spark.sql.codegen.factoryMode=NO_CODEGEN

-- Test data. 1, 1.0 and 1.00 are one value in three encodings, and so are the two objects.
CREATE OR REPLACE TEMPORARY VIEW variant_data AS SELECT id, grp, parse_json(json) AS v FROM VALUES
(1, 'numbers', '1'), (2, 'numbers', '1.0'), (3, 'numbers', '1.00'), (4, 'numbers', '2'),
(5, 'numbers', '2'), (6, 'objects', '{"a":1,"b":2}'), (7, 'objects', '{"b":2,"a":1}'),
(8, 'nulls', 'null'), (9, 'nulls', null)
AS t(id, grp, json);

-- Variants are counted by value. A Variant null is a value and a SQL NULL is ignored.
SELECT approx_count_distinct(v) FROM variant_data;
-- Grouped by a column that is not a Variant.
SELECT grp, approx_count_distinct(v) FROM variant_data GROUP BY grp ORDER BY grp;
-- Variants nested in an array and in a struct are counted by value too.
SELECT grp, approx_count_distinct(array(v)), approx_count_distinct(named_struct('v', v))
FROM variant_data GROUP BY grp ORDER BY grp;
-- With the maximum relative standard deviation given.
SELECT approx_count_distinct(v, 0.1) FROM variant_data;
-- With a FILTER clause.
SELECT grp, approx_count_distinct(v) FILTER (WHERE id > 3)
FROM variant_data GROUP BY grp ORDER BY grp;
-- As a window function, over a whole partition and over a running frame.
SELECT id, approx_count_distinct(v) OVER (PARTITION BY grp),
  approx_count_distinct(v) OVER (PARTITION BY grp ORDER BY id)
FROM variant_data ORDER BY id;
-- Only SQL NULLs and an empty input both return 0.
SELECT approx_count_distinct(v) FROM variant_data WHERE v IS NULL;
SELECT approx_count_distinct(v) FROM variant_data WHERE id < 0;

-- Variants read from a table are counted by value as well.
CREATE TABLE variant_table USING parquet AS SELECT * FROM variant_data;
SELECT grp, approx_count_distinct(v) FROM variant_table GROUP BY grp ORDER BY grp;
DROP TABLE variant_table;

-- With canonicalization off, each stored encoding counts as a value.
SET spark.sql.optimizer.insertVariantCanonicalization.enabled=false;
SELECT grp, approx_count_distinct(v) FROM variant_data GROUP BY grp ORDER BY grp;
SET spark.sql.optimizer.insertVariantCanonicalization.enabled=true;

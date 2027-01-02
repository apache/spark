-- SET CATALOG names the catalog with a literal, an identifier or a variable
SET CATALOG spark_catalog;
SET CATALOG 'spark_catalog';
SET CATALOG `spark_catalog`;
DECLARE catalog_name = 'spark_catalog';
SET CATALOG catalog_name;
SET CATALOG IDENTIFIER(catalog_name);
SELECT current_catalog();
DECLARE spark_catalog = 'non_existing_catalog';
SET CATALOG spark_catalog;
-- Use a string literal to select a catalog shadowed by a variable.
SET CATALOG 'spark_catalog';
SET CATALOG session.spark_catalog;
DROP TEMPORARY VARIABLE spark_catalog;
DROP TEMPORARY VARIABLE catalog_name;
--QUERY-DELIMITER-START
BEGIN
  DECLARE local_catalog_name STRING DEFAULT 'spark_catalog';
  SET CATALOG local_catalog_name;
  SELECT current_catalog();
END;
--QUERY-DELIMITER-END
--QUERY-DELIMITER-START
BEGIN
  DECLARE spark_catalog STRING DEFAULT 'non_existing_catalog';
  SET CATALOG spark_catalog;
END;
--QUERY-DELIMITER-END
SELECT current_catalog();
SET CATALOG non_existing_catalog;
SET CATALOG spark_catalog.default;
SET CATALOG 42;
SET CATALOG NULL;

--SET spark.sql.join.externalLookup.enabled=true
-- The EXTERNAL_LOOKUP hint asks that a stream-static join run as an external lookup join, which
-- reads a DSv2 table that supports external lookup. A table that SQL creates here is not one, so
-- the flow with the hint fails when it is refreshed, while the same join without the hint runs
-- as an ordinary stream-static join.

DROP TABLE IF EXISTS streaming_sql_golden_lookup_events;
DROP TABLE IF EXISTS streaming_sql_golden_lookup_customers;
DROP TABLE IF EXISTS streaming_sql_golden_lookup_hinted_sink;
DROP TABLE IF EXISTS streaming_sql_golden_lookup_plain_sink;

CREATE TABLE streaming_sql_golden_lookup_events (
  event_id INT, customer_id INT) USING parquet;
INSERT INTO streaming_sql_golden_lookup_events VALUES (1, 10), (2, 20), (3, 99);

CREATE TABLE streaming_sql_golden_lookup_customers (
  customer_id INT, tier STRING) USING parquet;
INSERT INTO streaming_sql_golden_lookup_customers VALUES (10, 'gold'), (20, 'silver');

CREATE TABLE streaming_sql_golden_lookup_hinted_sink (
  event_id INT, tier STRING) USING parquet;
CREATE TABLE streaming_sql_golden_lookup_plain_sink (
  event_id INT, tier STRING) USING parquet;

CREATE FLOW streaming_sql_golden_lookup_hinted_flow AS
INSERT INTO streaming_sql_golden_lookup_hinted_sink BY NAME
SELECT /*+ EXTERNAL_LOOKUP(customers) */ events.event_id, customers.tier
FROM STREAM(streaming_sql_golden_lookup_events) AS events
JOIN streaming_sql_golden_lookup_customers AS customers
  ON events.customer_id = customers.customer_id;

REFRESH FLOW streaming_sql_golden_lookup_hinted_flow;

SELECT * FROM streaming_sql_golden_lookup_hinted_sink ORDER BY event_id;

CREATE FLOW streaming_sql_golden_lookup_plain_flow AS
INSERT INTO streaming_sql_golden_lookup_plain_sink BY NAME
SELECT events.event_id, customers.tier
FROM STREAM(streaming_sql_golden_lookup_events) AS events
JOIN streaming_sql_golden_lookup_customers AS customers
  ON events.customer_id = customers.customer_id;

REFRESH FLOW streaming_sql_golden_lookup_plain_flow;

SELECT * FROM streaming_sql_golden_lookup_plain_sink ORDER BY event_id;

DROP TABLE streaming_sql_golden_lookup_events;
DROP TABLE streaming_sql_golden_lookup_customers;
DROP TABLE streaming_sql_golden_lookup_hinted_sink;
DROP TABLE streaming_sql_golden_lookup_plain_sink;

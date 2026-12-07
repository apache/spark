# Problems

Certain SQL queries produce silently incorrect results when combining joins with aggregate functions (`SUM`, `AVG`, `COUNT`). A **fanout join** occurs when a one-to-many (`1:N`) join matches a single row from a primary table to multiple rows in a joined table, increasing the total row count beyond the primary table's grain. When an aggregate function runs over a column from the primary table after a fanout, duplicated rows are counted or summed multiple times without raising any SQL error.

### Simple Instance

**`customer`** (3 rows, true `SUM(visits)` = **8**)

| `customer_id` | `name` | `visits` |
| :--- | :--- | :--- |
| 1 | Amelia | 2 |
| 2 | Charles | 2 |
| 3 | Wilbur | 4 |

**`orders_tbl`** (4 rows; `customer_id = 1` appears twice)

| `order_id` | `amount` | `customer_id` |
| :--- | :--- | :--- |
| 1 | 25.0 | 1 |
| 2 | 50.0 | 1 |
| 3 | 75.0 | 2 |
| 4 | 100.0 | 3 |

**Query:**
```sql
SELECT SUM(c.visits)
FROM customer c
LEFT JOIN orders_tbl o ON c.customer_id = o.customer_id;
```
## Fix

Instead of running redundant follow-up COUNT(*) / COUNT(DISTINCT key) verification queries, FanoutGuard reads Spark's existing physical SQLMetric row counters (numOutputRows) inside a QueryExecutionListener. If the join expanded the specific branch referenced by an aggregate function, it rewrites the Catalyst LogicalPlan to pre-aggregate the other branch into a 1:1 join (GROUP BY join_key) and re-executes.

-- Prepare some test data.
--------------------------
drop table if exists t;
create table t(x int, y string) using csv;
insert into t values (0, 'abc'), (1, 'def');

drop table if exists other;
create table other(a int, b int) using json;
insert into other values (1, 1), (1, 2), (2, 4);

drop table if exists st;
create table st(x int, col struct<i1:int, i2:int>) using parquet;
insert into st values (1, (2, 3));

create temporary view courseSales as select * from values
  ("dotNET", 2012, 10000),
  ("Java", 2012, 20000),
  ("dotNET", 2012, 5000),
  ("dotNET", 2013, 48000),
  ("Java", 2013, 30000)
  as courseSales(course, year, earnings);

create temporary view courseEarnings as select * from values
  ("dotNET", 15000, 48000, 22500),
  ("Java", 20000, 30000, NULL)
  as courseEarnings(course, `2012`, `2013`, `2014`);

create temporary view courseEarningsAndSales as select * from values
  ("dotNET", 15000, NULL, 48000, 1, 22500, 1),
  ("Java", 20000, 1, 30000, 2, NULL, NULL)
  as courseEarningsAndSales(
    course, earnings2012, sales2012, earnings2013, sales2013, earnings2014, sales2014);

create temporary view yearsWithComplexTypes as select * from values
  (2012, array(1, 1), map('1', 1), struct(1, 'a')),
  (2013, array(2, 2), map('2', 2), struct(2, 'b'))
  as yearsWithComplexTypes(y, a, m, s);

create temporary view join_test_t1 as select * from values (1) as grouping(a);
create temporary view join_test_t2 as select * from values (1) as grouping(a);
create temporary view join_test_t3 as select * from values (1) as grouping(a);
create temporary view join_test_empty_table as select a from join_test_t2 where false;

create temporary view lateral_test_t1(c1, c2)
  as values (0, 1), (1, 2);
create temporary view lateral_test_t2(c1, c2)
  as values (0, 2), (0, 3);
create temporary view lateral_test_t3(c1, c2)
  as values (0, array(0, 1)), (1, array(2)), (2, array()), (null, array(4));
create temporary view lateral_test_t4(c1, c2)
  as values (0, 1), (0, 2), (1, 1), (1, 3);

create temporary view outer_gen_test(id, author, tags)
  as values (1, 'ann', array('sql', 'spark')), (2, 'bob', array('delta')), (3, 'ann', array()),
    (4, 'bob', null);

create temporary view natural_join_test_t1 as select * from values
  ("one", 1), ("two", 2), ("three", 3) as natural_join_test_t1(k, v1);

create temporary view natural_join_test_t2 as select * from values
  ("one", 1), ("two", 22), ("one", 5) as natural_join_test_t2(k, v2);

create temporary view natural_join_test_t3 as select * from values
  ("one", 4), ("two", 5), ("one", 6) as natural_join_test_t3(k, v3);

create temporary view windowTestData as select * from values
  (null, 1L, 1.0D, date("2017-08-01"), timestamp_seconds(1501545600), "a"),
  (1, 1L, 1.0D, date("2017-08-01"), timestamp_seconds(1501545600), "a"),
  (1, 2L, 2.5D, date("2017-08-02"), timestamp_seconds(1502000000), "a"),
  (2, 2147483650L, 100.001D, date("2020-12-31"), timestamp_seconds(1609372800), "a"),
  (1, null, 1.0D, date("2017-08-01"), timestamp_seconds(1501545600), "b"),
  (2, 3L, 3.3D, date("2017-08-03"), timestamp_seconds(1503000000), "b"),
  (3, 2147483650L, 100.001D, date("2020-12-31"), timestamp_seconds(1609372800), "b"),
  (null, null, null, null, null, null),
  (3, 1L, 1.0D, date("2017-08-01"), timestamp_seconds(1501545600), null)
  AS testData(val, val_long, val_double, val_date, val_timestamp, cate);

-- FROM operators: positive tests.
----------------------------------

-- FromClause alone.
from t;

-- Table alone.
table t;

-- Selecting from a constant.
from t
|> select 1 as x;

-- Selecting using a table alias.
from t as t_alias
|> select t_alias.x;

-- Selecting using a table alias.
from t as t_alias
|> select t_alias.x as tx, t_alias.y as ty
|> where ty = 'def'
|> select tx;

-- Selecting from multiple relations.
from t, other
|> select t.x + other.a as z;

-- Selecting from multiple relations with join.
from t join other on (t.x = other.a)
|> select t.x + other.a as z;

-- Selecting from lateral view.
from t lateral view explode(array(100, 101)) as ly
|> select t.x + ly as z;

-- Selecting struct fields.
from st
|> select col.i1;

-- Selecting struct fields using a table alias.
from st as st_alias
|> select st_alias.col.i1;

-- Selecting from a VALUES list.
from values (0), (1) tab(col)
|> select col as x;

-- FROM operators: negative tests.
----------------------------------

-- It is not possible to use the FROM operator accepting an input relation.
from t
|> from t;

-- SELECT operators: positive tests.
---------------------------------------

-- Selecting a constant.
table t
|> select 1 as x;

-- Selecting attributes.
table t
|> select x, y;

-- Chained pipe SELECT operators.
table t
|> select x, y
|> select x + length(y) as z;

-- Using the VALUES list as the source relation.
values (0), (1) tab(col)
|> select col * 2 as result;

-- Using a table subquery as the source relation.
(select * from t union all select * from t)
|> select x + length(y) as result;

-- Enclosing the result of a pipe SELECT operation in a table subquery.
(table t
 |> select x, y
 |> select x)
union all
select x from t where x < 1;

-- Selecting struct fields.
(select col from st)
|> select col.i1;

table st
|> select st.col.i1;

-- Expression subqueries in the pipe operator SELECT list.
table t
|> select (select a from other where x = a limit 1) as result;

-- Pipe operator SELECT inside expression subqueries.
select (values (0) tab(col) |> select col) as result;

-- Aggregations are allowed within expression subqueries in the pipe operator SELECT list as long as
-- no aggregate functions exist in the top-level select list.
table t
|> select (select any_value(a) from other where x = a limit 1) as result;

-- Lateral column aliases in the pipe operator SELECT list.
table t
|> select x + length(x) as z, z + 1 as plus_one;

-- Window functions are allowed in the pipe operator SELECT list.
table t
|> select first_value(x) over (partition by y) as result;

select 1 x, 2 y, 3 z
|> select 1 + sum(x) over (),
     avg(y) over (),
     x,
     avg(x+1) over (partition by y order by z) AS a2
|> select a2;

table t
|> select x, count(*) over ()
|> select x;

-- DISTINCT is supported.
table t
|> select distinct x, y;

-- SELECT * is supported.
table t
|> select *;

table t
|> select * except (y);

-- Hints are supported.
table t
|> select /*+ repartition(3) */ *;

table t
|> select /*+ repartition(3) */ distinct x;

table t
|> select /*+ repartition(3) */ all x;

-- EXTEND operators: positive tests.
------------------------------------

-- Extending with a constant.
table t
|> extend 1 as z;

-- Extending without an explicit alias.
table t
|> extend 1;

-- Extending with an attribute.
table t
|> extend x as z;

-- Extending with an expression.
table t
|> extend x + length(y) as z;

-- Extending two times.
table t
|> extend x + length(y) as z, x + 1 as zz;

-- Extending two times in sequence.
table t
|> extend x + length(y) as z
|> extend z + 1 as zz;

-- Extending with a struct field.
select col from st
|> extend col.i1 as z;

-- Extending with a subquery.
table t
|> extend (select a from other where x = a limit 1) as z;

-- Extending with a correlated reference.
table t
|> where exists (
    table other
    |> extend t.x
    |> select * except (a, b));

-- Extending with a column name that already exists in the input relation.
table t
|> extend 1 as x;

-- Window functions are allowed in the pipe operator EXTEND list.
table t
|> extend first_value(x) over (partition by y) as result;

-- Lateral column aliases in the pipe operator EXTEND list.
table t
|> extend x + length(y) as z, z + 1 as plus_one;

-- EXTEND operators: negative tests.
------------------------------------

-- Aggregations are not allowed.
table t
|> extend sum(x) as z;

-- DISTINCT is not supported.
table t
|> extend distinct x as z;

-- EXTEND * is not supported.
table t
|> extend *;

-- SET operators: positive tests.
---------------------------------

-- Setting with a constant.
-- The indicated column is not the last column in the table, and the SET operator will replace it
-- with the new value in its existing position.
table t
|> set x = 1;

-- Setting with an attribute.
table t
|> set y = x;

-- Setting with an expression.
table t
|> extend 1 as z
|> set z = x + length(y);

-- Setting two times.
table t
|> extend 1 as z
|> extend 2 as zz
|> set z = x + length(y), zz = x + 1;

table other
|> extend 3 as c
|> set a = b, b = c;

-- Setting two times with a lateral reference.
table t
|> extend 1 as z
|> extend 2 as zz
|> set z = x + length(y), zz = z + 1;

-- Setting two times in sequence.
table t
|> extend 1 as z
|> set z = x + length(y)
|> set z = z + 1;

-- SET assignments with duplicate keys. This is supported, and we can update the column as we go.
table t
|> extend 1 as z
|> set z = x + length(y), z = z + 1;

-- Setting with a struct field.
select col from st
|> extend 1 as z
|> set z = col.i1;

-- Setting with a subquery.
table t
|> set y = (select a from other where x = a limit 1);

-- Setting with a backquoted column name with a dot inside.
table t
|> extend 1 as `x.y.z`
|> set `x.y.z` = x + length(y);

-- Window functions are allowed in the pipe operator SET list.
table t
|> extend 1 as z
|> set z = first_value(x) over (partition by y);

-- Any prior table aliases remain visible after a SET operator.
values (0), (1) lhs(a)
|> inner join values (1), (2) rhs(a) using (a)
|> extend lhs.a + rhs.a as z1
|> extend lhs.a - rhs.a as z2
|> drop z1
|> where z2 = 0
|> order by lhs.a, rhs.a, z2
|> set z2 = 4
|> limit 2
|> select lhs.a, rhs.a, z2;

-- A table alias refers to the original value of a column affected by SET.
values (1, 10) as t(a, b)
|> set a = a + 1
|> select t.a;

-- Unqualified names expose assigned values while qualified names expose the original row.
values (1, 10) as t(a, b)
|> set a = a + 1
|> select a, t.a, t.b;

-- A trailing alias does not expose the retained input row in the visible schema.
values (1, 10) as t(a, b)
|> set a = a + 1
|> as u;

-- A qualified column takes precedence over a visible struct field with the same multipart name.
select 1 as x, named_struct('x', 2) as col
|> as col
|> set x = x + 1
|> select x, col.x;

-- Retaining the original row does not change the visible SET schema or unqualified star.
values (1, 10) as t(a, b)
|> set a = a + 1
|> select *;

-- A qualified star returns the original row in its original column order.
values (1, 2, 3) as t(a, b, c)
|> set b = 20
|> select t.*;

-- The alias continues to refer to the input row across sequential assignments.
values (1, 10) as t(a, b)
|> set a = a + 1, b = b + 1
|> select a, b, t.*;

-- Repeated source attributes retain every position in a qualified star.
values (1, 2) as s(a, b)
|> select a, a, b
|> as t
|> set b = 3
|> select t.*;

-- Qualified source values remain available through intervening pipe operators.
values (1, 10) as t(a, b)
|> set a = a + 1
|> where t.a = 1
|> select a, t.a;

-- Qualified source values do not cross a DISTINCT boundary.
values (1), (2) as t(a)
|> set a = 0
|> select distinct a
|> select t.a;

-- An explicitly selected source value becomes part of the DISTINCT key.
values (1), (2) as t(a)
|> set a = 0
|> select distinct a, t.a
|> select t.a
|> order by t.a;

-- A one-row SET input remains eligible for a nondeterministic lateral subquery.
values (0) as t(x)
|> set x = x + 1
|> join lateral (select x + rand(0) as y)
|> select x, y >= x as y_at_least_x;

-- Both sides of a USING join retain qualified access to an assigned key.
values (1, 10) as lhs(k, l)
|> inner join values (1, 20) as rhs(k, r) using (k)
|> set k = k + 1
|> select k, lhs.k, rhs.k, l, r;

-- A qualified star in COUNT remains invalid when SET replaces every visible qualified column.
values (1) as t(a)
|> set a = a + 1
|> aggregate count(t.*);

-- An unselected metadata column remains available after SET.
table t
|> set x = x + 1
|> select x, _metadata.file_name is not null as has_file_name
|> order by x;

-- A selected metadata column remains qualified-accessible after SET replaces it.
table t
|> select *, _metadata
|> set _metadata = 1
|> select x, _metadata,
     t._metadata.file_name is not null as original_metadata_available
|> order by x;

-- A table-qualified star lists a selected metadata column once after SET replaces it.
table t
|> select *, _metadata
|> set _metadata = 1
|> select t.*
|> select x, _metadata.file_name is not null as has_file_name
|> order by x;

-- A selected metadata column keeps resolving by its unqualified name after DROP removes it.
table t
|> select *, _metadata
|> drop _metadata
|> select x, _metadata is not null as has_metadata,
     _metadata.file_name is not null as has_file_name
|> order by x;

-- A selected metadata column keeps resolving by its unqualified name after SET or EVAL, once a
-- later projection removes it.
table t
|> select x, _metadata
|> set x = x + 1
|> select x
|> select x, _metadata.file_name is not null as has_file_name
|> order by x;

table t
|> select x, _metadata
|> eval x = x + 1
|> select x
|> select x, _metadata.file_name is not null as has_file_name
|> order by x;

-- A visible column takes precedence over a retained column with the same qualified name.
values (1, 10) as t(a, b)
|> set a = a + 1
|> inner join values (5) as t(a) on true
|> select t.a;

-- A qualified star over a USING join lists the hidden key first, also when a projection
-- re-exposes it.
values (1, 10) as t1(k, v)
|> inner join values (1, 20) as t2(k, w) using (k)
|> select *, t2.k
|> select t2.*;

-- The hidden keys of a USING or NATURAL join below SET, EVAL or DROP are not part of the retained
-- input row, so a qualified star still lists the hidden key first and returns the same columns.
values (1, 10) as t1(k, v)
|> inner join values (1, 20) as t2(k, w) using (k)
|> select *, t2.k
|> set v = 0
|> select t2.*;

values (1, 10) as t1(k, v)
|> inner join values (1, 20) as t2(k, w) using (k)
|> select *, t2.k
|> drop v
|> select t2.*;

-- The same holds for a SET with several assignments above a USING or NATURAL join.
values (1, 10) as t1(k, v)
|> inner join values (1, 20) as t2(k, w) using (k)
|> set v = 0, w = 1
|> select t2.*;

values (1, 10) as t1(k, v)
|> natural join values (1, 20) as t2(k, w)
|> set v = 0, w = 1
|> select t2.*;

-- A later assignment of a SET or EVAL and the operators after it reach the operator's input row
-- through the table alias.
values (1, 10) as t(a, b)
|> set a = a + 1, b = t.a + b
|> select a, b, t.a, t.b, t.*;

values (1, 10) as t(a, b)
|> eval a = a + 1, b = t.a + b, c = t.a
|> select a, b, c, t.a, t.b, t.*;

-- A qualified star in COUNT over a table whose only columns are hidden join keys counts rows.
values (1, 2) as t1(k, v)
|> inner join values (1) as t2(k) using (k)
|> set v = 0
|> aggregate count(t2.*);

values (1, 2) as t1(k, v)
|> natural join values (1) as t2(k)
|> eval v = 0
|> aggregate count(t2.*);

values (1, 2) as t1(k, v)
|> inner join values (1) as t2(k) using (k)
|> drop v
|> aggregate count(t2.*);

-- Qualified source values remain available past a later SELECT or DROP.
values (1, 10) as t(a, b)
|> set a = a + 1
|> select b
|> select t.a;

values (1, 10) as t(a, b)
|> set b = 0
|> drop a
|> select t.a;

-- Set operations do not include retained source values.
values (1, 10) as t(a, b)
|> set a = a + 1
|> union all values (2, 20);

values (1, 10) as t(a, b)
|> set a = a + 1
|> intersect values (2, 10);

values (1, 10) as t(a, b)
|> set a = a + 1
|> except values (2, 20);

-- A join after SET whose condition references no source value keeps the join output.
values (1, 10) as t(a, b)
|> set a = a + 1
|> inner join values (1, 20) as u(c, d) on a = u.c + 1;

-- The legacy configuration hides the replaced source values.
set spark.sql.legacy.pipeOperatorHideReplacedColumns=true;

values (1, 2, 3) as t(a, b, c)
|> set b = 20
|> select t.*;

select 1 as x, named_struct('x', 2) as col
|> as col
|> set x = x + 1
|> select x, col.x;

values (1, 10) as t(a, b)
|> drop a
|> select t.*;

set spark.sql.legacy.pipeOperatorHideReplacedColumns=false;

-- SET operators: negative tests.
---------------------------------

-- SET with a column name that does not exist in the input relation.
table t
|> set z = 1;

-- Aggregate functions are not allowed in SET.
values (1), (2) as t(x)
|> set x = sum(x);

-- SET with a column name that matches two copies of the same column.
select x, x from t
|> set x = 1;

select x, * from t
|> set x = 1;

-- SET with a column name that matches two copies of a column from a UNION branch.
select * from (select x, x from t union all select x, x from t)
|> set x = 1;

-- SET with an alias.
table t
|> set x = 1 as z;

-- Setting nested fields in structs is not supported.
select col from st
|> set col.i1 = 42;

-- EVAL operators: positive tests.
----------------------------------

-- EVAL replaces an existing column in place, as SET does.
table t
|> eval x = 1;

-- EVAL appends a column that does not exist in the input relation after the existing columns, as
-- EXTEND does.
table t
|> eval z = 1;

-- Existing columns are replaced in place and new columns are appended, and each assignment sees
-- the result of the preceding ones.
table t
|> eval z = x + length(y), x = x * 10, zz = z + x;

-- New columns are appended in the order of their assignments.
table t
|> eval c = 3, a = 1, b = 2;

-- The example from the EVAL section of the pipe syntax documentation.
values (0), (1) tab(col)
|> eval col = col * 2, half = col / 2;

-- Normalizing rows with assignments that replace some columns and add others.
values ('/API/v1/users', 1200), ('/home', 3500) as web_logs(uri, response_ms)
|> eval duration_s = response_ms / 1000,
        slow = if(duration_s > 2, 1, 0),
        uri = lower(uri),
        is_api = if(uri like '/api/%', 1, 0);

-- Assigning the same new column twice appends it and then replaces it.
table t
|> eval z = 1, z = z + 1;

-- Names match case-insensitively: Z is appended, and z then replaces it in place.
table t
|> eval Z = x, z = Z + 1;

-- With case-sensitive matching, z does not match Z, so both columns are appended.
set spark.sql.caseSensitive=true;

table t
|> eval Z = x, z = Z + 1;

set spark.sql.caseSensitive=false;

-- A column added by EVAL can be referenced by the following pipe operators.
table t
|> eval z = x + 1
|> where z > 1
|> select z;

-- Adding a column with a backquoted name that contains a dot and a space.
table t
|> eval `x.y z` = x;

-- Adding columns from a struct field, a scalar subquery, and a window function.
select col from st
|> eval i1 = col.i1;

table t
|> eval m = (select max(a) from other);

table t
|> eval w = sum(x) over (order by x);

-- The table alias of the input relation remains visible after EVAL.
table t
|> as v
|> eval z = v.x + 1
|> select v.x, z;

-- A table alias refers to the original value of a column replaced by EVAL, as with SET.
values (1, 10) as t(a, b)
|> eval a = a + 1, c = b + 1
|> select a, t.a, t.b, c;

-- EVAL matches only the columns that * expands to, so a hidden metadata column such as _metadata
-- is not replaced: a new column with that name is appended, and later references resolve to it.
table t
|> eval _metadata = x + 1
|> select x, _metadata;

-- EVAL is a non-reserved keyword, so it also works as a column name.
select 1 as eval
|> eval eval = eval + 1;

-- Replacing a struct column in place with a value of another type.
select col, x from st
|> eval col = named_struct('s', col.i1 + col.i2);

-- EVAL on an empty input.
table t
|> where false
|> eval z = x + 1, x = 0;

-- IDENTIFIER names the assigned column.
table t
|> eval identifier('z') = 1, identifier('x') = z + 1;

-- A view whose definition adds a column with EVAL.
create or replace temporary view pipe_eval_view as
table t
|> eval z = x + 1;

select * from pipe_eval_view;

drop view pipe_eval_view;

-- EVAL inside a subquery assigns to the subquery's input: z does not exist in t, so EVAL appends it
-- there rather than replacing the z column of the outer query.
select (table t |> eval z = 1 |> select z |> limit 1) as z from values (0) as o(z);

-- EVAL inside a correlated subquery can reference the outer query.
select x, (table other |> eval z = a + x |> aggregate max(z)) as m from t;

-- EVAL operators: negative tests.
----------------------------------

-- EVAL with a column name that matches more than one column.
select 1 as a, 2 as a
|> eval a = 3;

-- EVAL with a column name that matches two copies of the same column.
select x, x from t
|> eval x = 1;

select x, * from t
|> eval x = 1;

-- EVAL with a column name that matches two copies of a column from a UNION branch.
select * from (select x, x from t union all select x, x from t)
|> eval x = 1;

-- After DROP, only the copies that the UNION tagged as duplicates are left, and name resolution
-- finds neither of them.
select * from (select x, x, x from t union all select x, x, x from t)
|> drop x
|> eval x = 1;

-- EVAL appends z to the columns of t, so this scalar subquery returns more than one column.
select (table t |> eval z = 1 |> limit 1) from values (0) as o(z);

-- Aggregate functions are not allowed in EVAL, whether the assignment adds or replaces a column.
table t
|> eval z = sum(x);

table t
|> eval x = sum(x);

-- EVAL with an alias.
table t
|> eval x = 1 as z;

-- Setting nested fields in structs is not supported.
select col from st
|> eval col.i1 = 42;

-- DROP operators: positive tests.
------------------------------------

-- Dropping a column.
table t
|> drop y;

-- Dropping two times.
select 1 as x, 2 as y, 3 as z
|> drop z, y;

-- Dropping two times in sequence.
select 1 as x, 2 as y, 3 as z
|> drop z
|> drop y;

-- Dropping all columns in the input relation.
select x from t
|> drop x;

-- Dropping a backquoted column name with a dot inside.
table t
|> extend 1 as `x.y.z`
|> drop `x.y.z`;

-- Dropping a struct field using qualified name.
table st
|> drop col.i1;

-- Dropping multiple struct fields using qualified names.
table st
|> drop col.i1, col.i2;

-- Dropping a column using table alias qualified name.
table t
|> as u
|> drop u.x;

-- Dropping a column when the table has a column with the same name as the alias.
-- This tests the ambiguity: is col.x dropping field x from struct column col,
-- or dropping column x from table alias col?
select 1 as x, named_struct('x', 2, 'y', 3) as col
|> as col
|> drop col.x;

-- Multi-level nested struct field drop.
select 1 as x, named_struct('middle', named_struct('inner', 2)) as outer
|> drop outer.middle.inner;

-- A table alias refers to the original value of a dropped column, as with SET.
values (1, 10) as t(a, b)
|> drop a
|> select t.a;

values (1, 10) as lhs(k, l)
|> inner join values (1, 20) as rhs(k, r) using (k)
|> drop k
|> select lhs.k;

-- A qualified star after DROP returns the original row; an unqualified star does not.
values (1, 2, 3) as t(a, b, c)
|> drop b
|> select t.*;

values (1, 2, 3) as t(a, b, c)
|> drop b
|> select *;

-- DROP operators: negative tests.
----------------------------------

-- Dropping a column that is not present in the input relation.
table t
|> drop z;

-- Dropping a non-existent qualified path (struct field that doesn't exist).
table st
|> drop col.nonexistent;

-- Attempting to drop a column using a backquoted name with dot (looks for a literal column name).
table st
|> drop `col.i1`;

-- Duplicate fields in the drop list.
select 1 as x, 2 as y, 3 as z
|> drop z, y, z;

-- AS operators: positive tests.
--------------------------------

-- Renaming a table.
table t
|> as u
|> select u.x, u.y;

-- Renaming an input relation that is not a table.
select 1 as x, 2 as y
|> as u
|> select u.x, u.y;

-- Renaming as a backquoted name including a period.
table t
|> as `u.v`
|> select `u.v`.x, `u.v`.y;

-- Renaming two times.
table t
|> as u
|> as v
|> select v.x, v.y;

-- Filtering by referring to the table or table subquery alias.
table t
|> as u
|> where u.x = 1;

-- AS operators: negative tests.
--------------------------------

-- Multiple aliases are not supported.
table t
|> as u, v;

-- Expressions are not supported.
table t
|> as 1 + 2;

-- Renaming as an invalid name.
table t
|> as u-v;

table t
|> as u@v;

table t
|> as u#######v;

-- WHERE operators: positive tests.
-----------------------------------

-- Filtering with a constant predicate.
table t
|> where true;

-- Filtering with a predicate based on attributes from the input relation.
table t
|> where x + length(y) < 4;

-- Two consecutive filters are allowed.
table t
|> where x + length(y) < 4
|> where x + length(y) < 3;

-- It is possible to use the WHERE operator instead of the HAVING clause when processing the result
-- of aggregations. For example, this WHERE operator is equivalent to the normal SQL "HAVING x = 1".
(select x, sum(length(y)) as sum_len from t group by x)
|> where x = 1;

-- Filtering by referring to the table or table subquery alias.
table t
|> where t.x = 1;

table t
|> where spark_catalog.default.t.x = 1;

-- Filtering using struct fields.
(select col from st)
|> where col.i1 = 1;

table st
|> where st.col.i1 = 2;

-- Expression subqueries in the WHERE clause.
table t
|> where exists (select a from other where x = a limit 1);

-- Aggregations are allowed within expression subqueries in the pipe operator WHERE clause as long
-- no aggregate functions exist in the top-level expression predicate.
table t
|> where (select any_value(a) from other where x = a limit 1) = 1;

-- WHERE operators: negative tests.
-----------------------------------

-- Aggregate functions are not allowed in the top-level WHERE predicate.
-- (Note: to implement this behavior, perform the aggregation first separately and then add a
-- pipe-operator WHERE clause referring to the result of aggregate expression(s) therein).
table t
|> where sum(x) = 1;

table t
|> where y = 'abc' or length(y) + sum(x) = 1;

-- Window functions are not allowed in the WHERE clause (pipe operators or otherwise).
-- (Note: to implement this behavior, perform the window function first separately in a SELECT
-- clause and then add a pipe-operator WHERE clause referring to the result of the window function
-- expression(s) therein).
table t
|> where sum(x) over (partition by y) = 1;

table t
|> where sum(x) over w = 1
   window w as (partition by y);

select * from t where sum(x) over (partition by y) = 1;

-- Pipe operators may only refer to attributes produced as output from the directly-preceding
-- pipe operator, not from earlier ones.
table t
|> select x, length(y) as z
|> where x + length(y) < 4;

table t
|> select x, length(y) as z
|> limit 1000
|> where x + length(y) < 4;

table t
|> select x, length(y) as z
|> limit 1000 offset 1
|> where x + length(y) < 4;

table t
|> select x, length(y) as z
|> order by x, y
|> where x + length(y) < 4;

-- If the WHERE clause wants to filter rows produced by an aggregation, it is not valid to try to
-- refer to the aggregate functions directly; it is necessary to use aliases instead.
(select x, sum(length(y)) as sum_len from t group by x)
|> where sum(length(y)) = 3;

-- Pivot and unpivot operators: positive tests.
-----------------------------------------------

table courseSales
|> select `year`, course, earnings
|> pivot (
     sum(earnings)
     for course in ('dotNET', 'Java')
  );

table courseSales
|> select `year` as y, course as c, earnings as e
|> pivot (
     sum(e) as s, avg(e) as a
     for y in (2012 as firstYear, 2013 as secondYear)
   );

-- Pivot on multiple pivot columns with aggregate columns of complex data types.
select course, `year`, y, a
from courseSales
join yearsWithComplexTypes on `year` = y
|> pivot (
     max(a)
     for (y, course) in ((2012, 'dotNET'), (2013, 'Java'))
   );

-- Pivot on pivot column of struct type.
select earnings, `year`, s
from courseSales
join yearsWithComplexTypes on `year` = y
|> pivot (
     sum(earnings)
     for s in ((1, 'a'), (2, 'b'))
   );

table courseEarnings
|> unpivot (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   );

table courseEarnings
|> unpivot include nulls (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   );

table courseEarningsAndSales
|> unpivot include nulls (
     (earnings, sales) for `year` in (
       (earnings2012, sales2012) as `2012`,
       (earnings2013, sales2013) as `2013`,
       (earnings2014, sales2014) as `2014`)
   );

-- Pivot and unpivot operators: negative tests.
-----------------------------------------------

-- The PIVOT operator refers to a column 'year' is not available in the input relation.
table courseSales
|> select course, earnings
|> pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   );

-- Non-literal PIVOT values are not supported.
table courseSales
|> pivot (
     sum(earnings)
     for `year` in (course, 2013)
   );

-- The PIVOT and UNPIVOT clauses are mutually exclusive.
table courseSales
|> select course, earnings
|> pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   )
   unpivot (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   );

table courseSales
|> select course, earnings
|> unpivot (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   )
   pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   );

-- Multiple PIVOT and/or UNPIVOT clauses are not supported in the same pipe operator.
table courseSales
|> select course, earnings
|> pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   )
   pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   );

table courseSales
|> select course, earnings
|> unpivot (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   )
   unpivot (
     earningsYear for `year` in (`2012`, `2013`, `2014`)
   )
   pivot (
     sum(earnings)
     for `year` in (2012, 2013)
   );

-- Sampling operators: positive tests.
--------------------------------------

-- We will use the REPEATABLE clause and/or adjust the sampling options to either remove no rows or
-- all rows to help keep the tests deterministic.
table t
|> tablesample (100 percent) repeatable (0);

table t
|> tablesample (2 rows) repeatable (0);

table t
|> tablesample (bucket 1 out of 1) repeatable (0);

table t
|> tablesample (100 percent) repeatable (0)
|> tablesample (5 rows) repeatable (0)
|> tablesample (bucket 1 out of 1) repeatable (0);

-- Sampling operators: negative tests.
--------------------------------------

-- The sampling method is required.
table t
|> tablesample ();

-- Negative sampling options are not supported.
table t
|> tablesample (-100 percent) repeatable (0);

table t
|> tablesample (-5 rows);

-- The sampling method may not refer to attribute names from the input relation.
table t
|> tablesample (x rows);

-- The bucket number is invalid.
table t
|> tablesample (bucket 2 out of 1);

-- Byte literals are not supported.
table t
|> tablesample (200b) repeatable (0);

-- Invalid byte literal syntax.
table t
|> tablesample (200) repeatable (0);

-- JOIN operators: positive tests.
----------------------------------

table join_test_t1
|> inner join join_test_empty_table;

table join_test_t1
|> cross join join_test_empty_table;

table join_test_t1
|> left outer join join_test_empty_table;

table join_test_t1
|> right outer join join_test_empty_table;

table join_test_t1
|> full outer join join_test_empty_table using (a);

table join_test_t1
|> full outer join join_test_empty_table on (join_test_t1.a = join_test_empty_table.a);

table join_test_t1
|> left semi join join_test_empty_table;

table join_test_t1
|> left anti join join_test_empty_table;

select * from join_test_t1 where true
|> inner join join_test_empty_table;

select 1 as x, 2 as y
|> inner join (select 1 as x, 4 as y) using (x);

table join_test_t1
|> inner join (join_test_t2 jt2 inner join join_test_t3 jt3 using (a)) using (a)
|> select a, join_test_t1.a, jt2.a, jt3.a;

table join_test_t1
|> inner join join_test_t2 tablesample (100 percent) repeatable (0) jt2 using (a);

table join_test_t1
|> inner join (select 1 as a) tablesample (100 percent) repeatable (0) jt2 using (a);

table join_test_t1
|> join join_test_t1 using (a);

-- Lateral joins.
table lateral_test_t1
|> join lateral (select c1);

table lateral_test_t1
|> join lateral (select c1 from lateral_test_t2);

table lateral_test_t1
|> join lateral (select lateral_test_t1.c1 from lateral_test_t2);

table lateral_test_t1
|> join lateral (select lateral_test_t1.c1 + t2.c1 from lateral_test_t2 t2);

table lateral_test_t1
|> join lateral (select *);

table lateral_test_t1
|> join lateral (select * from lateral_test_t2);

table lateral_test_t1
|> join lateral (select lateral_test_t1.* from lateral_test_t2);

table lateral_test_t1
|> join lateral (select lateral_test_t1.*, t2.* from lateral_test_t2 t2);

table lateral_test_t1
|> join lateral_test_t2
|> join lateral (select lateral_test_t1.c2 + lateral_test_t2.c2);

-- Natural joins.
table natural_join_test_t1
|> natural join natural_join_test_t2
|> where k = "one";

table natural_join_test_t1
|> natural join natural_join_test_t2 nt2
|> select natural_join_test_t1.*;

table natural_join_test_t1
|> natural join natural_join_test_t2 nt2
|> natural join natural_join_test_t3 nt3
|> select natural_join_test_t1.*, nt2.*, nt3.*;

-- JOIN operators: negative tests.
----------------------------------

-- Multiple joins within the same pipe operator are not supported without parentheses.
table join_test_t1
|> inner join join_test_empty_table
   inner join join_test_empty_table;

-- The join pipe operator can only refer to column names from the previous relation.
table join_test_t1
|> select 1 + 2 as result
|> full outer join join_test_empty_table on (join_test_t1.a = join_test_empty_table.a);

-- The table from the pipe input is not visible as a table name in the right side.
table join_test_t1 jt
|> cross join (select * from jt);

-- Set operations: positive tests.
----------------------------------

-- Union all.
table t
|> union all table t;

-- Union distinct.
table t
|> union table t;

-- Union all with a table subquery.
(select * from t)
|> union all table t;

-- Union distinct with a table subquery.
(select * from t)
|> union table t;

-- Union all with a VALUES list.
values (0, 'abc') tab(x, y)
|> union all table t;

-- Union distinct with a VALUES list.
-- The |> WHERE operator applies to the result of the |> UNION operator, not to the "table t" input.
values (2, 'xyz') tab(x, y)
|> union table t
|> where x = 0;

-- Union distinct with a VALUES list.
-- The |> DROP operator applies to the result of the |> UNION operator, not to the "table t" input.
values (2, 'xyz') tab(x, y)
|> union table t
|> drop x;

-- Union all with a table subquery on both the source and target sides.
(select * from t)
|> union all (select * from t);

-- Except all.
table t
|> except all table t;

-- Except distinct.
table t
|> except table t;

-- Intersect all.
table t
|> intersect all table t;

-- Intersect distinct.
table t
|> intersect table t;

-- Minus all.
table t
|> minus all table t;

-- Minus distinct.
table t
|> minus table t;

-- Set operations: negative tests.
----------------------------------

-- The UNION operator requires the same number of columns in the input relations.
table t
|> select x
|> union all table t;

-- The UNION operator requires the column types to be compatible.
table t
|> union all table st;

-- Sorting and repartitioning operators: positive tests.
--------------------------------------------------------

-- Order by.
table t
|> order by x;

-- Order by with a table subquery.
(select * from t)
|> order by x;

-- Order by with a VALUES list.
values (0, 'abc') tab(x, y)
|> order by x;

-- Limit.
table t
|> order by x
|> limit 1;

-- Limit with offset.
table t
|> where x = 1
|> select y
|> limit 2 offset 1;

-- Offset is allowed without limit.
table t
|> where x = 1
|> select y
|> offset 1;

-- LIMIT ALL and OFFSET 0 are equivalent to no LIMIT or OFFSET clause, respectively.
table t
|> limit all offset 0;

-- Distribute by.
table t
|> distribute by x;

-- Cluster by.
table t
|> cluster by x;

-- Sort and distribute by.
table t
|> sort by x distribute by x;

-- It is possible to apply a final ORDER BY clause on the result of a query containing pipe
-- operators.
table t
|> order by x desc
order by y;

-- Sorting and repartitioning operators: negative tests.
--------------------------------------------------------

-- Multiple order by clauses are not supported in the same pipe operator.
-- We add an extra "ORDER BY y" clause at the end in this test to show that the "ORDER BY x + y"
-- clause was consumed end the of the final query, not as part of the pipe operator.
table t
|> order by x desc order by x + y
order by y;

-- The ORDER BY clause may only refer to column names from the previous input relation.
table t
|> select 1 + 2 as result
|> order by x;

-- The DISTRIBUTE BY clause may only refer to column names from the previous input relation.
table t
|> select 1 + 2 as result
|> distribute by x;

-- Combinations of multiple ordering and limit clauses are not supported.
table t
|> order by x limit 1;

-- ORDER BY and SORT BY are not supported at the same time.
table t
|> order by x sort by x;

-- Aggregation operators: positive tests.
-----------------------------------------

-- Basic aggregation with a GROUP BY clause. The resulting table contains all the attributes from
-- the grouping keys followed by all the attributes from the aggregate functions, in order.
table other
|> aggregate sum(b) as result group by a;

-- Basic aggregation with a GROUP BY clause, followed by a SELECT of just the aggregate function.
-- This restricts the output attributes to just the aggregate function.
table other
|> aggregate sum(b) as result group by a
|> select result;

-- Basic aggregation with a GROUP BY clause, followed by a SELECT of just the grouping expression.
-- This restricts the output attributes to just the grouping expression. Note that we must use an
-- alias for the grouping expression to refer to it in the SELECT clause.
table other
|> aggregate sum(b) group by a + 1 as gkey
|> select gkey;

-- Basic aggregation on a constant table.
select 1 as x, 2 as y
|> aggregate group by x, y;

-- Basic aggregation with group by ordinals.
select 3 as x, 4 as y
|> aggregate group by 1, 2;

values (3, 4) as tab(x, y)
|> aggregate sum(y) group by 1;

values (3, 4), (5, 4) as tab(x, y)
|> aggregate sum(y) group by 1;

select 3 as x, 4 as y
|> aggregate sum(y) group by 1, 1;

select 1 as `1`, 2 as `2`
|> aggregate sum(`2`) group by `1`;

select 3 as x, 4 as y
|> aggregate sum(y) group by 2;

select 3 as x, 4 as y, 5 as z
|> aggregate sum(y) group by 2;

select 3 as x, 4 as y, 5 as z
|> aggregate sum(y) group by 3;

select 3 as x, 4 as y, 5 as z
|> aggregate sum(y) group by 2, 3;

select 3 as x, 4 as y, 5 as z
|> aggregate sum(y) group by 1, 2, 3;

select 3 as x, 4 as y, 5 as z
|> aggregate sum(y) group by x, 2, 3;

-- Basic table aggregation.
table t
|> aggregate sum(x);

-- Basic table aggregation with an alias.
table t
|> aggregate sum(x) + 1 as result_plus_one;

-- Grouping with no aggregate functions.
table other
|> aggregate group by a
|> where a = 1;

-- Group by an expression on columns, all of which are already grouped.
select 1 as x, 2 as y, 3 as z
|> aggregate group by x, y, x + y as z;

-- Group by an expression on columns, some of which (y) aren't already grouped.
select 1 as x, 2 as y, 3 as z
|> aggregate group by x as z, x + y as z;

-- We get an output column for each item in GROUP BY, even when they are duplicate expressions.
select 1 as x, 2 as y, named_struct('z', 3) as st
|> aggregate group by x, y, x, x, st.z, (st).z, 1 + x, 2 + x;

-- Chained aggregates.
select 1 x, 2 y, 3 z
|> aggregate sum(z) z group by x, y
|> aggregate avg(z) z group by x
|> aggregate count(distinct z) c;

-- Ambiguous name from duplicate GROUP BY item. This is generally allowed.
select 1 x, 3 z
|> aggregate count(*) group by x, z, x
|> select x;

-- Aggregate expressions may contain a mix of aggregate functions and grouping expressions.
table other
|> aggregate a + count(b) group by a;

-- Aggregation operators: negative tests.
-----------------------------------------

-- All aggregate expressions must contain at least one aggregate function.
table other
|> aggregate a group by a;

-- GROUP BY ALL is not currently supported.
select 3 as x, 4 as y
|> aggregate group by all;

-- The AGGREGATE GROUP BY ordinal position is out of range.
select 3 as x, 4 as y
|> aggregate sum(y) group by 5;

-- The AGGREGATE GROUP BY ordinal position is not positive.
select 3 as x, 4 as y
|> aggregate sum(y) group by 0;

-- An integer-literal ordinal in the AGGREGATE GROUP BY clause cannot be aliased.
select 3 as x, 4 as y
|> aggregate sum(y) group by 2 as grp;

select 3 as x, 4 as y
|> aggregate sum(y) group by x, 2 grp;

select 3 as x, 4 as y
|> aggregate sum(y) group by (2) as grp;

select 3 as x, 4 as y
|> aggregate sum(y) group by -1 as grp;

-- Aliases are allowed on grouping expressions other than integer literals.
select 3 as x, 4 as y
|> aggregate sum(y) group by x as grp;

select 3 as x, 4 as y
|> aggregate sum(y) group by 1 + 1 as grp;

select 3 as x, 4 as y
|> aggregate sum(y) group by 2L as grp;

-- The legacy config restores grouping by an aliased integer literal as a constant.
set spark.sql.legacy.allowAliasedPipeAggregateOrdinals=true;
select 3 as x, 4 as y
|> aggregate sum(y) group by 2 as grp;
set spark.sql.legacy.allowAliasedPipeAggregateOrdinals=false;

-- An aliased integer literal is a constant grouping key when GROUP BY ordinals are disabled.
set spark.sql.groupByOrdinal=false;
select 3 as x, 4 as y
|> aggregate sum(y) group by 2 as grp;
set spark.sql.groupByOrdinal=true;

-- GROUP BY ROLLUP is not supported yet.
table courseSales
|> aggregate sum(earnings) group by rollup(course, `year`)
|> where course = 'dotNET' and `year` = '2013';

-- GROUP BY CUBE is not supported yet.
table courseSales
|> aggregate sum(earnings) group by cube(course, `year`)
|> where course = 'dotNET' and `year` = '2013';

-- GROUPING SETS is not supported yet.
table courseSales
|> aggregate sum(earnings) group by course, `year` grouping sets(course, `year`)
|> where course = 'dotNET' and `year` = '2013';

-- GROUPING/GROUPING_ID is not supported yet.
table courseSales
|> aggregate sum(earnings), grouping(course) + 1
   group by course
|> where course = 'dotNET' and `year` = '2013';

-- GROUPING/GROUPING_ID is not supported yet.
table courseSales
|> aggregate sum(earnings), grouping_id(course)
   group by course
|> where course = 'dotNET' and `year` = '2013';

-- GROUP BY () is not valid syntax.
select 1 as x, 2 as y
|> aggregate group by ();

-- Non-aggregate expressions are not allowed in place of aggregate functions.
table other
|> aggregate a;

-- The AGGREGATE keyword requires a GROUP BY clause and/or aggregation function(s).
table other
|> aggregate;

-- The AGGREGATE GROUP BY list cannot be empty.
table other
|> aggregate group by;

-- The AGGREGATE keyword is required to perform grouping.
table other
|> group by a;

-- Window functions are not allowed in the AGGREGATE expression list.
table other
|> aggregate sum(a) over () group by b;

-- Ambiguous name from AGGREGATE list vs GROUP BY.
select 1 x, 2 y, 3 z
|> aggregate count(*) AS c, sum(x) AS x group by x
|> where c = 1
|> where x = 1;

-- WINDOW operators (within SELECT): positive tests.
---------------------------------------------------

-- SELECT with a WINDOW clause.
table windowTestData
|> select cate, sum(val) over w
   window w as (partition by cate order by val);

-- SELECT with RANGE BETWEEN as part of the window definition.
table windowTestData
|> select cate, sum(val) over w
   window w as (order by val_timestamp range between unbounded preceding and current row);

-- SELECT with a WINDOW clause not being referred in the SELECT list.
table windowTestData
|> select cate, val
    window w as (partition by cate order by val);

-- multiple SELECT clauses, each with a WINDOW clause (with the same window definition names).
table windowTestData
|> select cate, val, sum(val) over w as sum_val
   window w as (partition by cate)
|> select cate, val, sum_val, first_value(cate) over w
   window w as (order by val);

-- SELECT with a WINDOW clause for multiple window definitions.
table windowTestData
|> select cate, val, sum(val) over w1, first_value(cate) over w2
   window w1 as (partition by cate), w2 as (order by val);

-- SELECT with a WINDOW clause for multiple window functions over one window definition
table windowTestData
|> select cate, val, sum(val) over w, first_value(val) over w
   window w1 as (partition by cate order by val);

-- SELECT with a WINDOW clause, using struct fields.
(select col from st)
|> select col.i1, sum(col.i2) over w
   window w as (partition by col.i1 order by col.i2);

table st
|> select st.col.i1, sum(st.col.i2) over w
   window w as (partition by st.col.i1 order by st.col.i2);

table st
|> select spark_catalog.default.st.col.i1, sum(spark_catalog.default.st.col.i2) over w
   window w as (partition by spark_catalog.default.st.col.i1 order by spark_catalog.default.st.col.i2);

-- SELECT with one WINDOW definition shadowing a column name.
table windowTestData
|> select cate, sum(val) over val
   window val as (partition by cate order by val);

-- WINDOW operators (within SELECT): negative tests.
---------------------------------------------------

-- WINDOW without definition is not allowed in the pipe operator SELECT clause.
table windowTestData
|> select cate, sum(val) over w;

-- Multiple WINDOW clauses are not supported in the pipe operator SELECT clause.
table windowTestData
|> select cate, val, sum(val) over w1, first_value(cate) over w2
   window w1 as (partition by cate)
   window w2 as (order by val);

-- WINDOW definition cannot be referred across different pipe operator SELECT clauses.
table windowTestData
|> select cate, val, sum(val) over w as sum_val
   window w as (partition by cate order by val)
|> select cate, val, sum_val, first_value(cate) over w;

table windowTestData
|> select cate, val, first_value(cate) over w as first_val
|> select cate, val, sum(val) over w as sum_val
   window w as (order by val);

-- Exercise SQL compilation using a subset of TPC-DS table schemas.
-------------------------------------------------------------------

-- Q1
with customer_total_return as
(select
    sr_customer_sk as ctr_customer_sk,
    sr_store_sk as ctr_store_sk,
    sum(sr_return_amt) as ctr_total_return
  from store_returns, date_dim
  where sr_returned_date_sk = d_date_sk and d_year = 2000
  group by sr_customer_sk, sr_store_sk)
select c_customer_id
from customer_total_return ctr1, store, customer
where ctr1.ctr_total_return >
  (select avg(ctr_total_return) * 1.2
  from customer_total_return ctr2
  where ctr1.ctr_store_sk = ctr2.ctr_store_sk)
  and s_store_sk = ctr1.ctr_store_sk
  and s_state = 'tn'
  and ctr1.ctr_customer_sk = c_customer_sk
order by c_customer_id
limit 100;

with customer_total_return as
  (from store_returns
  |> join date_dim
  |> where sr_returned_date_sk = d_date_sk and d_year = 2000
  |> aggregate sum(sr_return_amt) as ctr_total_return
       group by sr_customer_sk as ctr_customer_sk, sr_store_sk as ctr_store_sk)
from customer_total_return ctr1
|> join store
|> join customer
|> where ctr1.ctr_total_return >
     (table customer_total_return
      |> as ctr2
      |> where ctr1.ctr_store_sk = ctr2.ctr_store_sk
      |> aggregate avg(ctr_total_return) * 1.2)
     and s_store_sk = ctr1.ctr_store_sk
     and s_state = 'tn'
     and ctr1.ctr_customer_sk = c_customer_sk
|> order by c_customer_id
|> limit 100
|> select c_customer_id;

-- Q2
with wscs as
( select
    sold_date_sk,
    sales_price
  from (select
    ws_sold_date_sk sold_date_sk,
    ws_ext_sales_price sales_price
  from web_sales) x
  union all
  (select
    cs_sold_date_sk sold_date_sk,
    cs_ext_sales_price sales_price
  from catalog_sales)),
    wswscs as
  ( select
    d_week_seq,
    sum(case when (d_day_name = 'sunday')
      then sales_price
        else null end)
    sun_sales,
    sum(case when (d_day_name = 'monday')
      then sales_price
        else null end)
    mon_sales,
    sum(case when (d_day_name = 'tuesday')
      then sales_price
        else null end)
    tue_sales,
    sum(case when (d_day_name = 'wednesday')
      then sales_price
        else null end)
    wed_sales,
    sum(case when (d_day_name = 'thursday')
      then sales_price
        else null end)
    thu_sales,
    sum(case when (d_day_name = 'friday')
      then sales_price
        else null end)
    fri_sales,
    sum(case when (d_day_name = 'saturday')
      then sales_price
        else null end)
    sat_sales
  from wscs, date_dim
  where d_date_sk = sold_date_sk
  group by d_week_seq)
select
  d_week_seq1,
  round(sun_sales1 / sun_sales2, 2),
  round(mon_sales1 / mon_sales2, 2),
  round(tue_sales1 / tue_sales2, 2),
  round(wed_sales1 / wed_sales2, 2),
  round(thu_sales1 / thu_sales2, 2),
  round(fri_sales1 / fri_sales2, 2),
  round(sat_sales1 / sat_sales2, 2)
from
  (select
    wswscs.d_week_seq d_week_seq1,
    sun_sales sun_sales1,
    mon_sales mon_sales1,
    tue_sales tue_sales1,
    wed_sales wed_sales1,
    thu_sales thu_sales1,
    fri_sales fri_sales1,
    sat_sales sat_sales1
  from wswscs, date_dim
  where date_dim.d_week_seq = wswscs.d_week_seq and d_year = 2001) y,
  (select
    wswscs.d_week_seq d_week_seq2,
    sun_sales sun_sales2,
    mon_sales mon_sales2,
    tue_sales tue_sales2,
    wed_sales wed_sales2,
    thu_sales thu_sales2,
    fri_sales fri_sales2,
    sat_sales sat_sales2
  from wswscs, date_dim
  where date_dim.d_week_seq = wswscs.d_week_seq and d_year = 2001 + 1) z
where d_week_seq1 = d_week_seq2 - 53
order by d_week_seq1;

with wscs as
  (table web_sales
  |> select
       ws_sold_date_sk sold_date_sk,
       ws_ext_sales_price sales_price
  |> as x
  |> union all (
       table catalog_sales
       |> select
            cs_sold_date_sk sold_date_sk,
            cs_ext_sales_price sales_price)
  |> select
       sold_date_sk,
       sales_price),
wswscs as
  (table wscs
  |> join date_dim
  |> where d_date_sk = sold_date_sk
  |> aggregate
      sum(case when (d_day_name = 'sunday')
        then sales_price
          else null end)
      sun_sales,
      sum(case when (d_day_name = 'monday')
        then sales_price
          else null end)
      mon_sales,
      sum(case when (d_day_name = 'tuesday')
        then sales_price
          else null end)
      tue_sales,
      sum(case when (d_day_name = 'wednesday')
        then sales_price
          else null end)
      wed_sales,
      sum(case when (d_day_name = 'thursday')
        then sales_price
          else null end)
      thu_sales,
      sum(case when (d_day_name = 'friday')
        then sales_price
          else null end)
      fri_sales,
      sum(case when (d_day_name = 'saturday')
        then sales_price
          else null end)
      sat_sales
      group by d_week_seq)
table wswscs
|> join date_dim
|> where date_dim.d_week_seq = wswscs.d_week_seq AND d_year = 2001
|> select
     wswscs.d_week_seq d_week_seq1,
     sun_sales sun_sales1,
     mon_sales mon_sales1,
     tue_sales tue_sales1,
     wed_sales wed_sales1,
     thu_sales thu_sales1,
     fri_sales fri_sales1,
     sat_sales sat_sales1
|> as y
|> join (
     table wswscs
     |> join date_dim
     |> where date_dim.d_week_seq = wswscs.d_week_seq AND d_year = 2001 + 1
     |> select
          wswscs.d_week_seq d_week_seq2,
          sun_sales sun_sales2,
          mon_sales mon_sales2,
          tue_sales tue_sales2,
          wed_sales wed_sales2,
          thu_sales thu_sales2,
          fri_sales fri_sales2,
          sat_sales sat_sales2
     |> as z)
|> where d_week_seq1 = d_week_seq2 - 53
|> order by d_week_seq1
|> select
     d_week_seq1,
     round(sun_sales1 / sun_sales2, 2),
     round(mon_sales1 / mon_sales2, 2),
     round(tue_sales1 / tue_sales2, 2),
     round(wed_sales1 / wed_sales2, 2),
     round(thu_sales1 / thu_sales2, 2),
     round(fri_sales1 / fri_sales2, 2),
     round(sat_sales1 / sat_sales2, 2);

-- Q3
select
  dt.d_year,
  item.i_brand_id brand_id,
  item.i_brand brand,
  sum(ss_ext_sales_price) sum_agg
from date_dim dt, store_sales, item
where dt.d_date_sk = store_sales.ss_sold_date_sk
  and store_sales.ss_item_sk = item.i_item_sk
  and item.i_manufact_id = 128
  and dt.d_moy = 11
group by dt.d_year, item.i_brand, item.i_brand_id
order by dt.d_year, sum_agg desc, brand_id
limit 100;

table date_dim
|> as dt
|> join store_sales
|> join item
|> where dt.d_date_sk = store_sales.ss_sold_date_sk
     and store_sales.ss_item_sk = item.i_item_sk
     and item.i_manufact_id = 128
     and dt.d_moy = 11
|> aggregate sum(ss_ext_sales_price) sum_agg
     group by dt.d_year d_year, item.i_brand_id brand_id, item.i_brand brand
|> order by d_year, sum_agg desc, brand_id
|> limit 100;

-- Q12
select
  i_item_desc,
  i_category,
  i_class,
  i_current_price,
  sum(ws_ext_sales_price) as itemrevenue,
  sum(ws_ext_sales_price) * 100 / sum(sum(ws_ext_sales_price))
  over
  (partition by i_class) as revenueratio
from
  web_sales, item, date_dim
where
  ws_item_sk = i_item_sk
    and i_category in ('sports', 'books', 'home')
    and ws_sold_date_sk = d_date_sk
    and d_date between cast('1999-02-22' as date)
  and (cast('1999-02-22' as date) + interval 30 days)
group by
  i_item_id, i_item_desc, i_category, i_class, i_current_price
order by
  i_category, i_class, i_item_id, i_item_desc, revenueratio
limit 100;

table web_sales
|> join item
|> join date_dim
|> where ws_item_sk = i_item_sk
     and i_category in ('sports', 'books', 'home')
     and ws_sold_date_sk = d_date_sk
     and d_date between cast('1999-02-22' as date)
     and (cast('1999-02-22' as date) + interval 30 days)
|> aggregate sum(ws_ext_sales_price) AS itemrevenue
     group by i_item_id, i_item_desc, i_category, i_class, i_current_price
|> extend
     itemrevenue * 100 / sum(itemrevenue)
       over (partition by i_class) as revenueratio
|> order by i_category, i_class, i_item_id, i_item_desc, revenueratio
|> select i_item_desc, i_category, i_class, i_current_price, itemrevenue, revenueratio
|> limit 100;

-- Q44
select
  asceding.rnk,
  i1.i_product_name best_performing,
  i2.i_product_name worst_performing
from (select *
from (select
  item_sk,
  rank()
  over (
    order by rank_col asc) rnk
from (select
  ss_item_sk item_sk,
  avg(ss_net_profit) rank_col
from store_sales ss1
where ss_store_sk = 4
group by ss_item_sk
having avg(ss_net_profit) > 0.9 * (select avg(ss_net_profit) rank_col
from store_sales
where ss_store_sk = 4
  and ss_addr_sk is null
group by ss_store_sk)) v1) v11
where rnk < 11) asceding,
  (select *
  from (select
    item_sk,
    rank()
    over (
      order by rank_col desc) rnk
  from (select
    ss_item_sk item_sk,
    avg(ss_net_profit) rank_col
  from store_sales ss1
  where ss_store_sk = 4
  group by ss_item_sk
  having avg(ss_net_profit) > 0.9 * (select avg(ss_net_profit) rank_col
  from store_sales
  where ss_store_sk = 4
    and ss_addr_sk is null
  group by ss_store_sk)) v2) v21
  where rnk < 11) descending,
  item i1, item i2
where asceding.rnk = descending.rnk
  and i1.i_item_sk = asceding.item_sk
  and i2.i_item_sk = descending.item_sk
order by asceding.rnk
limit 100;

from store_sales ss1
|> where ss_store_sk = 4
|> aggregate avg(ss_net_profit) rank_col
     group by ss_item_sk as item_sk
|> where rank_col > 0.9 * (
     from store_sales
     |> where ss_store_sk = 4
          and ss_addr_sk is null
     |> aggregate avg(ss_net_profit) rank_col
          group by ss_store_sk
     |> select rank_col)
|> as v1
|> select
     item_sk,
     rank() over (
       order by rank_col asc) rnk
|> as v11
|> where rnk < 11
|> as asceding
|> join (
     from store_sales ss1
     |> where ss_store_sk = 4
     |> aggregate avg(ss_net_profit) rank_col
          group by ss_item_sk as item_sk
     |> where rank_col > 0.9 * (
          table store_sales
          |> where ss_store_sk = 4
               and ss_addr_sk is null
          |> aggregate avg(ss_net_profit) rank_col
               group by ss_store_sk
          |> select rank_col)
     |> as v2
     |> select
          item_sk,
          rank() over (
            order by rank_col asc) rnk
     |> as v21
     |> where rnk < 11) descending
|> join item i1
|> join item i2
|> where asceding.rnk = descending.rnk
     and i1.i_item_sk = asceding.item_sk
     and i2.i_item_sk = descending.item_sk
|> order by asceding.rnk
|> select
     asceding.rnk,
     i1.i_product_name best_performing,
     i2.i_product_name worst_performing;

-- Q51
with web_v1 as (
  select
    ws_item_sk item_sk,
    d_date,
    sum(sum(ws_sales_price))
    over (partition by ws_item_sk
      order by d_date
      rows between unbounded preceding and current row) cume_sales
  from web_sales, date_dim
  where ws_sold_date_sk = d_date_sk
    and d_month_seq between 1200 and 1200 + 11
    and ws_item_sk is not null
  group by ws_item_sk, d_date),
    store_v1 as (
    select
      ss_item_sk item_sk,
      d_date,
      sum(sum(ss_sales_price))
      over (partition by ss_item_sk
        order by d_date
        rows between unbounded preceding and current row) cume_sales
    from store_sales, date_dim
    where ss_sold_date_sk = d_date_sk
      and d_month_seq between 1200 and 1200 + 11
      and ss_item_sk is not null
    group by ss_item_sk, d_date)
select *
from (select
  item_sk,
  d_date,
  web_sales,
  store_sales,
  max(web_sales)
  over (partition by item_sk
    order by d_date
    rows between unbounded preceding and current row) web_cumulative,
  max(store_sales)
  over (partition by item_sk
    order by d_date
    rows between unbounded preceding and current row) store_cumulative
from (select
  case when web.item_sk is not null
    then web.item_sk
  else store.item_sk end item_sk,
  case when web.d_date is not null
    then web.d_date
  else store.d_date end d_date,
  web.cume_sales web_sales,
  store.cume_sales store_sales
from web_v1 web full outer join store_v1 store on (web.item_sk = store.item_sk
  and web.d_date = store.d_date)
     ) x) y
where web_cumulative > store_cumulative
order by item_sk, d_date
limit 100;

with web_v1 as (
  table web_sales
  |> join date_dim
  |> where ws_sold_date_sk = d_date_sk
       and d_month_seq between 1200 and 1200 + 11
       and ws_item_sk is not null
  |> aggregate sum(ws_sales_price) as sum_ws_sales_price
       group by ws_item_sk as item_sk, d_date
  |> extend sum(sum_ws_sales_price)
       over (partition by item_sk
         order by d_date
         rows between unbounded preceding and current row)
       as cume_sales),
store_v1 as (
  table store_sales
  |> join date_dim
  |> where ss_sold_date_sk = d_date_sk
       and d_month_seq between 1200 and 1200 + 11
       and ss_item_sk is not null
  |> aggregate sum(ss_sales_price) as sum_ss_sales_price
       group by ss_item_sk as item_sk, d_date
  |> extend sum(sum_ss_sales_price)
       over (partition by item_sk
           order by d_date
           rows between unbounded preceding and current row)
       as cume_sales)
table web_v1
|> as web
|> full outer join store_v1 store
     on (web.item_sk = store.item_sk and web.d_date = store.d_date)
|> select
     case when web.item_sk is not null
       then web.item_sk
       else store.item_sk end item_sk,
     case when web.d_date is not null
       then web.d_date
       else store.d_date end d_date,
     web.cume_sales web_sales,
     store.cume_sales store_sales
|> as x
|> select
     item_sk,
     d_date,
     web_sales,
     store_sales,
     max(web_sales)
       over (partition by item_sk
         order by d_date
         rows between unbounded preceding and current row) web_cumulative,
     max(store_sales)
       over (partition by item_sk
         order by d_date
         rows between unbounded preceding and current row) store_cumulative
|> as y
|> where web_cumulative > store_cumulative
|> order by item_sk, d_date
|> limit 100;

-- Single PIPE token syntax (|): positive tests.
--------------------------------------------------
-- Test that the single PIPE token (|) works as an alternative to OPERATOR_PIPE (|>) for all pipe operators.

-- SELECT with single pipe.
table t
| select x, y;

-- EXTEND with single pipe.
table t
| extend x + length(y) as z;

-- SET with single pipe.
table t
| extend 1 as z
| set z = x + length(y);

-- EVAL with single pipe.
table t
| eval z = x + length(y), x = z;

-- WINDOW with single pipe.
table windowTestData
| select cate, sum(val) over w
  window w as (partition by cate order by val);

-- Complex chained query with single pipe.
from store_sales ss1
| where ss_store_sk = 4
| aggregate avg(ss_net_profit) rank_col
    group by ss_item_sk as item_sk
| select item_sk, rank_col
| where rank_col > 0
| order by rank_col desc
| limit 1000;

-- Mixed single pipe (|) and double pipe (|>) operators in same query.
table t
|> select x, y
| where x < 2
|> extend x + 1 as z
| order by z;

-- Single PIPE token syntax (|): bitwise OR behavior.
----------------------------------------------------------------------------

-- This query is ambiguous because it can be parsed as either a sequence of pipe operators or
-- a bitwise OR operation like "select *, (x + 1 | extend) as y".
-- We test it as a valid query both ways.
-- This technically makes enabling the single-character pipe operator a breaking change;
-- however, an analysis of SQL usage found no instances of SELECT/EXTEND/etc. keywords
-- being used in bitwise OR operations.
from t
| extend 9 as `extend`
| select *, x + 1
| extend y;

-- Here we define a variable named "extend" and then refer to it in a following query.
-- However, with the single-character pipe operator feature enabled, we do not allow the bitwise
-- OR operation to consume the "extend" reference. This decision is intentional since we wish to
-- reserve the token sequence of | followed by SELECT/EXTEND/etc. for pipe syntax only.
declare or replace extend int = 5;
select 1 | extend y;
set spark.sql.parser.singleCharacterPipeOperator.enabled=false;
select 1 | extend y;
set spark.sql.parser.singleCharacterPipeOperator.enabled=true;
drop temporary variable extend;

-- EVAL starts a pipe operator only before an assignment, so these are bitwise OR operations with a
-- column named eval.
select x | eval from values (1, 2) as v(x, eval);

select x | eval as y from values (1, 2) as v(x, eval);

select * from values (1, 2) as v(x, eval) where (x | eval) = 3;

-- Single PIPE token with configuration disabled: negative tests.
------------------------------------------------------------------
-- Test that when spark.sql.parser.singleCharacterPipeOperator.enabled is set to false,
-- the single pipe token (|) is only used for bitwise OR and not for pipe operators.

-- Disable the single character pipe operator.
set spark.sql.parser.singleCharacterPipeOperator.enabled=false;

-- Verify that |> still works with the configuration disabled.
table t
|> select x, y;

-- Try to use single pipe for SELECT - should fail with parse error.
table t
| select x, y;

-- Verify that bitwise OR still works with the configuration disabled.
select 1 | 2 as result;

-- Re-enable the single character pipe operator for remaining tests.
set spark.sql.parser.singleCharacterPipeOperator.enabled=true;

-- Verify that single pipe works again after re-enabling.
table t
| select x, y;

-- Aggregates in SELECT: positive tests.
------------------------------------------
-- Aggregate functions can be used in |> SELECT without requiring the |> AGGREGATE keyword.

-- Aggregates in SELECT.
table other
|> select sum(a) as result;

-- Aggregates in SELECT with multiple aggregate functions.
table other
|> select sum(a) as total_a, avg(b) as avg_b;

-- Aggregates in SELECT with WHERE clause.
table other
|> where b > 1
|> select sum(a) as result;

-- Aggregates in SELECT with chaining.
table other
|> select sum(a) as total_a
|> select total_a * 2 as doubled;

-- Mixed aggregates and non-aggregates in SELECT (should work like regular aggregation).
table other
|> select a, sum(b) as sum_b group by a;

-- Multiple grouping columns in SELECT.
select 1 as x, 2 as y, 3 as z
|> select x, y, sum(z) as total group by x, y;

-- GROUP BY with ordinal position referring to input column.
table other
|> select a, sum(b) as sum_b group by 1;

-- Chaining: GROUP BY followed by WHERE on aggregated result.
table other
|> select a, sum(b) as sum_b group by a
|> where sum_b > 1;

-- GROUP BY with expression and alias.
select 1 as x, 2 as y
|> select x + 1 as x_plus_one, sum(y) as sum_y group by x + 1;

-- Non-aggregated column without being in GROUP BY should fail.
table other
|> select a, sum(b) as sum_b group by b;

-- Aggregates in SELECT: negative tests.
------------------------------------------

-- Aggregates in EXTEND are not allowed.
table other
|> extend sum(a) as total_a;

-- Aggregates in WHERE are not allowed.
table other
|> where sum(a) > 5;

-- The |> AGGREGATE keyword also works for aggregation.
table other
|> aggregate sum(a) as total_a;

-- A pipe projection does not expose a removed struct through star or field resolution.
from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select id
|> select h.*;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select id
|> select h.a;

-- The removed struct is also not exposed after DROP or AGGREGATE, or to WHERE and EXTEND, but
-- stays visible when it is kept, renamed, or qualified through a relation alias.
from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> drop h
|> select h.*;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> drop h
|> select h.a;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> aggregate count(*) as c group by id
|> select h.a;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select id
|> where h.a > 0;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select id
|> extend h.a as z;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select id, h
|> select h.*;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select h as g
|> select g.*, g.a;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> select h as g
|> select h.a;

from values (1, named_struct('a', 10, 'b', 20)) as tab(id, h)
|> as x
|> select x.h.a;

-- Outer generators: positive tests.
--------------------------------------

-- Outer generators are allowed as top-level items in the pipe SELECT list, as in a plain SELECT.
table outer_gen_test
|> select id, explode_outer(tags) as tag;

table outer_gen_test
|> select id, posexplode_outer(tags);

table outer_gen_test
|> select id, inline_outer(transform(tags, t -> named_struct('tag', t)));

table outer_gen_test
|> select id, explode_outer(map_from_arrays(tags, tags));

-- Outer generators in the pipe EXTEND list.
table outer_gen_test
|> extend explode_outer(tags) as tag
|> select id, tag;

-- Outer generators in the pipe SET list.
table outer_gen_test
|> set tags = explode_outer(tags)
|> select id, tags;

-- Outer generators over aggregate functions in the pipe AGGREGATE list.
table outer_gen_test
|> aggregate explode_outer(collect_list(id)) as id group by author;

-- Outer generators over the result of a global aggregation with no input rows.
table outer_gen_test
|> where id > 10
|> aggregate collect_list(id) as ids
|> select explode_outer(ids);

-- Generators with a parenthesized alias list in the pipe EXTEND and AGGREGATE lists.
table outer_gen_test
|> extend posexplode_outer(tags) as (pos, tag)
|> select id, pos, tag;

table outer_gen_test
|> extend explode_outer(map_from_arrays(tags, tags)) as (k, v)
|> select id, k, v;

table outer_gen_test
|> extend inline_outer(transform(tags, t -> named_struct('tag', t, 'len', length(t)))) as (tag, len)
|> select id, tag, len;

table outer_gen_test
|> extend posexplode(tags) as (pos, tag)
|> select id, pos, tag;

table outer_gen_test
|> aggregate posexplode_outer(collect_list(id)) as (pos, id) group by author;

table outer_gen_test
|> aggregate explode_outer(map_from_arrays(collect_list(id), collect_list(id))) as (k, v)
   group by author;

table outer_gen_test
|> aggregate inline_outer(collect_list(named_struct('id', id, 'n', size(tags)))) as (id, n)
   group by author;

table outer_gen_test
|> aggregate posexplode(collect_list(id)) as (pos, id) group by author;

-- Generators that only resolve after type coercion of their arguments, such as stack with an
-- untyped NULL, with a parenthesized alias list, a single-name alias, or no alias.
table outer_gen_test
|> extend stack(2, id, null) as (a)
|> select id, a;

table outer_gen_test
|> aggregate stack(2, count(*), null) as (c) group by author;

table outer_gen_test
|> select id, stack(2, id, null) as a;

table outer_gen_test
|> select id, stack(2, id, null);

table outer_gen_test
|> extend stack(2, id, null) as a
|> select id, a;

table outer_gen_test
|> extend stack(2, id, null)
|> select id, col0;

-- Outer generators over an empty aggregated array return one NULL row per group, while the
-- non-outer generator returns no rows.
table outer_gen_test
|> aggregate explode_outer(collect_list(if(id > 10, id, null))) as id group by author;

table outer_gen_test
|> aggregate explode(collect_list(if(id > 10, id, null))) as id group by author;

-- A generator that needs type coercion in the pipe SET list.
table outer_gen_test
|> set id = stack(2, id, null)
|> select id, author;

-- A generator item whose arguments resolve before the input plan below it does.
table outer_gen_test
|> extend explode_outer(tags) as t
|> extend posexplode_outer(array(1, 2)) as (p, v)
|> select id, t, p, v;

-- A parenthesized alias list keeps its names when another generator in the same list is planned
-- first, after the input plan resolves.
from values (1, array('a')) as tab(id, arr)
|> extend explode(array(1, 2)) as a, posexplode(array('x', 'y')) as (pos, b)
|> select id, a, pos, b;

table outer_gen_test
|> extend explode_outer(tags) as t
|> extend explode(array(1)) as e, posexplode_outer(array(1, 2)) as (p, v)
|> select id, t, e, p, v;

-- The same, with alias list items whose generator arguments are columns, which resolve only
-- after the input plan does.
from values (1, array('a')) as tab(id, arr)
|> extend explode(array(1, 2)) as a, posexplode(arr) as (pos, b)
|> select id, a, pos, b;

table outer_gen_test
|> extend explode_outer(tags) as t
|> extend explode(array(1)) as e, posexplode_outer(tags) as (p, v)
|> select id, t, e, p, v;

table outer_gen_test
|> extend explode_outer(tags) as t
|> aggregate posexplode_outer(collect_list(t)) as (p, v) group by author;

-- Outer generators: negative tests.
--------------------------------------

-- Outer generators nested inside other expressions are not allowed, as in a plain SELECT.
table outer_gen_test
|> select upper(explode_outer(tags));

select upper(explode_outer(tags)) from outer_gen_test;

-- The pipe AGGREGATE list requires an aggregate function.
table outer_gen_test
|> aggregate explode_outer(tags);

-- The pipe EXTEND list does not allow aggregate functions.
table outer_gen_test
|> extend explode_outer(collect_list(tags));

-- A parenthesized alias list over an outer generator follows the same pipe rules.
table outer_gen_test
|> extend posexplode_outer(collect_list(tags)) as (pos, tag);

table outer_gen_test
|> aggregate posexplode_outer(tags) as (pos, tag);

table outer_gen_test
|> extend upper(explode_outer(tags)) as (a, b);

select *, upper(explode_outer(tags)) as (a, b) from outer_gen_test;

-- A generator with a wrongly typed argument reports the same error as the plain SQL query.
table outer_gen_test
|> select id, explode_outer(id);

select id, explode_outer(id) from outer_gen_test;

table outer_gen_test
|> extend posexplode(id) as (pos, v);

select *, posexplode(id) as (pos, v) from outer_gen_test;

-- In the pipe AGGREGATE list, the aggregate checks run before a generator's own type check.
table outer_gen_test
|> aggregate explode_outer(id);

table outer_gen_test
|> aggregate explode_outer(count(*)) group by author;

-- Cleanup.
-----------
drop table t;
drop table other;
drop table st;

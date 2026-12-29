-- CHAR fields of row values, structs and arrays compared with constants or with other row values
create table char_nested(i int, c char(5), c3 char(3), v string, s struct<c: char(4), i: int>, a array<char(3)>) using parquet;
insert into char_nested values (1, 'NY', 'NY', 'NY ', struct('us', 1), array('q', 'ab'));
create table char_nested2(c char(3), i int, s struct<c: char(3), i: int>) using parquet;
insert into char_nested2 values ('NY', 1, struct('us', 1)), ('CA', 2, null);

select (c, i) = ('NY', 1), (c, i) <> ('NY', 1), (c, i) <=> ('NY', 1), ('NY', 1) <=> (c, i) from char_nested;
select (c, i) in (('CA', 2), ('NY', 1)), (c, i) not in (('NY', 1)), (c, i) > ('NY', 1) from char_nested;
select i from char_nested where (c, i) in (('NY', 1));
select array(c) = array('NY'), array(c, c3) = array('NY', 'NY'), struct(c, i) = struct('NY', 1), (c, c3) <=> (c3, c) from char_nested;
select s = named_struct('c', 'us', 'i', 1), a = array('q', 'ab'), a <> array('q', 'ab'), a = array('abcdef') from char_nested;
select t.i from char_nested t join char_nested2 t2 on (t.c, t.i) = (t2.c, t2.i);
select t.i from char_nested t join char_nested2 t2 on (t.c, t.i) <=> (t2.c, t2.i);
select t.i from char_nested t join char_nested2 t2 on array(t.c) = array(t2.c);
select i, s = named_struct('c', 'us', 'i', 1) from char_nested2 order by i;
select (c, i) in (('NY', 1), (v, 2)), (c, i) not in ((v, 1), ('NY', 1)), array(c) = array_repeat('NY', 1) from char_nested;

-- Not changed: a STRING field at the position, NULL values, and comparisons of columns only
select (v, i) <=> ('NY', 1), array(c, v) = array('NY', 'NY '), (c, i) in ((cast(null as string), 1)), s = cast(null as struct<c: string, i: int>) from char_nested;
select exists (select 1 from char_nested2 t2 where t2.s in (t.s)) from char_nested t;

-- Row values compared as structs are padded too
set spark.sql.legacy.compareRowValuesAsStructs=true;
select (c, i) = ('NY', 1), (c, i) <> ('NY', 1) from char_nested;
select t.i from char_nested t join char_nested2 t2 on (t.c, t.i) = (t2.c, t2.i);
set spark.sql.legacy.compareRowValuesAsStructs=false;

-- The legacy config compares the CHAR fields without padding
set spark.sql.legacy.noCharPaddingInNestedComparison=true;
select (c, i) in (('NY', 1)), (c, i) <=> ('NY', 1), array(c) = array('NY'), s = named_struct('c', 'us', 'i', 1) from char_nested;
set spark.sql.legacy.noCharPaddingInNestedComparison=false;

drop table char_nested;
drop table char_nested2;

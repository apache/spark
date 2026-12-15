select try_to_timestamp(null), try_to_timestamp('2016-12-31 00:12:00'), try_to_timestamp('2016-12-31', 'yyyy-MM-dd');
select try_to_timestamp(1);
select try_to_timestamp('2016-12-31 abc');
select try_to_timestamp('2019-10-06 10:11:12.', 'yyyy-MM-dd HH:mm:ss.SSSSSS[zzz]');
select try_to_timestamp("02-29", "MM-dd");
select try_to_timestamp('22 05 2020 Friday', 'dd MM yyyy EEEEEE');

select try_to_time(null), try_to_time('00:12:00'), try_to_time('01:02:03', 'HH:mm:ss');
select try_to_time(1);
select try_to_time('12:00:00 abc');
select try_to_time('10:11:12.', 'HH:mm:ss.SSSSSS');
select try_to_time('24-00', 'HH-mm');

-- An error raised by an argument of try_to_time surfaces, and only a failed parse gives NULL.
select try_to_time(element_at(array('10:00:00'), 5));
select try_to_time('10:00', element_at(array('HH:mm'), 5));
select try_to_time(s), try_to_time(s, 'HH:mm'), try_to_time('10:00', s)
from (select string(id) || 'x' as s from range(1));
select try_to_time(element_at(array(s), 5)) from (select string(id) as s from range(1));
select try_to_time('10:00', element_at(array(s), 5)) from (select string(id) as s from range(1));

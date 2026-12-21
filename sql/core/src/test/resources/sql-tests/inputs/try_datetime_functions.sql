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

-- An error raised by an argument of try_make_timestamp_ntz surfaces, and only an overflow gives NULL.
select try_make_timestamp_ntz(element_at(array(date'2024-01-01'), 5), time'10:00:00');
select try_make_timestamp_ntz(date'2024-01-01', element_at(array(time'10:00:00'), 5));
select try_make_timestamp_ntz(date_from_unix_date(2147483647), time'10:00:00');
select try_make_timestamp_ntz(element_at(array(date_from_unix_date(id)), 5), time'10:00:00')
from range(1);
select try_make_timestamp_ntz(date_from_unix_date(2147483647 - id), time'10:00:00') from range(1);

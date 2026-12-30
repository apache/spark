-- try_to_binary
-- base64 valid
select try_to_binary('', 'base64');
select try_to_binary('  ', 'base64');
select try_to_binary(' ab cd ', 'base64');
select try_to_binary(' ab c=', 'base64');
select try_to_binary(' ab cdef= = ', 'base64');
select try_to_binary(
  concat(' b25lIHR3byB0aHJlZSBmb3VyIGZpdmUgc2l4IHNldmVuIGVpZ2h0IG5pbmUgdGVuIGVsZXZlbiB0',
         'd2VsdmUgdGhpcnRlZW4gZm91cnRlZW4gZml2dGVlbiBzaXh0ZWVuIHNldmVudGVlbiBlaWdodGVl'), 'base64');
-- base64 invalid
select try_to_binary('a', 'base64');
select try_to_binary('a?', 'base64');
select try_to_binary('abcde', 'base64');
select try_to_binary('abcd=', 'base64');
select try_to_binary('a===', 'base64');
select try_to_binary('ab==f', 'base64');
-- utf-8
select try_to_binary(
  '∮ E⋅da = Q,  n → ∞, ∑ f(i) = ∏ g(i), ∀x∈ℝ: ⌈x⌉ = −⌊−x⌋, α ∧ ¬β = ¬(¬α ∨ β)', 'utf-8');
select try_to_binary('大千世界', 'utf8');
select try_to_binary('', 'utf-8');
select try_to_binary('  ', 'utf8');
-- hex valid
select try_to_binary('737472696E67');
select try_to_binary('737472696E67', 'hex');
select try_to_binary('');
select try_to_binary('1', 'hex');
select try_to_binary('FF');
select try_to_binary('123');
select try_to_binary('12345');
-- hex invalid
select try_to_binary('GG');
select try_to_binary('01 AF', 'hex');
-- 'format' parameter can be any foldable string value, not just literal.
select try_to_binary('abc', concat('utf', '-8'));
select try_to_binary(' ab cdef= = ', substr('base64whynot', 0, 6));
select try_to_binary(' ab cdef= = ', replace('HEX0', '0'));
-- 'format' parameter is case insensitive.
select try_to_binary('abc', 'Hex');
-- null inputs lead to null result.
select try_to_binary('abc', null);
select try_to_binary(null, 'utf-8');
select try_to_binary(null, null);
select try_to_binary(null, cast(null as string));
-- invalid format
select try_to_binary('abc', 1);
select try_to_binary('abc', 'invalidFormat');
-- An error raised by an argument surfaces, and only an invalid input or format gives NULL.
select try_to_binary(element_at(array('a'), 5), 'utf-8');
select try_to_binary(element_at(array('a'), 5));
select try_to_binary(element_at(array('a'), 5), 'base64');
select try_to_binary(element_at(array(s), 5), 'base64') from (select string(id) as s from range(1));
select try_to_binary(s, 'base64'), try_to_binary(s, 'hex'), try_to_binary(s, 'invalidFormat')
from (select string(id) || '!' as s from range(1));

-- try_aes_decrypt
select try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), '0000111122223333', 'GCM');
select try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), '0000111122223334', 'GCM');
select try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), '00001111', 'GCM');
select try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), '0000111122223333', 'XTS');
select try_aes_decrypt(cast(element_at(array('a'), 5) as binary), '0000111122223333');
select try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), element_at(array('0000111122223333'), 5), 'GCM');
select try_aes_decrypt(cast(s as binary), '0000111122223333'), try_aes_decrypt(unhex(s), s)
from (select string(id) || 'x' as s from range(1));
select try_aes_decrypt(cast(element_at(array(s), 5) as binary), '0000111122223333')
from (select string(id) as s from range(1));

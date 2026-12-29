# -*- coding: utf-8 -*-
"""
Test parameters substitution.
"""

import datetime
import uuid
from decimal import Decimal

import pytest

from apymssql.utils import _format_simple, format_query
from apymssql.types import NoParams, datetime2



def test_format_query_no_params():
    result = format_query("SELECT 1", NoParams)
    assert result == b"SELECT 1"


def test_format_query_positional_params():
    result = format_query("SELECT * FROM users WHERE id = %s", (42,))
    assert result == b"SELECT * FROM users WHERE id = 42"


def test_format_query_named_params():
    result = format_query(
        "SELECT * FROM users WHERE name = %(name)s",
        {"name": "Alice"}
    )
    assert result == b"SELECT * FROM users WHERE name = N'Alice'"


def test_no_params():
    res = format_query(
        'SELECT * FROM employees')
    assert res == b'SELECT * FROM employees'


@pytest.mark.parametrize('val', (0, 13))
def test_single_int(val):
    res = format_query(
        'SELECT * FROM employees WHERE id = %s', (val, ))
    assert res == b'SELECT * FROM employees WHERE id = %d' % val


@pytest.mark.parametrize('val', (b'', b'John Doe'))
def test_single_bytes(val):
    res = format_query(
        'SELECT * FROM empl WHERE name = %s', (val, ))
    assert res == b"SELECT * FROM empl WHERE name = 0x" + val.hex().encode()


@pytest.mark.parametrize('val', ('', 'John Doe'))
def test_single_str(val):

    res = format_query(
        'SELECT * FROM empl WHERE name = %s', (val, ))
    assert res == b"SELECT * FROM empl WHERE name = N'%s'" % val.encode('utf-8')


@pytest.mark.parametrize('val', (None, 'John Doe'))
def test_single_null(val):

    res = format_query(
        'INSERT INTO empl VALUES (%s)', (val, ))
    v = b"NULL"
    if val is not None:
        v =b"N'%s'" % val.encode('utf-8')
    assert res == b"INSERT INTO empl VALUES (%s)" % v


def test_param_quote():
    res = format_query(
        'SELECT * FROM empl WHERE name = %s',
        b"John's Doe")
    assert res == b"SELECT * FROM empl WHERE name = 0x4a6f686e277320446f65"

    res = format_query(
        'SELECT * FROM empl WHERE name = %s',
        "John's Doe")
    assert res == b"SELECT * FROM empl WHERE name = N'John''s Doe'"


def test_unicode_params():
    res = format_query(
        'SELECT * FROM \u0394 WHERE name = %s',
        '\u03A8'
    )
    assert res == b"SELECT * FROM \xce\x94 WHERE name = N'\xce\xa8'"
    res = format_query(u"testing ascii (\u0105\u010D\u0119) 1=%d 'one'=%s", (1, 'str'))
    assert res == b"testing ascii (\xc4\x85\xc4\x8d\xc4\x99) 1=1 'one'=N'str'"


def test_single_param_with_d():
    res = format_query(
        'SELECT * FROM employees WHERE id = %d',
        13)
    assert res == b'SELECT * FROM employees WHERE id = 13'


def test_keyed_param_with_d():
    res = format_query(
        'SELECT * FROM employees WHERE id = %(emp_id)d',
        {'emp_id': 13})
    assert res == b'SELECT * FROM employees WHERE id = 13'

def test_keyed_tuple_param():
    res = format_query(
        'SELECT * FROM employees WHERE id IN %(emp_ids)d',
        {'emp_ids': (13, 31)})
    assert res == b'SELECT * FROM employees WHERE id IN (13,31)'
    res = format_query(
        'SELECT * FROM employees WHERE id IN %(emp_ids)d',
        {'emp_ids': (b'13', b'31')})
    assert res == b"SELECT * FROM employees WHERE id IN (0x3133,0x3331)"
    res = format_query(
        'SELECT * FROM employees WHERE id IN %(emp_ids)d',
        {'emp_ids': ('13', '31')})
    assert res == b"SELECT * FROM employees WHERE id IN (N'13',N'31')"


def test_percent_not_touched_with_no_params():
    sql = "SELECT COUNT(*) FROM employees WHERE name LIKE 'J%'"
    res = format_query(sql)
    assert res == sql.encode('utf8')


def test_tuple_with_in():
    res = format_query(
        'SELECT * FROM empl WHERE id IN %s',
        ((5, 6),))
    assert res == b"SELECT * FROM empl WHERE id IN (5,6)"

    res = format_query(
        'SELECT * FROM empl WHERE id IN %s',
        ((b'foo', b'bar'),))
    assert res == b"SELECT * FROM empl WHERE id IN (0x666f6f,0x626172)"

    res = format_query(
        'SELECT * FROM empl WHERE id IN %s',
        (('foo', 'bar'),))
    assert res == b"SELECT * FROM empl WHERE id IN (N'foo',N'bar')"

    # single item
    res = format_query(
        'SELECT * FROM empl WHERE id IN %s',
        ((b'foo',),))
    assert res == b"SELECT * FROM empl WHERE id IN (0x666f6f)"

    res = format_query(
        'SELECT * FROM empl WHERE id IN %s',
        (('foo',),))
    assert res == b"SELECT * FROM empl WHERE id IN (N'foo')"


def test_percent_in_param():
    res = format_query(
        'SELECT * FROM empl WHERE name LIKE %s',
        b'J%')
    assert res == b"SELECT * FROM empl WHERE name LIKE 0x4a25"

    res = format_query(
        'SELECT * FROM empl WHERE name LIKE %s',
        'J%')
    assert res == b"SELECT * FROM empl WHERE name LIKE N'J%'"


def test_single_dict_params():
    res = format_query(
        'SELECT * FROM cust WHERE salesrep = %(name)s',
        {'name': b'John Doe'})
    assert res == b"SELECT * FROM cust WHERE salesrep = 0x4a6f686e20446f65"

    res = format_query(
        'SELECT * FROM cust WHERE salesrep = %(name)s',
        {'name': 'John Doe'})
    assert res == b"SELECT * FROM cust WHERE salesrep = N'John Doe'"


def test_weird_key_names_dict_params():
    res = format_query(
        'SELECT * FROM cust WHERE salesrep = %(n %s ##ame)s',
        {'n %s ##ame': b'John Doe'})
    assert res == b"SELECT * FROM cust WHERE salesrep = 0x4a6f686e20446f65"

    res = format_query(
        'SELECT * FROM cust WHERE salesrep = %(n %s ##ame)s',
        {'n %s ##ame': 'John Doe'})
    assert res == b"SELECT * FROM cust WHERE salesrep = N'John Doe'"


def test_multi_dict_params():
    res = format_query(
        'SELECT * FROM empl '
        'WHERE (name = %(name)s AND city = %(city)s) '
        'OR supervisor = %(name)s',
        {'name': b'John Doe', 'city': b'Nowhere'})
    assert (res == b"SELECT * FROM empl "
                   b"WHERE (name = 0x4a6f686e20446f65 AND city = 0x4e6f7768657265) "
                   b"OR supervisor = 0x4a6f686e20446f65")

    res = format_query(
        'SELECT * FROM empl '
        'WHERE (name = %(name)s AND city = %(city)s) '
        'OR supervisor = %(name)s',
        {'name': 'John Doe', 'city': 'Nowhere'})
    assert (res == b"SELECT * FROM empl "
             b"WHERE (name = N'John Doe' AND city = N'Nowhere') "
             b"OR supervisor = N'John Doe'")


def test_single_and_tuple():
    res = format_query(
        'SELECT * FROM cust '
        'WHERE salesrep = %s AND id IN %s',
        (b'John Doe', (1, 2, 3)))
    assert (res == b"SELECT * FROM cust "
             b"WHERE salesrep = 0x4a6f686e20446f65 AND id IN (1,2,3)")

    res = format_query(
        'SELECT * FROM cust '
        'WHERE salesrep = %s AND id IN %s',
        ('John Doe', (1, 2, 3)))
    assert (res == b"SELECT * FROM cust "
             b"WHERE salesrep = N'John Doe' AND id IN (1,2,3)")


def test_bare_percent_position():
    res = format_query('select 5 % %s', 3)
    assert res == b"select 5 % 3"


def test_bare_percent_dict():
    res = format_query('select 5 % %(divisor)s', {'divisor': 3})
    assert res == b"select 5 % 3"


def test_missing_dict_param():
    expected_err = 'params dictionary did not contain value for placeholder'

    try:
        format_query(
            'SELECT * FROM cust WHERE salesrep = %(name)s',
            {'foobar': 'John Doe'})
        assert False, \
            'expected exception b/c dict did not contain replacement value'
    except ValueError as exc:
        if expected_err not in str(exc):
            raise


def test_too_many_params():
    try:
        format_query(
            'SELECT * FROM cust WHERE salesrep = %s and foo = %s',
            ('bar',))
        assert False, 'expected exception b/c too many params in sql'
    except ValueError as exc:
        if 'more placeholders in sql than params available' not in str(exc):
            raise


@pytest.mark.parametrize("value, text", [
    ("it's", "N'it''s'"),
    ("%s", "N'%s'"),
    (5, "5"),
    (-1.5, "-1.5"),
    (True, "1"),
    (None, "NULL"),
    (Decimal("-1.10"), "-1.10"),
    (datetime.datetime(2020, 1, 2, 3, 4, 5, 6789), "'2020-01-02T03:04:05.006'"),
    (datetime.datetime(2020, 1, 2, 3, 4, 5), "'2020-01-02T03:04:05'"),
    (datetime2(2020, 1, 2, 3, 4, 5, 6), "'2020-01-02T03:04:05.000006'"),
    (datetime.datetime(2020, 1, 2, 3, 4, 5, 6789, datetime.timezone.utc),
     "'2020-01-02T03:04:05.006'"),
    (datetime.datetime(2020, 1, 2, 3, 4, 5, 6, datetime.timezone(datetime.timedelta(hours=1))),
     "'2020-01-02T03:04:05.000006+01:00'"),
    (datetime.date(2020, 1, 2), "'2020-01-02'"),
    (datetime.time(3, 4), "'03:04:00'"),
    (b"\x00\xff", "0x00ff"),
    (uuid.UUID(int=5), "'00000000-0000-0000-0000-000000000005'"),
])
@pytest.mark.parametrize("kind", [tuple, list])
def test_short_way_gives_the_same_text(value, text, kind):
    expected = f"SELECT {text}, {text}".encode()
    assert format_query("SELECT %s, %s", kind([value, value])) == expected
    # A %% in the statement takes the general way
    assert format_query("SELECT %s, %s -- %%", kind([value, value])) == expected + b" -- %"


def test_subclass_takes_the_general_way():
    class Text(str):
        pass

    assert _format_simple("SELECT %s", ("a",)) == b"SELECT N'a'"
    assert _format_simple("SELECT %s", (Text("a"),)) is None
    assert format_query("SELECT %s", (Text("a"),)) == b"SELECT N'a'"


def test_long_statement_is_not_kept():
    sql = "SELECT %s -- " + "x" * 20000
    assert _format_simple(sql, (1,)) is None
    assert format_query(sql, (1,)) == sql.replace("%s", "1").encode()


@pytest.mark.parametrize("params", [(), (1,), (1, 2, 3)])
def test_wrong_number_of_params(params):
    with pytest.raises((TypeError, ValueError)):
        format_query("SELECT %s, %s", params)

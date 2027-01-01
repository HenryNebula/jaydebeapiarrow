
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal

import jaydebeapiarrow

try:
    from test._base import _THIS_DIR, IntegrationTestBase
except ImportError:
    from _base import _THIS_DIR, IntegrationTestBase


class PostgresTest(IntegrationTestBase, unittest.TestCase):

    def connect(self):

        import jpype

        host = os.environ.get("JY_PG_HOST", "localhost")
        port = os.environ.get("JY_PG_PORT", "15432")
        db_name = os.environ.get("JY_PG_DB", "test_db")
        user = os.environ.get("JY_PG_USER", "user")
        password = os.environ.get("JY_PG_PASSWORD", "password")

        driver, url, driver_args = (
            'org.postgresql.Driver',
            f'jdbc:postgresql://{host}:{port}/{db_name}',
            {'user': user, 'password': password}
        )

        try:
            db, conn = jaydebeapiarrow, self._quiet_connect(
                driver, url, driver_args)
        except jpype.JException:
            self.fail(
                "Can not connect with PostgreSQL. "
                "Please check if the instance is up and running.")
        else:
            return db, conn


    def setUpSql(self):
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'create_postgres.sql'))
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'insert.sql'))

    def _double_create_sql(self):
        return "CREATE TABLE DOUBLE_TEST (val DOUBLE PRECISION)"

    def test_timestamp_microsecond_precision(self):
        """PostgreSQL-specific: verify microsecond precision on both TIMESTAMP
        and TIMESTAMPTZ columns."""
        test_cases = [
            (2009, 9, 11, 10, 0, 0, 200000),
            (2009, 9, 11, 10, 0, 1, 90000),
            (2009, 9, 11, 10, 0, 2, 123456),
            (2009, 9, 11, 10, 0, 3, 0),
            (2009, 9, 11, 10, 0, 4, 999999),
        ]
        stmt = ("insert into ACCOUNT (ACCOUNT_ID, ACCOUNT_NO, BALANCE, "
                "ACCOUNT_ID_TZ) values (?, ?, ?, ?)")
        with self.conn.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            for idx, (y, mo, d, h, mi, s, us) in enumerate(test_cases):
                ts = self.dbapi.Timestamp(y, mo, d, h, mi, s, us)
                cursor.execute(stmt, (ts, 50 + idx, Decimal('1.0'), ts))
            cursor.execute(
                "select ACCOUNT_ID, ACCOUNT_ID_TZ from ACCOUNT "
                "where ACCOUNT_NO >= 50 order by ACCOUNT_NO")
            results = cursor.fetchall()
        for idx, (y, mo, d, h, mi, s, us) in enumerate(test_cases):
            expected = self._cast_datetime(
                f'{y}-{mo:02d}-{d:02d} {h:02d}:{mi:02d}:{s:02d}.{us:06d}',
                r'%Y-%m-%d %H:%M:%S.%f')
            self.assertEqual(results[idx][0], expected,
                             f"TIMESTAMP failed for microseconds={us}")
            # TIMESTAMPTZ should be timezone-aware (UTC)
            self.assertEqual(results[idx][1],
                             expected.replace(tzinfo=timezone.utc),
                             f"TIMESTAMPTZ failed for microseconds={us}")

    def test_binary_non_utf8_roundtrip(self):
        """PostgreSQL-specific: verify bytea columns preserve all 256 byte values
        and non-UTF-8 sequences through the Arrow path. Regression test for
        legacy issue baztian/jaydebeapi#147."""
        # Full 256-byte spectrum (every possible byte value)
        all_bytes = bytes(range(256))
        # Non-UTF-8 sequences that commonly get corrupted
        non_utf8_patterns = [
            bytes([0x80, 0x81, 0xff, 0xfe]),
            bytes([0xc0, 0x80]),  # overlong null
            bytes([0xff, 0xff, 0xff]),
            bytes([0x00, 0x00, 0x00, 0x00]),  # null bytes
        ]
        stmt = ("insert into ACCOUNT (ACCOUNT_ID, ACCOUNT_NO, BALANCE, "
                "STUFF) values (?, ?, ?, ?)")
        with self.conn.cursor() as cursor:
            # Test full 256-byte spectrum
            account_id = self.dbapi.Timestamp(2009, 9, 11, 14, 15, 22, 123450)
            cursor.execute(stmt, (account_id, 20, Decimal('13.1'),
                                  self.dbapi.Binary(all_bytes)))
            # Test individual non-UTF-8 patterns
            for idx, pattern in enumerate(non_utf8_patterns):
                aid = self.dbapi.Timestamp(2010, 1, 1, 0, 0, 0, idx)
                cursor.execute(stmt, (aid, 30 + idx, Decimal('1.0'),
                                      self.dbapi.Binary(pattern)))
            # Read back and verify
            cursor.execute(
                "select STUFF from ACCOUNT where ACCOUNT_NO = 20")
            result = cursor.fetchone()
            self.assertEqual(bytes(result[0]), all_bytes,
                             "Full 256-byte spectrum mismatch")
            for idx, pattern in enumerate(non_utf8_patterns):
                cursor.execute(
                    "select STUFF from ACCOUNT where ACCOUNT_NO = ?",
                    (30 + idx,))
                result = cursor.fetchone()
                self.assertEqual(bytes(result[0]), pattern,
                                 f"Pattern {idx} mismatch: {pattern!r}")

    def test_execute_timestamptz_roundtrip_non_utc_session(self):
        """Test TIMESTAMPTZ read/write with a non-UTC session timezone.

        Sets the session to Australia/Sydney (UTC+10 standard / UTC+11 DST),
        inserts a naive string via SQL (interpreted as Sydney local time by PG),
        then verifies our Arrow bridge correctly normalizes to UTC on read.
        """
        with self.conn.cursor() as cursor:
            # Use a timezone with DST to make this a real test
            cursor.execute("SET TIME ZONE 'Australia/Sydney'")
            # Insert via raw SQL — PG interprets this as Sydney time
            # January = AEDT (UTC+11), so 10:30 local = 23:30 previous day UTC
            cursor.execute(
                "INSERT INTO ACCOUNT (ACCOUNT_ID, ACCOUNT_NO, BALANCE, ACCOUNT_ID_TZ) "
                "VALUES ('2024-01-15 10:30:00', 30, 5.0, '2024-01-15 10:30:00')"
            )

            # Read back via Arrow bridge — should normalize to UTC
            cursor.execute("SELECT ACCOUNT_ID, ACCOUNT_ID_TZ FROM ACCOUNT WHERE ACCOUNT_NO = 30")
            result = cursor.fetchone()

        # ACCOUNT_ID (plain TIMESTAMP) is NOT affected by timezone — returns as-is
        self.assertEqual(result[0], datetime(2024, 1, 15, 10, 30, 0))
        self.assertIsNone(result[0].tzinfo)

        # ACCOUNT_ID_TZ (TIMESTAMPTZ) is normalized to UTC by the bridge
        # 10:30 AEDT (UTC+11) = 2024-01-14 23:30:00 UTC
        self.assertEqual(result[1], datetime(2024, 1, 14, 23, 30, 0, tzinfo=timezone.utc))
        self.assertIsNotNone(result[1].tzinfo)

    def test_unbounded_numeric_exact_scale(self):
        """Untyped NUMERIC (JDBC precision 0) must return the exact value.
        Previously these columns were mapped to DECIMAL(38, 17), silently
        rounding away fractional digits beyond 17 (issue #119 follow-up)."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT 0.123456789012345678901234567890::numeric")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], Decimal)
        self.assertEqual(
            result[0], Decimal("0.123456789012345678901234567890"))

    def test_json_column_read(self):
        """Verify JSON columns (JDBC OTHER) are readable as strings via ExplicitTypeMapper."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE test_json_type (id INT, data JSON)")
            try:
                cursor.execute(
                    "INSERT INTO test_json_type (id, data) VALUES (1, '{\"key\": \"value\"}')"
                )
                cursor.execute("SELECT data FROM test_json_type WHERE id = 1")
                result = cursor.fetchone()
                # Verify data is readable as a string
                self.assertIsInstance(result[0], str)
                self.assertIn("key", result[0])
                # Verify cursor.description reports STRING type code (OTHER → STRING)
                self.assertIs(cursor.description[0][1], jaydebeapiarrow.STRING)
            finally:
                cursor.execute("DROP TABLE test_json_type")

    def test_uuid_column_read(self):
        """Verify UUID columns (JDBC OTHER) are readable as strings via ExplicitTypeMapper."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE test_uuid_type (id INT, data UUID)")
            try:
                cursor.execute(
                    "INSERT INTO test_uuid_type (id, data) "
                    "VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')"
                )
                cursor.execute("SELECT data FROM test_uuid_type WHERE id = 1")
                result = cursor.fetchone()
                # Verify data is readable as a string
                self.assertIsInstance(result[0], str)
                self.assertEqual(result[0], "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
                # Verify cursor.description reports STRING type code (OTHER → STRING)
                self.assertIs(cursor.description[0][1], jaydebeapiarrow.STRING)
            finally:
                cursor.execute("DROP TABLE test_uuid_type")

    def test_xml_column_read(self):
        """Verify XML columns are readable as strings via ExplicitTypeMapper.
        Regression test for legacy issue baztian/jaydebeapi#223."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE test_xml_type (id INT, data XML)")
            try:
                cursor.execute(
                    "INSERT INTO test_xml_type (id, data) "
                    "VALUES (1, '<root><item>hello</item></root>')"
                )
                cursor.execute("SELECT data FROM test_xml_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsInstance(result[0], str)
                self.assertEqual(result[0], '<root><item>hello</item></root>')
            finally:
                cursor.execute("DROP TABLE test_xml_type")

    def test_other_type_columns_read_as_strings(self):
        """JDBC Types.OTHER columns with no native Arrow representation
        (inet, interval, geometric, range, tsvector, ...) must be mapped to
        VARCHAR and returned as strings, not fail with
        'Unmapped JDBC type: 1111' (UAT v2.2.0 finding F2)."""
        cases = [
            ("SELECT '192.168.1.5'::inet", "192.168.1.5"),
            ("SELECT interval '1 day 2:03:04'", "1 day 02:03:04"),
            ("SELECT point(1.5, 2.5)", "(1.5,2.5)"),
            ("SELECT '[1,10)'::int4range", "[1,10)"),
            ("SELECT to_tsvector('english', 'hello big world')",
             "'big':2 'hello':1 'world':3"),
        ]
        for sql, expected in cases:
            with self.subTest(sql=sql), self.conn.cursor() as cursor:
                cursor.execute(sql)
                result = cursor.fetchone()
                self.assertIsInstance(result[0], str)
                self.assertEqual(result[0], expected)
                # Verify cursor.description reports STRING type code
                # (OTHER → STRING)
                self.assertIs(cursor.description[0][1],
                              jaydebeapiarrow.STRING)
        # NULL in an OTHER column comes back as None
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT NULL::inet")
            self.assertIsNone(cursor.fetchone()[0])
        # void (e.g. pg_sleep) is reported as OTHER as well
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT pg_sleep(0)")
            self.assertIsInstance(cursor.fetchone()[0], str)

    def test_bit_columns_read_as_strings(self):
        """pgjdbc reports bit(n) as Types.BIT and cannot convert multi-bit
        strings to boolean (issue #151). Metadata cannot distinguish bit(1)
        from bit(n) (no precision reported), so every PG bit column returns
        its string form; PG booleans ("bool") are unaffected."""
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT B'10101'")
            self.assertEqual(cursor.fetchone()[0], '10101')
            cursor.execute("SELECT B'1'")
            self.assertEqual(cursor.fetchone()[0], '1')
            cursor.execute("SELECT true")
            self.assertIs(cursor.fetchone()[0], True)

    def test_timetz_read_as_string_with_offset(self):
        """PG timetz is reported as Types.TIME and the time path silently
        mangles the offset (issue #152); the driver rendering preserves it."""
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT '10:30:00+02'::timetz")
            self.assertEqual(cursor.fetchone()[0], '10:30:00+02')
            cursor.execute("SELECT NULL::timetz")
            self.assertIsNone(cursor.fetchone()[0])

    def test_structured_types_fail_with_named_column_error(self):
        """Columns with no flat representation must fail with an error naming
        the column and type, not Arrow's generic 'No consumer for Arrow
        type: Struct' / 'Unmapped JDBC type' (issue #153)."""
        cases = [("SELECT 'c'::refcursor", 'REF_CURSOR')]
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TYPE struct_test_type AS (r float8, i float8)")
            try:
                cases.append(
                    ("SELECT (1.0,2.0)::struct_test_type", 'STRUCT'))
                for sql, type_name in cases:
                    with self.subTest(sql=sql):
                        cursor.execute(sql)
                        with self.assertRaises(
                                jaydebeapiarrow.DatabaseError) as ctx:
                            cursor.fetchone()
                        message = str(ctx.exception)
                        self.assertIn(type_name, message)
                        self.assertIn('Cast the column to text', message)
            finally:
                cursor.execute("DROP TYPE struct_test_type")

    def test_array_column_read(self):
        """Verify ARRAY columns are readable as native Python lists via C Data Interface."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE test_array_type ("
                "  id INT, "
                "  int_vals INTEGER[], "
                "  str_vals TEXT[], "
                "  bool_vals BOOLEAN[], "
                "  float_vals DOUBLE PRECISION[])")
            try:
                cursor.execute(
                    "INSERT INTO test_array_type VALUES ("
                    "  1, "
                    "  ARRAY[1, 2, 3], "
                    "  ARRAY['foo', 'bar'], "
                    "  ARRAY[TRUE, FALSE], "
                    "  ARRAY[1.5, 2.5])")

                # Integer array
                cursor.execute("SELECT int_vals FROM test_array_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsInstance(result[0], list)
                self.assertEqual(result[0], [1, 2, 3])
                self.assertIs(cursor.description[0][1], jaydebeapiarrow.ARRAY)

                # Text array
                cursor.execute("SELECT str_vals FROM test_array_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsInstance(result[0], list)
                self.assertEqual(result[0], ["foo", "bar"])

                # Boolean array
                cursor.execute("SELECT bool_vals FROM test_array_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsInstance(result[0], list)
                self.assertEqual(result[0], [True, False])

                # Float array
                cursor.execute("SELECT float_vals FROM test_array_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsInstance(result[0], list)
                self.assertEqual(result[0], [1.5, 2.5])

                # Multiple array columns in one row
                cursor.execute("SELECT int_vals, str_vals FROM test_array_type WHERE id = 1")
                result = cursor.fetchone()
                self.assertEqual(result[0], [1, 2, 3])
                self.assertEqual(result[1], ["foo", "bar"])
            finally:
                cursor.execute("DROP TABLE test_array_type")

    def test_unbounded_numeric_arrow_mixed_scales(self):
        from decimal import Decimal

        import pyarrow as pa

        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT n FROM (VALUES (1, 12345::numeric), (2, NULL), "
                "(3, -0.123::numeric), (4, 0.0000001::numeric)) AS t(i,n) ORDER BY i")
            table = cursor.fetch_arrow_table()
        table.validate(full=True)
        self.assertEqual(table.column(0).type, pa.decimal256(12, 7))
        self.assertEqual(table.column(0).to_pylist(),
                         [Decimal(12345), None, Decimal("-0.123"), Decimal("1E-7")])

    def test_bulk_integer_arrays(self):
        sql = (
            "SELECT i, ARRAY[i, NULL, -i], CASE WHEN i % 7 = 0 THEN NULL "
            "WHEN i % 7 = 1 THEN ARRAY[]::bigint[] "
            "ELSE ARRAY[9007199254740992+i, NULL, -9007199254740992-i] END "
            "FROM generate_series(1, 10001) i ORDER BY i")
        expected = [
            (i, [i, None, -i], None if i % 7 == 0 else [] if i % 7 == 1
             else [2**53 + i, None, -(2**53) - i]) for i in range(1, 10002)
        ]
        with self.conn.cursor() as cursor:
            cursor.execute(sql)
            self.assertEqual(cursor.fetchall(), expected)
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
        table.validate(full=True)
        self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)

    def test_array_parameter_binding(self):
        """Python list parameters should be bindable as SQL ARRAYs."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE test_array_bind (id INT, data INTEGER[])")
            try:
                cursor.execute(
                    "INSERT INTO test_array_bind (id, data) VALUES (?, ?)",
                    (1, [10, 20, 30]))
                cursor.execute("SELECT data FROM test_array_bind WHERE id = 1")
                result = cursor.fetchone()
                self.assertEqual(result[0], [10, 20, 30])
            finally:
                cursor.execute("DROP TABLE test_array_bind")

    def test_execute_timestamptz_roundtrip_param_binding(self):
        """Test writing a TZ-aware datetime via parameter binding and reading back."""
        # Reset to UTC for a clean parameter-binding round-trip
        with self.conn.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            naive_id = datetime(2024, 6, 15, 10, 30, 0)
            tz_dt = datetime(2024, 6, 15, 10, 30, 0, tzinfo=timezone.utc)
            cursor.execute(
                "INSERT INTO ACCOUNT (ACCOUNT_ID, ACCOUNT_NO, BALANCE, ACCOUNT_ID_TZ) "
                "VALUES (?, ?, ?, ?)",
                (naive_id, 31, Decimal('5.0'), tz_dt)
            )
            cursor.execute("SELECT ACCOUNT_ID, ACCOUNT_ID_TZ FROM ACCOUNT WHERE ACCOUNT_NO = 31")
            result = cursor.fetchone()

        # ACCOUNT_ID (TIMESTAMP) should be naive
        self.assertEqual(result[0], datetime(2024, 6, 15, 10, 30, 0))
        self.assertIsNone(result[0].tzinfo)
        # ACCOUNT_ID_TZ (TIMESTAMPTZ) should be timezone-aware (UTC)
        self.assertEqual(result[1], datetime(2024, 6, 15, 10, 30, 0, tzinfo=timezone.utc))
        self.assertIsNotNone(result[1].tzinfo)

    def test_postgres_wire_formats(self):
        """Preserve values in both text and binary pgjdbc results."""
        import math

        sql = """
            SELECT ts, s::varchar, s::text, payload, d::float8
            FROM (VALUES
                ('0001-01-01'::timestamp, 'café 東京 🦋', decode('00ff', 'hex'), '-0'),
                ('1500-02-28 14:15:16.01', '', ''::bytea, '-Infinity'),
                (NULL, NULL, NULL, NULL),
                ('1969-12-31 23:59:59.999999', 'a ', decode('80', 'hex'), '5e-324'),
                ('2000-02-29 00:00:00.000001', 'tail', NULL, '1.7976931348623157e308')
            ) AS data(ts, s, payload, d)
        """
        expected = [
            (datetime(1, 1, 1), 'café 東京 🦋', 'café 東京 🦋', b'\x00\xff', -0.0),
            (datetime(1500, 2, 28, 14, 15, 16, 10000), '', '', b'', -float("inf")),
            (None, None, None, None, None),
            (datetime(1969, 12, 31, 23, 59, 59, 999999), 'a ', 'a ', b'\x80', 5e-324),
            (datetime(2000, 2, 29, 0, 0, 0, 1), 'tail', 'tail', None, 1.7976931348623157e308),
        ]
        for binary in (False, True):
            with self.subTest(binary=binary), self.conn.cursor() as cursor:
                self.conn.jconn.setPrepareThreshold(int(binary))
                self.conn.jconn.setForceBinary(binary)
                cursor.execute(sql)
                self.assertEqual(cursor._meta.getFormat(1), int(binary))
                rows = cursor.fetchall()
                self.assertEqual(rows, expected)
                self.assertEqual(math.copysign(1.0, rows[0][-1]), -1.0)

                cursor.execute("SELECT 'NaN'::float8, NULL::float8")
                nan, sql_null = cursor.fetchone()
                self.assertTrue(math.isnan(nan))
                self.assertIsNone(sql_null)

    def test_timestamps_outside_python_range(self):
        """BC and five-digit years fall outside the common four-digit ISO form."""
        import pyarrow as pa

        for binary in (False, True):
            with self.subTest(binary=binary), self.conn.cursor() as cursor:
                self.conn.jconn.setPrepareThreshold(int(binary))
                self.conn.jconn.setForceBinary(binary)
                cursor.execute(
                    "SELECT timestamp '0001-12-31 23:59:59.999999 BC', "
                    "timestamp '10000-01-01'")
                table = cursor.fetch_arrow_table()
                micros = [c.cast(pa.int64())[0].as_py() for c in table.columns]
                # One microsecond before Python's minimum datetime and one
                # microsecond after its maximum, relative to the Unix epoch.
                self.assertEqual(micros, [-62135596800000001, 253402300800000000])

    def test_double_bits_and_timestamp_fractions(self):
        import struct
        from datetime import timedelta

        # Cover widely varying exponents and fractional widths, including
        # negative epoch values. float8send exposes the stored bits.
        sql = """
            SELECT v, float8send(v),
                   timestamp '1960-02-29' + i * interval '1 day 0.000457 seconds',
                   CASE WHEN i % 31 = 0 THEN NULL ELSE i::text END
            FROM (
                SELECT i, sin(i) * power(10.0::float8, i % 601 - 300) AS v
                FROM generate_series(0, 4100) i
            ) t ORDER BY t.i
        """
        for binary in (False, True):
            with self.subTest(binary=binary), self.conn.cursor() as cursor:
                self.conn.jconn.setPrepareThreshold(int(binary))
                self.conn.jconn.setForceBinary(binary)
                cursor.execute("SET extra_float_digits = 3")
                cursor.execute(sql)
                self.assertEqual(cursor._meta.getFormat(1), int(binary))
                table = cursor.fetch_arrow_table()
                table.validate(full=True)
                self.assertEqual(table.num_rows, 4101)
                for i, row in enumerate(zip(*(c.to_pylist() for c in table.columns))):
                    value, bits, stamp, label = row
                    self.assertEqual(struct.pack(">d", value), bits)
                    self.assertEqual(stamp, datetime(1960, 2, 29)
                                     + timedelta(days=i, microseconds=457 * i))
                    self.assertEqual(label, str(i) if i % 31 else None)

    def test_timestamp_overflow_does_not_wrap(self):
        for binary in (False, True):
            self.conn.jconn.setPrepareThreshold(int(binary))
            self.conn.jconn.setForceBinary(binary)
            for value in ("infinity", "-infinity", "294276-12-31 12:58:47.999999"):
                with self.subTest(binary=binary, value=value), self.conn.cursor() as cursor:
                    cursor.execute(f"SELECT timestamp '{value}'")
                    with self.assertRaisesRegex(
                        jaydebeapiarrow.DatabaseError, "outside Arrow microsecond range"
                    ):
                        cursor.fetch_arrow_table()
                    cursor.execute("SELECT timestamp '1970-01-01'")
                    self.assertEqual(cursor.fetchone(), (datetime(1970, 1, 1),))

    def test_max_field_size_keeps_driver_truncation(self):
        from jaydebeapiarrow.lib.arrow_utils import (
            _next_record_batch,
            convert_jdbc_rs_to_arrow_iterator,
        )

        with self.conn.jconn.prepareStatement("SELECT 'a雪b'::text") as statement:
            statement.setMaxFieldSize(2)
            with statement.executeQuery() as rs:
                self.assertTrue(rs.next())
                expected = rs.getString(1)
            with statement.executeQuery() as rs, convert_jdbc_rs_to_arrow_iterator(rs) as it:
                batch = _next_record_batch(it)
                batch.validate(full=True)
                self.assertEqual(batch.column(0).to_pylist(), [expected])

    def test_export_memory_released_after_retained_batches(self):
        """The consumer owns vector buffers until their last Python reference dies."""
        import gc

        import jpype

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        gc.collect()
        before = allocator.getAllocatedMemory()
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT i, i::text FROM generate_series(1, 70000) i")
            batches = list(cursor.fetch_arrow_batches())
        self.assertGreater(len(batches), 1)
        self.assertEqual(batches[0].column(1)[0].as_py(), "1")
        self.assertEqual(batches[-1].column(1)[-1].as_py(), "70000")
        self.assertGreater(allocator.getAllocatedMemory(), before)
        del batches
        gc.collect()
        self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_bulk_fetchall_preserves_order_and_buffered_rows(self):
        sql = """
            SELECT i AS x, 9007199254740992::bigint + i AS x,
                   CASE WHEN i % 3 = 0 THEN NULL ELSE '雪'::text END,
                   timestamp '1969-12-31 23:59:59.999999'
            FROM generate_series(1, 65536) i ORDER BY i
        """
        expected = [
            (i, 9007199254740992 + i, '雪' if i % 3 else None,
             datetime(1969, 12, 31, 23, 59, 59, 999999))
            for i in range(1, 65537)
        ]
        with self.conn.cursor() as cursor:
            cursor.execute(sql)
            self.assertEqual(cursor.fetchall(), expected)
            self.assertIsNone(cursor._iter)
            self.assertEqual(cursor.fetchall(), [])
            cursor.execute(sql)
            self.assertEqual(cursor.fetchone(), expected[0])
            self.assertEqual(cursor.fetchmany(600), expected[1:601])
            self.assertEqual(cursor.fetchall(), expected[601:])
            self.assertIsNone(cursor._iter)

    def test_bulk_conversion_error_closes_iterator(self):
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT CASE WHEN i <= 1024 THEN timestamp '2020-01-01' "
                "ELSE timestamp '10000-01-01' END FROM generate_series(1, 35000) i")
            with self.assertRaises(OverflowError):
                cursor.fetchall()
            self.assertIsNone(cursor._iter)
            cursor.execute("SELECT 42")
            self.assertEqual(cursor.fetchall(), [(42,)])

    def test_bulk_outer_join_not_null_columns(self):
        # pgjdbc exposes source-column nullability even on an outer join.
        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TEMP TABLE rhs (id INT NOT NULL, f DOUBLE PRECISION NOT NULL, "
                "b BOOLEAN NOT NULL, s TEXT NOT NULL, d DECIMAL(10,2) NOT NULL, "
                "v BYTEA NOT NULL, ts TIMESTAMP NOT NULL)")
            cursor.execute(
                "INSERT INTO rhs SELECT i, 0, false, '', 0, decode('00ff', 'hex'), "
                "timestamp '1970-01-01' FROM generate_series(1,4100,2) i")
            query = ("SELECT r.* FROM generate_series(1,4100) i LEFT JOIN rhs r "
                     "ON i=r.id ORDER BY i")
            expected = [
                (i, 0.0, False, "", Decimal("0.00"), b"\x00\xff", datetime(1970, 1, 1))
                if i % 2 else (None,) * 7 for i in range(1, 4101)]
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), expected)
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertTrue(all(field.nullable for field in table.schema))
            self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)

    def test_time_keeps_milliseconds(self):
        from datetime import time

        with self.conn.cursor() as cursor:
            cursor.execute("SELECT time '12:34:56.789123'")
            self.assertEqual(cursor.fetchall(), [(time(12, 34, 56, 789000),)])

    def test_large_binary_after_small_values(self):
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT i, CASE WHEN i > 1024 THEN decode(repeat('61', 65536), 'hex') END "
                "FROM generate_series(1, 1200) i ORDER BY i")
            sizes = []
            ids = []
            for batch in cursor.fetch_arrow_batches():
                batch.validate(full=True)
                ids.extend(batch.column(0).to_pylist())
                sizes.append(batch.num_rows)
                if batch.num_rows and batch.column(0)[0].as_py() > 1024:
                    self.assertEqual(batch.column(1)[0].as_py(), b"a" * 65536)
        self.assertEqual(ids, list(range(1, 1201)))
        self.assertGreaterEqual(len(sizes), 3)
        self.assertLessEqual(sizes[1], 128)

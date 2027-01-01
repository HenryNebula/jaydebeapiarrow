
# Copyright 2015 Bastian Bowe
#
# This file is part of JayDeBeApi.
# JayDeBeApi is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# JayDeBeApi is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public
# License along with JayDeBeApi.  If not, see
# <http://www.gnu.org/licenses/>.

import threading
import unittest
from datetime import datetime
from decimal import Decimal
from functools import partial

import jaydebeapiarrow


class MockTest(unittest.TestCase):

    def setUp(self):
        self.conn = jaydebeapiarrow.connect('org.jaydebeapi.mockdriver.MockDriver',
                                       'jdbc:jaydebeapi://dummyurl')

    def tearDown(self):
        self.conn.close()

    # JDBC types not consumed by the Arrow data path via the mock driver:
    # ARRAY needs rs.getArray() which the mock does not stub (covered by the
    # HSQLDB/PostgreSQL array tests instead). Flat types without a native
    # Arrow representation are mapped to VARCHAR by the extension — see
    # test_string_fallback_types_round_trip below.
    _ARROW_UNSUPPORTED_TYPES = frozenset({'ARRAY'})

    def test_all_db_api_type_objects_have_valid_mapping(self):
        for db_api_type in jaydebeapiarrow.__dict__.values():
            if isinstance(db_api_type, jaydebeapiarrow.DBAPITypeObject):
                for jsql_type_name in db_api_type.values:
                    if jsql_type_name in self._ARROW_UNSUPPORTED_TYPES:
                        continue
                    self.conn.jconn.mockType(jsql_type_name)
                    with self.conn.cursor() as cursor:
                        cursor.execute("dummy stmt")
                        cursor.fetchone()

    # JDBC types with no native Arrow representation: the extension maps them
    # to VARCHAR so they are read as strings via getString()
    # (ExplicitTypeMapper string-fallback policy, UAT v2.2.0 finding F2).
    _STRING_FALLBACK_TYPES = frozenset({'OTHER', 'ROWID', 'NCLOB', 'SQLXML',
                                        'TIME_WITH_TIMEZONE', 'DATALINK'})

    def test_string_fallback_types_round_trip(self):
        for type_name in self._STRING_FALLBACK_TYPES:
            with self.subTest(type_name=type_name):
                self.conn.jconn.mockType(type_name)
                with self.conn.cursor() as cursor:
                    cursor.execute("dummy stmt")
                    result = cursor.fetchone()
                self.assertIsInstance(result[0], str)

    def test_fallback_decimal_non_numeric_text_returns_string(self):
        """NUMERIC string-fallback columns holding non-numeric text return
        str instead of raising decimal.InvalidOperation (issue #150)."""
        import jpype
        Types = jpype.java.sql.Types

        self.conn.jconn.mockMultiColumnResult(
            [Types.NUMERIC], ['{"x": 1}'])
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], '{"x": 1}')

        self.conn.jconn.mockMultiColumnResult(
            [Types.NUMERIC], ['1.50'])
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal('1.50'))

    def test_duplicate_column_names_are_preserved(self):
        """Result sets with duplicate column names keep every column and
        value in the row path (UAT duplicate-column finding)."""
        import jpype
        Types = jpype.java.sql.Types

        self.conn.jconn.mockMultiColumnResultNamed(
            [Types.INTEGER, Types.INTEGER, Types.VARCHAR],
            [1, 2, 'x'],
            ['val', 'val', 'other'])
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            self.assertEqual(cursor.fetchone(), (1, 2, 'x'))
            self.assertEqual([d[0] for d in cursor.description],
                             ['val', 'val', 'other'])

    def test_vendor_specific_type_codes_map_to_string(self):
        """Vendor-specific JDBC codes (no JDBCType constant) map to VARCHAR
        via getString() unless the type name matches a better representation
        (issue #149)."""
        cases = [
            (-103, 'INTERVALYM', '+01-00', str),            # Oracle INTERVAL YEAR TO MONTH
            (-104, 'INTERVALDS', '+000000001 01:00:00', str),  # Oracle INTERVAL DAY TO SECOND
            (-155, 'datetimeoffset', '2024-01-15 10:30:00 +02:00', str),  # SQL Server
            (-156, 'sql_variant', '123', str),              # SQL Server
            (2016, 'JSON', '{"a":1}', str),                 # Oracle 23c native JSON
            (-13, None, 'some/dir/file', str),              # Oracle BFILE (null type name)
            (100, 'BINARY_FLOAT', '1.5', float),            # name-matched to DOUBLE
        ]
        for code, type_name, value, expected_type in cases:
            with self.subTest(code=code):
                self.conn.jconn.mockTypeWithCode(code, type_name, value)
                with self.conn.cursor() as cursor:
                    cursor.execute("dummy stmt")
                    result = cursor.fetchone()
                self.assertIsInstance(result[0], expected_type)

    def test_vendor_timestamp_zones(self):
        import contextlib

        import pyarrow as pa

        for suffix, zone in [("WITHOUT TIME ZONE", None), ("WITH TIME ZONE", "UTC"),
                             ("WITH LOCAL TIME ZONE", "UTC"), ("", None)]:
            with self.subTest(suffix=suffix):
                self.conn.jconn.mockTypeWithCode(-101, f"TIMESTAMP(6) {suffix}", None)
                with self.conn.cursor() as cursor:
                    cursor.execute("dummy stmt")
                    with contextlib.closing(cursor.fetch_arrow_batches()) as batches:
                        self.assertEqual(next(batches).schema.types, [pa.timestamp("us", tz=zone)])

    def test_vendor_metadata_across_batch_boundaries(self):
        """Keep vendor-specific fallbacks and exact types on bulk conversion."""
        import jpype

        types = jpype.java.sql.Types
        cases = [
            (-103, "INTERVALYM", "+01-00", "+01-00"),
            (-155, "datetimeoffset", "2024-01-15 10:30:00 +02:00",
             "2024-01-15 10:30:00 +02:00"),
            (-13, None, "some/dir/file", "some/dir/file"),
            (types.NUMERIC, "NUMBER", "9007199254740993.010", Decimal("9007199254740993.010")),
            (types.OTHER, "JSON", '{"x":1}', '{"x":1}'),
            # A non-PostgreSQL BIT column with name "bit" stays boolean.
            (types.BIT, "bit", "0", False),
        ]
        for code, name, raw, expected in cases:
            with self.subTest(code=code):
                self.conn.jconn.mockTypeWithCode(code, name, raw)
                with self.conn.cursor() as cursor:
                    cursor.execute("dummy stmt")
                    rows = cursor.fetchmany(1100)
                self.assertEqual(rows, [(expected,)] * 1100)
                self.assertIs(type(rows[-1][0]), type(expected))

    # Structured JDBC types: no flat representation; must fail fast with the
    # column and type named (#153), not with Arrow's generic errors.
    _STRUCTURED_TYPES = ('STRUCT', 'JAVA_OBJECT', 'DISTINCT', 'REF', 'REF_CURSOR')

    def test_structured_types_fail_with_named_column_error(self):
        for type_name in self._STRUCTURED_TYPES:
            with self.subTest(type_name=type_name):
                self.conn.jconn.mockType(type_name)
                with self.conn.cursor() as cursor:
                    cursor.execute("dummy stmt")
                    with self.assertRaises(
                            jaydebeapiarrow.DatabaseError) as ctx:
                        cursor.fetchone()
                message = str(ctx.exception)
                self.assertIn(type_name, message)
                self.assertIn('DummyColumn', message)
                self.assertIn('Cast the column to text', message)

    def test_ancient_date_mapped(self):
        date = datetime(year=70, month=1, day=1).date()
        self.conn.jconn.mockDateResult(date.year, date.month, date.day)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], date)

    def test_decimal_scale_zero(self):
        self.conn.jconn.mockBigDecimalResult(12345, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345"))

    def test_decimal_places(self):
        self.conn.jconn.mockBigDecimalResult(12345, 1)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("1234.5"))

    def test_double_decimal(self):
        self.conn.jconn.mockDoubleDecimalResult(1234.5)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("1234.5"))

    def test_bigint_type_returns_int(self):
        """Verify JDBC BIGINT columns return Python int, not raw java.lang.Long.
        Regression test for legacy baztian/jaydebeapi#63."""
        self.conn.jconn.mockBigIntResult(377518399)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], int)
        self.assertEqual(result[0], 377518399)

    def test_bigint_edge_values(self):
        """Verify BIGINT edge cases: zero, negative, min, max long values."""
        for val in [0, -1, 9223372036854775807, -9223372036854775808]:
            self.conn.jconn.mockBigIntResult(val)
            with self.conn.cursor() as cursor:
                cursor.execute("dummy stmt")
                result = cursor.fetchone()
            self.assertIsInstance(result[0], int)
            self.assertEqual(result[0], val)

    def test_double_type_returns_float(self):
        """Verify JDBC DOUBLE columns return Python float, not raw java.lang.Double.
        Regression test for legacy baztian/jaydebeapi#243."""
        self.conn.jconn.mockDoubleResult(3.14)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], float)
        self.assertAlmostEqual(result[0], 3.14)

    def test_double_edge_values(self):
        """Verify DOUBLE edge cases: zero, negative, very large, very small."""
        for val in [0.0, -1.5, 1.7976931348623157e+308, 4.9e-324]:
            self.conn.jconn.mockDoubleResult(val)
            with self.conn.cursor() as cursor:
                cursor.execute("dummy stmt")
                result = cursor.fetchone()
            self.assertIsInstance(result[0], float)
            self.assertEqual(result[0], val)

    def test_decimal_null_value(self):
        """SQL NULL in a DECIMAL column should return None, not crash or return 0."""
        self.conn.jconn.mockNullDecimalResult(10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsNone(result[0])

    def test_decimal_high_precision_overflow(self):
        """BigDecimal with scale > vector scale is safely rounded with HALF_UP
        when the data exceeds the vector's configured scale."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123456789012345678.12345678901234567890")
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 38, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123456789012345678.12"))

    def test_decimal_true_precision_overflow_has_actionable_error(self):
        """Values that cannot fit Arrow DECIMAL precision should fail loudly
        instead of being returned as NULL."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123456789012345678901234567890123456789")
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 38, 0)

        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            with self.assertRaises(Exception) as cm:
                cursor.fetchone()

        message = str(cm.exception)
        self.assertIn("Could not convert DECIMAL/NUMERIC value", message)
        self.assertIn("Arrow DECIMAL(38, 0)", message)
        self.assertIn("Cast the column in SQL", message)
        self.assertIn("CAST(column AS DECIMAL(38, 0))", message)
        self.assertIn("cast it to VARCHAR", message)

    def test_decimal_cast_shaped_value_can_be_consumed(self):
        """After SQL casts constrain precision and scale to an Arrow-compatible
        shape, values should be consumed as Decimal."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123456789012345678901234567890123456.79")
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 38, 2)

        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()

        self.assertEqual(result[0], Decimal("123456789012345678901234567890123456.79"))

    def test_decimal_precision_above_38_uses_decimal256(self):
        """DECIMAL/NUMERIC precision in the 39-76 range must not crash with
        'Decimal size greater than 16 bytes' — upstream arrow-jdbc maps these
        columns to decimal256, and so must we (issue #119)."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("12345678901234567890.123456789012345678901234567890")
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 50, 30)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(
            result[0], Decimal("12345678901234567890.123456789012345678901234567890"))

    def test_fetch_arrow_table_decimal256_native(self):
        """Declared 39-76 digit decimals flow as decimal256 through
        fetch_arrow_table (issue #125: pyarrow's JVM bridge mapped every
        Decimal to decimal128 and raised on precision > 38)."""
        import jpype
        import pyarrow as pa
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("12345678901234567890.123456789012345678901234567890")
        self.conn.jconn.mockSingleRowDecimalResult(value, 50, 30)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            table = cursor.fetch_arrow_table()
        self.assertTrue(pa.types.is_decimal256(table.schema.field(0).type))
        self.assertEqual(
            table.column(0).to_pylist(),
            [Decimal("12345678901234567890.123456789012345678901234567890")])

    def test_fetch_arrow_batches_decimal256_native(self):
        """fetch_arrow_batches carries decimal256 natively too (issue #125)."""
        import jpype
        import pyarrow as pa
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("12345678901234567890.123456789012345678901234567890")
        self.conn.jconn.mockSingleRowDecimalResult(value, 50, 30)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            batch = next(cursor.fetch_arrow_batches())
        self.assertTrue(pa.types.is_decimal256(batch.schema.field(0).type))
        self.assertEqual(
            batch.column(0).to_pylist(),
            [Decimal("12345678901234567890.123456789012345678901234567890")])

    def test_numeric_1000_scale_64_small_value_round_trips(self):
        """Issue #119: NUMERIC(1000, 64) columns crashed with
        UnsupportedOperationException 'Decimal size greater than 16 bytes'.
        Small values fit decimal256, so they should round-trip exactly."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123.4567")
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 1000, 64)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123.4567"))

    def test_numeric_precision_beyond_decimal256_returns_exact_decimal(self):
        """Columns declared beyond decimal256's 76-digit capacity (e.g.
        NUMERIC(1000, 0)) are transferred as strings and rebuilt into exact
        Decimals on the Python side (issue #119)."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("1" + "0" * 79)  # 80 digits, scale 0
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 1000, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()

        self.assertIsInstance(result[0], Decimal)
        self.assertEqual(result[0], Decimal("1" + "0" * 79))

    def test_unbounded_decimal_returns_exact_decimal(self):
        """Drivers reporting no precision (JDBC precision 0, e.g. Postgres
        untyped NUMERIC) must round-trip exactly instead of being rounded to
        the old DECIMAL(38, 17) default scale."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("0.123456789012345678901234567890")  # 30 fractional digits
        self.conn.jconn.mockHighPrecisionDecimalResult(value, 0, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()

        self.assertIsInstance(result[0], Decimal)
        self.assertEqual(result[0], Decimal("0.123456789012345678901234567890"))

    def test_unbounded_decimal_null_value(self):
        """SQL NULL in an unbounded (precision 0) decimal column takes the
        string path and must return None, not crash or become 0."""
        self.conn.jconn.mockNullDecimalResult(0, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsNone(result[0])

    # -- Arrow-native paths for fallback decimals --

    def test_fetch_arrow_batches_labels_fallback_decimal(self):
        """Fallback decimal columns stream as utf8 carrying jdbc_* field
        metadata so consumers can recover the intended type."""
        import jpype
        import pyarrow as pa
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockSingleRowDecimalResult(
            BigDecimal("123.4567"), 1000, 64)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            batch = next(cursor.fetch_arrow_batches())
        field = batch.schema.field(0)
        self.assertTrue(pa.types.is_string(field.type))
        self.assertEqual(field.metadata.get(b"jdbc_type"), b"DECIMAL")
        self.assertEqual(field.metadata.get(b"jdbc_precision"), b"1000")
        self.assertEqual(field.metadata.get(b"jdbc_scale"), b"64")

    def test_fetch_arrow_table_casts_fallback_decimal_to_decimal256(self):
        """Materialized tables cast fallback decimals back to decimal256
        when the data fits, with the jdbc provenance preserved."""
        import jpype
        import pyarrow as pa
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockSingleRowDecimalResult(
            BigDecimal("123.4567"), 1000, 64)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            table = cursor.fetch_arrow_table()
        field = table.schema.field(0)
        self.assertTrue(pa.types.is_decimal256(field.type))
        self.assertEqual(field.metadata.get(b"jdbc_precision"), b"1000")
        self.assertEqual(table.column(0).to_pylist()[0], Decimal("123.4567"))

    def test_common_scale_reserves_integer_and_fraction(self):
        from jaydebeapiarrow import _infer_decimal_widths

        cases = [
            (["12345", None, "0.123"], (8, 3)),
            (["1E+7", "-123.45", "1E-7"], (15, 7)),
            (["-0." + "9" * 76, None], (76, 76)),
        ]
        for values, expected in cases:
            self.assertEqual(_infer_decimal_widths(values, common_scale=True), expected)

    def test_fetch_arrow_table_keeps_utf8_beyond_decimal256(self):
        """Values exceeding decimal256 stay utf8 in the table (with jdbc
        metadata) — no Arrow decimal type can represent them."""
        import jpype
        import pyarrow as pa
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockSingleRowDecimalResult(
            BigDecimal("1" + "0" * 79), 1000, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            table = cursor.fetch_arrow_table()
        field = table.schema.field(0)
        self.assertTrue(pa.types.is_string(field.type))
        self.assertIsNotNone(field.metadata)
        self.assertEqual(table.column(0).to_pylist()[0], "1" + "0" * 79)

    def test_fetch_df_returns_decimal_objects(self):
        """fetch_df gives object[Decimal] for fallback decimal columns,
        including values beyond decimal256."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        try:
            import pandas  # noqa: F401
        except ImportError:
            self.skipTest("pandas not installed")
        self.conn.jconn.mockSingleRowDecimalResult(
            BigDecimal("1" + "0" * 79), 1000, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            df = cursor.fetch_df()
        self.assertIsInstance(df.iloc[0, 0], Decimal)
        self.assertEqual(df.iloc[0, 0], Decimal("1" + "0" * 79))

    def test_decimal_integer_from_getObject(self):
        """Drivers like Oracle return BigDecimal with scale 0 for integer-like
        NUMERIC columns (e.g., NUMBER(10)). The vector now preserves the
        metadata's scale instead of inflating it, so the value round-trips
        without precision overflow."""
        self.conn.jconn.mockIntegerDecimalResult(42, 10, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("42"))

    def test_unusual_numeric_scales_preserve_values(self):
        import jpype

        decimal = jpype.JClass("java.math.BigDecimal")
        for text, precision, scale in [("0.01234", 4, 5), ("123400", 4, -2)]:
            with self.subTest(scale=scale), self.conn.cursor() as cursor:
                self.conn.jconn.mockSingleRowDecimalResult(decimal(text), precision, scale)
                cursor.execute("dummy stmt")
                self.assertEqual(cursor.fetchall(), [(Decimal(text),)])

    def test_numeric_type_mapping(self):
        """Types.NUMERIC should follow the same DECIMAL code path in
        ExplicitTypeMapper and DecimalConsumer."""
        import jpype
        self.conn.jconn.mockNumericTypeResult(
            jpype.JClass("java.math.BigDecimal")("99.99"), 10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("99.99"))

    # -- DECIMAL precision / scale combos --

    def test_decimal_scale_two(self):
        """DECIMAL(10, 2) — common financial precision."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("12345.67"), 10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345.67"))

    def test_decimal_scale_four(self):
        """DECIMAL(15, 4) — higher fractional precision."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("12345.6789"), 15, 4)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345.6789"))

    def test_decimal_scale_eight(self):
        """DECIMAL(18, 8) — many fractional digits."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("0.00000001"), 18, 8)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("0.00000001"))

    def test_decimal_precision_equals_scale(self):
        """DECIMAL(4, 4) — precision equals scale, only fractional digits."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("0.1234"), 4, 4)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("0.1234"))

    def test_decimal_small_precision(self):
        """DECIMAL(5, 2) — tight precision budget."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("123.45"), 5, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123.45"))

    def test_decimal_large_precision_small_scale(self):
        """DECIMAL(30, 2) — wide integer part, minimal fraction."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("12345678901234567890123456.12"), 30, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345678901234567890123456.12"))

    def test_decimal_negative_value(self):
        """DECIMAL(10, 2) — negative value round-trip."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("-99.99"), 10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("-99.99"))

    def test_decimal_scale_zero_high_precision(self):
        """DECIMAL(18, 0) — large integer stored as decimal."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("123456789012345678"), 18, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123456789012345678"))

    def test_decimal_max_arrow_scale(self):
        """DECIMAL(38, 17) — max scale Arrow supports, value uses all digits."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("12345678901234567.12345678901234567"), 38, 17)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345678901234567.12345678901234567"))

    def test_decimal_scale_one(self):
        """DECIMAL(10, 1) — single fractional digit."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("1.0"), 10, 1)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("1.0"))

    def test_decimal_very_small_negative(self):
        """DECIMAL(10, 6) — very small negative value."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockHighPrecisionDecimalResult(
            BigDecimal("-0.000001"), 10, 6)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("-0.000001"))

    # -- NUMERIC precision / scale combos --

    def test_numeric_scale_zero(self):
        """NUMERIC(10, 0) — integer-like NUMERIC."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("12345"), 10, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345"))

    def test_numeric_scale_two(self):
        """NUMERIC(10, 2) — standard monetary NUMERIC."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("99.99"), 10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("99.99"))

    def test_numeric_scale_four(self):
        """NUMERIC(15, 4) — higher fractional precision."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("12345.6789"), 15, 4)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345.6789"))

    def test_numeric_scale_eight(self):
        """NUMERIC(18, 8) — many fractional digits."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("0.00000001"), 18, 8)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("0.00000001"))

    def test_numeric_precision_equals_scale(self):
        """NUMERIC(4, 4) — only fractional digits."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("0.1234"), 4, 4)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("0.1234"))

    def test_numeric_negative_value(self):
        """NUMERIC(10, 2) — negative value."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("-99.99"), 10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("-99.99"))

    def test_numeric_null_value(self):
        """SQL NULL in a NUMERIC column should return None."""
        self.conn.jconn.mockNullNumericResult(10, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsNone(result[0])

    def test_numeric_integer_from_getObject(self):
        """NUMERIC(10, 0) with integer-like BigDecimal (e.g. PostgreSQL NUMERIC)."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("42"), 10, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("42"))

    def test_numeric_high_precision_overflow(self):
        """NUMERIC BigDecimal with scale > vector scale is safely rounded."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123456789012345678.12345678901234567890")
        self.conn.jconn.mockNumericTypeResult(value, 38, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123456789012345678.12"))

    def test_numeric_true_precision_overflow_has_actionable_error(self):
        """NUMERIC values exceeding Arrow DECIMAL(38, 0) should fail with actionable error."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        value = BigDecimal("123456789012345678901234567890123456789")
        self.conn.jconn.mockNumericTypeResult(value, 38, 0)

        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            with self.assertRaises(Exception) as cm:
                cursor.fetchone()

        message = str(cm.exception)
        self.assertIn("Could not convert DECIMAL/NUMERIC value", message)
        self.assertIn("Arrow DECIMAL(38, 0)", message)
        self.assertIn("Cast the column in SQL", message)

    def test_numeric_large_precision_small_scale(self):
        """NUMERIC(30, 2) — wide integer part, minimal fraction."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("12345678901234567890123456.12"), 30, 2)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345678901234567890123456.12"))

    def test_numeric_max_arrow_scale(self):
        """NUMERIC(38, 17) — max scale Arrow supports."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("12345678901234567.12345678901234567"), 38, 17)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("12345678901234567.12345678901234567"))

    def test_numeric_scale_one(self):
        """NUMERIC(10, 1) — single fractional digit."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("1.0"), 10, 1)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("1.0"))

    def test_numeric_very_small_negative(self):
        """NUMERIC(10, 6) — very small negative value."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        self.conn.jconn.mockNumericTypeResult(
            BigDecimal("-0.000001"), 10, 6)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("-0.000001"))

    def test_sql_exception_on_execute(self):
        self.conn.jconn.mockExceptionOnExecute("java.sql.SQLException", "expected")
        with self.conn.cursor() as cursor:
            try:
                cursor.execute("dummy stmt")
                self.fail("expected exception")
            except jaydebeapiarrow.DatabaseError as e:
                self.assertEqual(str(e), "java.sql.SQLException: expected")

    def test_runtime_exception_on_execute(self):
        self.conn.jconn.mockExceptionOnExecute("java.lang.RuntimeException", "expected")
        with self.conn.cursor() as cursor:
            try:
                cursor.execute("dummy stmt")
                self.fail("expected exception")
            except jaydebeapiarrow.InterfaceError as e:
                self.assertIn("RuntimeException: expected", str(e))

    def test_non_java_exception_reraised_verbatim_by_handler(self):
        """A non-Java exception reaching the bare-except funnel (a Python
        AttributeError/TypeError, or Ctrl-C as KeyboardInterrupt) must be
        re-raised unchanged. It used to be masked by the message builder's
        own AttributeError on getClass(), hiding the real failure."""
        handler = jaydebeapiarrow._handle_sql_exception_jpype
        with self.assertRaises(AttributeError) as ctx:
            try:
                raise AttributeError('original failure')
            except BaseException:
                handler()
        self.assertEqual(str(ctx.exception), 'original failure')
        with self.assertRaises(KeyboardInterrupt):
            try:
                raise KeyboardInterrupt()
            except BaseException:
                handler()

    def test_runtime_exception_on_execute_includes_cause_chain(self):
        """RuntimeException with a nested cause should include the cause message."""
        self.conn.jconn.mockExceptionOnExecuteWithCause(
            "java.lang.RuntimeException",
            "outer error",
            "java.io.IOException",
            "Connection reset by peer")
        with self.conn.cursor() as cursor:
            try:
                cursor.execute("dummy stmt")
                self.fail("expected exception")
            except jaydebeapiarrow.InterfaceError as e:
                msg = str(e)
                self.assertIn("RuntimeException: outer error", msg)
                self.assertIn("Connection reset by peer", msg)

    def test_runtime_exception_on_execute_no_duplicate_classname(self):
        """Error message should not contain duplicated Java class names."""
        self.conn.jconn.mockExceptionOnExecute("java.lang.RuntimeException", "expected")
        with self.conn.cursor() as cursor:
            try:
                cursor.execute("dummy stmt")
                self.fail("expected exception")
            except jaydebeapiarrow.InterfaceError as e:
                msg = str(e)
                self.assertNotIn("java.lang.java.lang", msg)

    def test_sql_exception_on_commit(self):
        self.conn.jconn.mockExceptionOnCommit("java.sql.SQLException", "expected")
        try:
            self.conn.commit()
            self.fail("expected exception")
        except jaydebeapiarrow.DatabaseError as e:
            self.assertEqual(str(e), "java.sql.SQLException: expected")

    def test_runtime_exception_on_commit(self):
        self.conn.jconn.mockExceptionOnCommit("java.lang.RuntimeException", "expected")
        try:
            self.conn.commit()
            self.fail("expected exception")
        except jaydebeapiarrow.InterfaceError as e:
            self.assertIn("RuntimeException: expected", str(e))

    def test_sql_exception_on_rollback(self):
        self.conn.jconn.mockExceptionOnRollback("java.sql.SQLException", "expected")
        try:
            self.conn.rollback()
            self.fail("expected exception")
        except jaydebeapiarrow.DatabaseError as e:
            self.assertEqual(str(e), "java.sql.SQLException: expected")

    def test_runtime_exception_on_rollback(self):
        self.conn.jconn.mockExceptionOnRollback("java.lang.RuntimeException", "expected")
        try:
            self.conn.rollback()
            self.fail("expected exception")
        except jaydebeapiarrow.InterfaceError as e:
            self.assertIn("RuntimeException: expected", str(e))

    def test_cursor_with_statement(self):
        self.conn.jconn.mockType("INTEGER")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            self.assertIsNotNone(cursor._connection)
        self.assertIsNone(cursor._connection)

    def test_connection_with_statement(self):
        with jaydebeapiarrow.connect('org.jaydebeapi.mockdriver.MockDriver',
                                       'jdbc:jaydebeapi://dummyurl') as conn:
            self.assertEqual(conn._closed, False)
        self.assertEqual(conn._closed, True)

    # --- _to_java() parameter binding tests ---

    def test_to_java_none(self):
        """None should use setNull() instead of setObject() for driver
        compatibility (e.g. Teradata rejects setObject(i, null))."""
        import jpype
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (None,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 0, "setObject should not be called for None")
        null_captured = self.conn.jconn.getCapturedSetNullArgs()
        self.assertEqual(len(null_captured), 1)
        self.assertEqual(null_captured[0][0], 1)  # parameter index (1-based)
        self.assertEqual(null_captured[0][1], jpype.java.sql.Types.NULL)

    def test_to_java_none_mixed_params(self):
        """None among non-None params should use setNull() for the None slots."""
        import jpype
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (42, None, "hello", None))
        obj_captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(obj_captured), 2)
        self.assertEqual(obj_captured[0][0], 1)
        self.assertEqual(obj_captured[0][1], 42)
        self.assertEqual(obj_captured[1][0], 3)
        self.assertEqual(obj_captured[1][1], "hello")
        null_captured = self.conn.jconn.getCapturedSetNullArgs()
        self.assertEqual(len(null_captured), 2)
        self.assertEqual(null_captured[0][0], 2)
        self.assertEqual(null_captured[0][1], jpype.java.sql.Types.NULL)
        self.assertEqual(null_captured[1][0], 4)
        self.assertEqual(null_captured[1][1], jpype.java.sql.Types.NULL)

    def test_to_java_bool(self):
        """bool should pass through unchanged."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (True,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], True)

    def test_to_java_bytes(self):
        """bytes should convert to Java byte[] array."""
        import jpype
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (b'\x00\x01\x02',))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], jpype.JArray(jpype.JByte))

    def test_to_java_bytearray(self):
        """bytearray should convert to Java byte[] array."""
        import jpype
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (bytearray(b'\x03\x04\x05'),))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], jpype.JArray(jpype.JByte))

    def test_to_java_datetime(self):
        """datetime should convert to java.sql.Timestamp."""
        import jpype
        Timestamp = jpype.JClass("java.sql.Timestamp")
        dt = datetime(2024, 6, 15, 10, 30, 45)
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (dt,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], Timestamp)

    def test_to_java_datetime_preserves_microseconds(self):
        """datetime with microseconds should preserve fractional seconds in Timestamp."""
        import jpype
        Timestamp = jpype.JClass("java.sql.Timestamp")
        dt = datetime(2024, 6, 15, 10, 30, 45, 123456)
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (dt,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], Timestamp)
        ts = captured[0][1]
        self.assertEqual(ts.getNanos(), 123456000)

    def test_to_java_datetime_mixed_params(self):
        """datetime alongside other types should all convert correctly."""
        import jpype
        Timestamp = jpype.JClass("java.sql.Timestamp")
        dt = datetime(2024, 1, 2, 3, 4, 5, 500000)
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (42, "hello", dt, None))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        # None uses setNull() (not setObject), so only 3 captures
        self.assertEqual(len(captured), 3)
        self.assertEqual(captured[0][1], 42)
        self.assertEqual(captured[1][1], "hello")
        self.assertIsInstance(captured[2][1], Timestamp)
        self.assertEqual(captured[2][1].getNanos(), 500000000)

    def test_to_java_date(self):
        """date should convert to java.sql.Date."""
        import jpype
        Date = jpype.JClass("java.sql.Date")
        d = datetime(2024, 6, 15).date()
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (d,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], Date)

    def test_to_java_time(self):
        """time should convert to java.sql.Time."""
        import jpype
        Time = jpype.JClass("java.sql.Time")
        t = datetime(2024, 6, 15, 10, 30, 45).time()
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (t,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], Time)

    def test_to_java_time_with_microseconds(self):
        """time with microseconds should convert to java.sql.Time without error."""
        import jpype
        Time = jpype.JClass("java.sql.Time")
        t = datetime(2024, 6, 15, 10, 30, 45, 999999).time()
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (t,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], Time)

    def test_to_java_decimal(self):
        """Decimal should convert to java.math.BigDecimal."""
        import jpype
        BigDecimal = jpype.JClass("java.math.BigDecimal")
        d = Decimal("123.456")
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (d,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertIsInstance(captured[0][1], BigDecimal)
        self.assertEqual(str(captured[0][1]), "123.456")

    def test_to_java_int_passthrough(self):
        """int should pass through unchanged."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (42,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], 42)

    def test_to_java_float_passthrough(self):
        """float should pass through unchanged."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (3.14,))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], 3.14)

    def test_to_java_str_passthrough(self):
        """str should pass through unchanged."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", ("hello",))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], "hello")

    def test_to_java_int_list_binds_as_array(self):
        """Integer list should be converted to Java int[] and bound via setObject."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", ([1, 2, 3],))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][0], 1)  # parameter index (1-based)
        import jpype
        self.assertIsInstance(captured[0][1], jpype.JArray)

    def test_to_java_string_list_binds_as_array(self):
        """String list should be converted to Java String[] and bound via setObject."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", (["foo", "bar"],))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        import jpype
        self.assertIsInstance(captured[0][1], jpype.JArray)

    def test_to_java_empty_list_binds_as_array(self):
        """Empty list should be converted to empty Java String[]."""
        self.conn.jconn.mockSetObjectCapture()
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt", ([],))
        captured = self.conn.jconn.getCapturedSetObjectArgs()
        self.assertEqual(len(captured), 1)
        import jpype
        self.assertIsInstance(captured[0][1], jpype.JArray)

    # --- Binary data round-trip tests ---

    def test_binary_non_utf8_bytes_preserved(self):
        """Binary data containing non-UTF-8 bytes must round-trip without loss.
        Verifies the fix for legacy issue baztian/jaydebeapi#147 where binary
        data was incorrectly decoded as UTF-8 strings."""
        import jpype
        test_data = bytes([0x00, 0x01, 0x02, 0x80, 0xff, 0xfe])
        java_bytes = jpype.JArray(jpype.JByte)(
            [b - 256 if b > 127 else b for b in test_data])
        self.conn.jconn.mockBinaryResult(java_bytes)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], bytes)
        self.assertEqual(result[0], test_data)

    def test_binary_all_byte_values(self):
        """All 256 byte values should round-trip correctly."""
        import jpype
        test_data = bytes(range(256))
        java_bytes = jpype.JArray(jpype.JByte)(
            [b - 256 if b > 127 else b for b in test_data])
        self.conn.jconn.mockBinaryResult(java_bytes)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], test_data)

    def test_binary_empty(self):
        """Empty binary data should round-trip correctly."""
        import jpype
        java_bytes = jpype.JArray(jpype.JByte)(0)
        self.conn.jconn.mockBinaryResult(java_bytes)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], b'')

    # --- DBAPITypeObject mapping tests ---

    def test_description_returns_column_label_not_name(self):
        """cursor.description should return the column label (AS alias),
        not the underlying column name from the table."""
        self.conn.jconn.mockColumnAlias("real_column", "alias_col")
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT real_column AS alias_col FROM t")
            self.assertEqual(cursor.description[0][0], "alias_col")

    def test_description_is_none_before_first_execute(self):
        """PEP 249: cursor.description is None when the cursor has not yet
        executed an operation — not an AttributeError (#132)."""
        with self.conn.cursor() as cursor:
            self.assertIsNone(cursor.description)

    def test_dbapi_type_other_maps_to_string(self):
        """JDBC OTHER should map to STRING type code."""
        import jpype
        Types = jpype.java.sql.Types
        result = jaydebeapiarrow.DBAPITypeObject._map_jdbc_type_to_dbapi(Types.OTHER)
        self.assertIs(result, jaydebeapiarrow.STRING)

    def test_dbapi_type_nclob_maps_to_text(self):
        """JDBC NCLOB should map to TEXT type code."""
        import jpype
        Types = jpype.java.sql.Types
        result = jaydebeapiarrow.DBAPITypeObject._map_jdbc_type_to_dbapi(Types.NCLOB)
        self.assertIs(result, jaydebeapiarrow.TEXT)

    def test_dbapi_type_sqlxml_maps_to_text(self):
        """JDBC SQLXML should map to TEXT type code."""
        import jpype
        Types = jpype.java.sql.Types
        result = jaydebeapiarrow.DBAPITypeObject._map_jdbc_type_to_dbapi(Types.SQLXML)
        self.assertIs(result, jaydebeapiarrow.TEXT)

    def test_dbapi_type_rowid_maps_to_rowid(self):
        """JDBC ROWID should map to ROWID type code."""
        import jpype
        Types = jpype.java.sql.Types
        result = jaydebeapiarrow.DBAPITypeObject._map_jdbc_type_to_dbapi(Types.ROWID)
        self.assertIs(result, jaydebeapiarrow.ROWID)

    # --- DBAPITypeObject hashability tests (issue #115) ---

    def test_dbapi_type_object_is_hashable(self):
        """DBAPITypeObject instances must be hashable (issue #115).

        Defining __eq__ without __hash__ makes instances unhashable, which
        breaks SQLAlchemy 2.x result-set caching that uses the type object
        as a cache key."""
        for type_obj in (jaydebeapiarrow.STRING, jaydebeapiarrow.NUMBER,
                         jaydebeapiarrow.DATETIME, jaydebeapiarrow.BINARY):
            self.assertEqual(hash(type_obj), hash(type_obj))

    def test_dbapi_type_object_hash_consistent_with_eq(self):
        """Equal objects must have equal hashes (Python data model contract).

        Constructs a second DBAPITypeObject with the same group_name as
        STRING but no values (so it does not collide with STRING's registered
        type-name mappings). Equality is by group_name, so the hashes must
        match."""
        duplicate = jaydebeapiarrow.DBAPITypeObject('STRING')
        self.assertEqual(jaydebeapiarrow.STRING, duplicate)
        self.assertEqual(hash(jaydebeapiarrow.STRING), hash(duplicate))

    def test_dbapi_type_object_hash_distinguishes_groups(self):
        """Different type groups should produce different hashes in practice."""
        hashes = {hash(jaydebeapiarrow.STRING), hash(jaydebeapiarrow.NUMBER),
                  hash(jaydebeapiarrow.DATETIME), hash(jaydebeapiarrow.BINARY),
                  hash(jaydebeapiarrow.TEXT), hash(jaydebeapiarrow.DECIMAL)}
        self.assertEqual(len(hashes), 6)

    def test_dbapi_type_object_usable_as_dict_key(self):
        """DBAPITypeObject should be usable as a dict key (SQLAlchemy cache
        pattern)."""
        cache = {jaydebeapiarrow.STRING: "string_processor",
                 jaydebeapiarrow.NUMBER: "number_processor"}
        self.assertEqual(cache[jaydebeapiarrow.STRING], "string_processor")
        self.assertEqual(cache[jaydebeapiarrow.NUMBER], "number_processor")

    # --- Timestamp sub-second leading zero tests (legacy #44) ---

    def test_timestamp_leading_zero_subsecond_096ms(self):
        """Regression: .096 ms must not become .96 ms (legacy #44)."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2017, 6, 19, 15, 30, 0, 96_965_169)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0].microsecond, 96965)

    def test_timestamp_leading_zero_000001us(self):
        """Timestamp with .000001 sub-seconds — minimal non-zero case."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0].microsecond, 1)

    def test_timestamp_leading_zero_001ms(self):
        """Timestamp with .001 ms — another leading-zero case."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2021, 3, 15, 12, 0, 0, 1_000_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0].microsecond, 1000)

    def test_timestamp_leading_zero_099999ms(self):
        """Timestamp with .099999 sub-seconds — leading zero + all 9s."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2019, 7, 4, 10, 30, 0, 99_999_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0].microsecond, 99999)

    # --- Timestamp microsecond precision tests (legacy issue #229) ---

    def test_timestamp_microsecond_precision_200000(self):
        """200000 microseconds (0.200000s) should round-trip correctly.
        Regression test for baztian/jaydebeapi#229."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2023, 5, 16, 18, 23, 15, 200_000_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        expected = datetime(2023, 5, 16, 18, 23, 15, 200000)
        self.assertEqual(result[0], expected)

    def test_timestamp_microsecond_precision_90000(self):
        """90000 microseconds (0.090000s) should round-trip correctly.
        Regression test for baztian/jaydebeapi#229."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2023, 5, 16, 18, 23, 15, 90_000_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        expected = datetime(2023, 5, 16, 18, 23, 15, 90000)
        self.assertEqual(result[0], expected)

    def test_timestamp_microsecond_precision_123456(self):
        """123456 microseconds (0.123456s) should round-trip correctly.
        Regression test for baztian/jaydebeapi#229."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2023, 5, 16, 18, 23, 15, 123_456_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        expected = datetime(2023, 5, 16, 18, 23, 15, 123456)
        self.assertEqual(result[0], expected)

    def test_timestamp_microsecond_precision_zero(self):
        """0 microseconds should round-trip correctly."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2023, 5, 16, 18, 23, 15, 0)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        expected = datetime(2023, 5, 16, 18, 23, 15, 0)
        self.assertEqual(result[0], expected)

    def test_timestamp_microsecond_precision_999999(self):
        """999999 microseconds (max precision) should round-trip correctly."""
        import jpype
        LocalDateTime = jpype.JClass("java.time.LocalDateTime")
        ldt = LocalDateTime.of(2023, 5, 16, 18, 23, 15, 999_999_000)
        self.conn.jconn.mockTimestampResult(ldt)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        expected = datetime(2023, 5, 16, 18, 23, 15, 999999)
        self.assertEqual(result[0], expected)

    # --- Timestamp timezone preservation tests (legacy issue #73) ---

    def test_timestamp_returns_naive_datetime(self):
        """TIMESTAMP columns must return naive Python datetime objects."""
        self.conn.jconn.mockType("TIMESTAMP")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], datetime)
        self.assertIsNone(result[0].tzinfo,
                          "TIMESTAMP must return naive datetime, not timezone-aware")
        self.assertEqual(result[0], datetime(2009, 12, 1, 8, 20, 45))

    def test_timestamp_utc_boundary_value(self):
        """TIMESTAMP at UTC midnight must not shift to previous day."""
        import jpype
        localDT = jpype.java.time.LocalDateTime.of(2024, 1, 15, 0, 0, 0)
        self.conn.jconn.mockTimestampResult(localDT)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], datetime(2024, 1, 15, 0, 0, 0))

    def test_timestamp_end_of_day_value(self):
        """TIMESTAMP near end of day must not overflow to next day."""
        self.conn.jconn.mockType("TIMESTAMP")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0].year, 2009)
        self.assertEqual(result[0].month, 12)
        self.assertEqual(result[0].day, 1)
        self.assertEqual(result[0].hour, 8)
        self.assertEqual(result[0].minute, 20)
        self.assertEqual(result[0].second, 45)

    # --- JPype API deprecation tests ---

    def test_no_deprecated_thread_attachment_api(self):
        """Verify that connect() does not use the deprecated
        jpype.attachThreadToJVM()."""
        import inspect
        source = inspect.getsource(jaydebeapiarrow)
        self.assertNotIn('attachThreadToJVM', source,
                         'Deprecated jpype.attachThreadToJVM() must not be used')

    def test_connect_no_deprecation_warnings(self):
        """Verify that connecting via the mock driver emits no
        DeprecationWarnings from JPype."""
        import warnings
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            self.conn = jaydebeapiarrow.connect(
                'org.jaydebeapi.mockdriver.MockDriver',
                'jdbc:jaydebeapi://dummyurl')
        jpype_warnings = [w for w in caught
                          if issubclass(w.category, DeprecationWarning)
                          and 'jpype' in str(w.message).lower()]
        self.assertEqual(
            len(jpype_warnings), 0,
            f'Unexpected JPype deprecation warnings: '
            f'{[str(w.message) for w in jpype_warnings]}')

    # --- Non-ASCII character round-trip tests (legacy issue #176) ---

    def test_varchar_german_umlauts(self):
        """VARCHAR columns with German umlauts must round-trip correctly."""
        self.conn.jconn.mockStringResult("Grüße aus München")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], "Grüße aus München")

    def test_varchar_cjk_characters(self):
        """VARCHAR columns with CJK characters must round-trip correctly."""
        self.conn.jconn.mockStringResult("你好世界")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], "你好世界")

    def test_varchar_mixed_scripts(self):
        """VARCHAR columns with mixed scripts and symbols must round-trip correctly."""
        self.conn.jconn.mockStringResult("café — résumé — naïve")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], "café — résumé — naïve")

    def test_varchar_emoji(self):
        """VARCHAR columns with emoji must round-trip correctly."""
        self.conn.jconn.mockStringResult("Hello 🌍🌍")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], "Hello 🌍🌍")

    # --- Long query string tests (legacy issue #91) ---

    def test_long_query_string_18k_characters(self):
        """SQL strings of 18k+ characters must pass through execute()
        and return correct values."""
        self.conn.jconn.mockBigDecimalResult(1, 0)
        long_query = ("SELECT * FROM t WHERE id IN ("
                      + ",".join(str(i) for i in range(5000)) + ")")
        self.assertGreater(len(long_query), 18000)
        with self.conn.cursor() as cursor:
            cursor.execute(long_query)
            result = cursor.fetchone()
        self.assertEqual(result[0], 1)

    # --- Memory leak regression tests (legacy #227) ---

    def test_cursor_close_after_partial_fetch(self):
        """Closing a cursor after a partial fetch should not leak the iterator."""
        self.conn.jconn.mockType("INTEGER")
        cursor = self.conn.cursor()
        cursor.execute("dummy stmt")
        cursor.fetchone()
        cursor.close()
        self.assertIsNone(cursor._iter)
        self.assertEqual(cursor._buffer, [])
        self.assertIsNone(cursor._connection)

    def test_repeated_query_cycles_no_accumulation(self):
        """Repeated execute/close cycles should not accumulate stale iterators."""
        self.conn.jconn.mockType("INTEGER")
        for _ in range(10):
            cursor = self.conn.cursor()
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
            self.assertIsNotNone(result)
            cursor.close()
            self.assertIsNone(cursor._iter)
            self.assertEqual(cursor._buffer, [])

    def test_close_error_detaches_result_and_statement(self):
        from unittest.mock import Mock

        for fail_statement in (False, True):
            with self.subTest(fail_statement=fail_statement):
                cursor = self.conn.cursor()
                cursor._rs = result = Mock()
                cursor._prep = statement = Mock()
                cursor._meta = Mock()
                cursor._iter = reader = Mock()
                cursor._executed = True
                result.close.side_effect = RuntimeError("cannot drain")
                if fail_statement:
                    statement.close.side_effect = RuntimeError("cannot close")
                with self.assertRaisesRegex(RuntimeError, "cannot drain"):
                    cursor.close()
                self.assertIsNone(cursor._rs)
                self.assertIsNone(cursor._prep)
                self.assertIsNone(cursor._meta)
                self.assertIsNone(cursor._iter)
                self.assertIsNone(cursor.connection)
                cursor.close()
                reader.close.assert_called_once_with()
                result.close.assert_called_once_with()
                statement.close.assert_called_once_with()
                with self.assertRaises(jaydebeapiarrow.ProgrammingError):
                    cursor.execute("SELECT 1")
                with self.assertRaises(jaydebeapiarrow.ProgrammingError):
                    cursor.executemany("SELECT ?", [(1,)])
                with self.assertRaises(jaydebeapiarrow.ProgrammingError):
                    cursor.fetchone()

    def test_close_last_idempotent(self):
        """Calling _close_last multiple times should not raise."""
        self.conn.jconn.mockType("INTEGER")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            cursor.fetchone()
            cursor._close_last()
            cursor._close_last()
            self.assertIsNone(cursor._iter)

    # --- JPype compatibility tests (legacy issue #253) ---

    def test_is_jvm_started_with_api_present(self):
        """_is_jvm_started() returns True when JVM is running via the standard API."""
        result = jaydebeapiarrow._is_jvm_started()
        self.assertTrue(result, "JVM should be started during mock tests")

    def test_is_jvm_started_fallback_without_public_api(self):
        """_is_jvm_started() falls back to internal state when isJVMStarted is missing."""
        import jpype
        original = getattr(jpype, 'isJVMStarted', None)
        try:
            delattr(jpype, 'isJVMStarted')
            from concurrent.futures import ThreadPoolExecutor

            from jaydebeapiarrow import _bridge

            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(_bridge._detach_on_thread_exit).result()
            result = jaydebeapiarrow._is_jvm_started()
            self.assertTrue(result,
                             "Fallback must return True when JVM is running")
        finally:
            if original is not None:
                jpype.isJVMStarted = original

    # --- VARCHAR data tests ---

    def test_varchar_returns_data_not_empty(self):
        """Verify VARCHAR columns return actual data, not empty strings."""
        self.conn.jconn.mockType("VARCHAR")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], str)
        self.assertEqual(result[0], "DummyString")
        self.assertNotEqual(result[0], "")

    def test_varchar_with_multicolumn_result(self):
        """Verify VARCHAR data is returned correctly alongside numeric columns."""
        import jpype
        Types = jpype.java.sql.Types

        self.conn.jconn.mockMultiColumnResult(
            [Types.INTEGER, Types.VARCHAR],
            [42, "Hello World"]
        )
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            result = cursor.fetchone()
        self.assertEqual(result[0], 42)
        self.assertEqual(result[1], "Hello World")

    # --- SQLXML type tests ---

    def test_sqlxml_column_returns_string(self):
        """SQLXML columns should return Python strings, not Java objects."""
        self.conn.jconn.mockType("SQLXML")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            row = cursor.fetchone()
            self.assertIsInstance(row[0], str)
            self.assertEqual(row[0], "DummyString")

    # --- Autocommit skip tests (issue #78) ---

    def test_commit_skipped_when_autocommit_enabled(self):
        """commit() should be a no-op when autocommit is enabled."""
        self.conn.jconn.mockAutoCommit(True)
        self.conn.jconn.mockExceptionOnCommit("java.sql.SQLException",
                                               "Cannot commit when autoCommit is enabled.")
        self.conn.commit()  # must not raise

    def test_commit_called_when_autocommit_disabled(self):
        """commit() should call jconn.commit() when autocommit is disabled."""
        self.conn.jconn.mockAutoCommit(False)
        self.conn.commit()

    def test_rollback_skipped_when_autocommit_enabled(self):
        """rollback() should be a no-op when autocommit is enabled."""
        self.conn.jconn.mockAutoCommit(True)
        self.conn.jconn.mockExceptionOnRollback("java.sql.SQLException",
                                                 "Cannot rollback when autoCommit is enabled.")
        self.conn.rollback()  # must not raise

    def test_rollback_called_when_autocommit_disabled(self):
        """rollback() should call jconn.rollback() when autocommit is disabled."""
        self.conn.jconn.mockAutoCommit(False)
        self.conn.rollback()

    def test_lastrowid_exists_and_is_none(self):
        """PEP-249: lastrowid attribute must exist on cursor (fixes #84)."""
        with self.conn.cursor() as cursor:
            self.assertIsNone(cursor.lastrowid)

    def test_lastrowid_none_after_select(self):
        """lastrowid should be None after a SELECT query."""
        self.conn.jconn.mockBigDecimalResult(1, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            cursor.fetchone()
            self.assertIsNone(cursor.lastrowid)

    def test_lastrowid_none_after_insert(self):
        """lastrowid is None after INSERT with no auto-generated keys
        (mock has no identity column)."""
        self.conn.jconn.mockBigDecimalResult(1, 0)
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            self.assertIsNone(cursor.lastrowid)

    def test_lastrowid_none_after_executemany(self):
        """lastrowid should be None after executemany (mock driver limitation: skip)."""
        self.skipTest("Mock driver executeBatch returns None; covered by integration test")

    # --- JDBC exception during fetch tests (legacy #58) ---

    def test_sql_exception_on_fetch_raises_database_error(self):
        """SQLException during fetch should raise DatabaseError, not raw Java exception.

        Regression test for legacy issue baztian/jaydebeapi#58 where JDBC driver
        exceptions (e.g., divide-by-zero in calculated columns) propagated as
        raw Java exceptions through fetchone() instead of proper Python DatabaseError.
        The Arrow JDBC library wraps SQLExceptions in JdbcConsumerException, so
        the handler must walk the cause chain to find the original SQL error."""
        self.conn.jconn.mockExceptionOnFetch("java.sql.SQLException", "Division by zero")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            with self.assertRaises(jaydebeapiarrow.DatabaseError):
                cursor.fetchone()

    def test_runtime_exception_on_fetch_raises_interface_error(self):
        """Non-SQL Java exceptions during fetch should raise InterfaceError."""
        self.conn.jconn.mockExceptionOnFetch("java.lang.RuntimeException", "driver error")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            with self.assertRaises(jaydebeapiarrow.InterfaceError):
                cursor.fetchone()

    def test_sql_exception_on_fetchall_raises_database_error(self):
        """SQLException during fetchall should raise DatabaseError."""
        self.conn.jconn.mockExceptionOnFetch("java.sql.SQLException", "Data conversion error")
        with self.conn.cursor() as cursor:
            cursor.execute("dummy stmt")
            with self.assertRaises(jaydebeapiarrow.DatabaseError):
                cursor.fetchall()

    def test_set_debug_toggles_jul_level(self):
        """set_debug() must work once the JVM is running.

        Regression: it referenced jpype without importing it (NameError),
        and nothing else in the suite called it, so the breakage shipped.
        """
        import jpype
        Logger = jpype.JClass("java.util.logging.Logger")
        ext_logger = Logger.getLogger("org.jaydebeapiarrow.extension")
        try:
            jaydebeapiarrow.set_debug(True)
            self.assertEqual(str(ext_logger.getLevel()), "FINE")
            jaydebeapiarrow.set_debug(False)
            self.assertEqual(str(ext_logger.getLevel()), "WARNING")
        finally:
            jaydebeapiarrow.set_debug(False)


class DecimalWidthInferenceTest(unittest.TestCase):
    """_infer_decimal_widths must count the integer digits a positive
    exponent pads in, or the decimal256 upgrade is silently missed."""

    def test_exponent_notation(self):
        from jaydebeapiarrow import _infer_decimal_widths
        self.assertEqual(_infer_decimal_widths(["1E+7"]), (8, 0))
        self.assertEqual(_infer_decimal_widths(["1.5E+3"]), (4, 0))
        self.assertEqual(_infer_decimal_widths(["1E-7"]), (1, 7))
        self.assertEqual(
            _infer_decimal_widths(["1E+7", "123.45", "1E-7", None]), (8, 7))

    def test_plain_values(self):
        from jaydebeapiarrow import _infer_decimal_widths
        self.assertEqual(_infer_decimal_widths(["-123.4500"]), (7, 4))
        self.assertEqual(_infer_decimal_widths([]), (0, 0))
        self.assertEqual(_infer_decimal_widths([None]), (0, 0))


class ParallelConnectTest(unittest.TestCase):
    """Test that parallel connect() calls are thread-safe (issue #60)."""

    def test_parallel_connects_after_jvm_started(self):
        """Multiple threads connecting simultaneously should not crash."""
        errors = []

        def connect_thread(idx):
            import jpype
            try:
                conn = jaydebeapiarrow.connect(
                    'org.jaydebeapi.mockdriver.MockDriver',
                    f'jdbc:jaydebeapi://dummyurl{idx}')
                # Verify the connection is usable
                self.assertIsNotNone(conn)
                conn.close()
            except Exception as e:
                errors.append(e)
            finally:
                if jpype.java.lang.Thread.isAttached():
                    jpype.java.lang.Thread.detach()

        threads = []
        for i in range(5):
            t = threading.Thread(target=partial(connect_thread, i))
            threads.append(t)
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [], f"Thread errors: {errors}")

    def test_connect_worker_detaches_when_pool_exits(self):
        from concurrent.futures import ThreadPoolExecutor

        import jpype

        driver = "org.jaydebeapi.mockdriver.MockDriver"
        url = "jdbc:jaydebeapi://worker"
        with jaydebeapiarrow.connect(driver, url):
            java_thread = jpype.java.lang.Thread
            mx = jpype.java.lang.management.ManagementFactory.getThreadMXBean()

        def open_in_worker():
            with jaydebeapiarrow.connect(driver, url):
                thread = java_thread.currentThread()
                if not thread.isDaemon():
                    # Avoid holding JVM shutdown open if the assertion fails.
                    java_thread.detach()
                    self.fail("The pool worker was attached as a JVM user thread")
                return thread.getId()

        with ThreadPoolExecutor(max_workers=1) as pool:
            worker_id = pool.submit(open_in_worker).result()
            self.assertIsNotNone(mx.getThreadInfo(worker_id))
        self.assertIsNone(mx.getThreadInfo(worker_id))

    def test_jvm_startup_lock_exists(self):
        """The _jvm_startup_lock should be a threading.Lock."""
        self.assertTrue(hasattr(jaydebeapiarrow, '_jvm_startup_lock'))
        self.assertIsInstance(jaydebeapiarrow._jvm_startup_lock, type(threading.Lock()))
        self.assertTrue(hasattr(jaydebeapiarrow, '_jvm_starting'))


class ConnectValidationTest(unittest.TestCase):

    def test_incompatible_extension_fails_before_first_fetch(self):
        from unittest.mock import patch

        with patch("jpype.JClass", return_value=object()), self.assertRaisesRegex(
            jaydebeapiarrow.InterfaceError, "restart the JVM"
        ):
            jaydebeapiarrow._resolve_jdbc_utils()
    """Tests for connect() argument validation (issue #95)."""

    def test_url_must_be_string_not_list(self):
        """Passing a list as url should raise ProgrammingError."""
        with self.assertRaises(jaydebeapiarrow.ProgrammingError) as ctx:
            jaydebeapiarrow.connect(
                'org.jaydebeapi.mockdriver.MockDriver',
                ['jdbc:jaydebeapi://dummyurl', 'user', 'pass']
            )
        self.assertIn('url', str(ctx.exception).lower())

    def test_url_must_be_string_not_dict(self):
        """Passing a dict as url should raise ProgrammingError."""
        with self.assertRaises(jaydebeapiarrow.ProgrammingError) as ctx:
            jaydebeapiarrow.connect(
                'org.jaydebeapi.mockdriver.MockDriver',
                {'user': 'sa', 'password': ''}
            )
        self.assertIn('url', str(ctx.exception).lower())

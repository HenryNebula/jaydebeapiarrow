
import os
import time
import unittest
from decimal import Decimal

import jaydebeapiarrow

try:
    import jaydebeapi
except ImportError:
    jaydebeapi = None

try:
    from test._base import _THIS_DIR, IntegrationTestBase
except ImportError:
    from _base import _THIS_DIR, IntegrationTestBase


class HsqldbTest(IntegrationTestBase, unittest.TestCase):

    def connect(self):
        # http://hsqldb.org/
        # hsqldb.jar
        driver, url, driver_args = ( 'org.hsqldb.jdbcDriver',
                                     'jdbc:hsqldb:mem:.',
                                     ['SA', ''] )
        return jaydebeapiarrow, self._quiet_connect(
            driver, url, driver_args)

    def setUpSql(self):
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'create_hsqldb.sql'))
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'insert.sql'))


class JdbcFetchSizeTest(unittest.TestCase):
    def setUp(self):
        self.conn = jaydebeapiarrow.connect(
            "org.hsqldb.jdbcDriver", "jdbc:hsqldb:mem:fetch_size", ["SA", ""])
        self.addCleanup(self.conn.close)

    def test_fetchmany_unsigned_and_nonintegral_size(self):
        # An index-like object also works without optional NumPy installed.
        class Size:
            def __index__(self):
                return 2

        sizes = [Size()]
        try:
            import numpy as np
        except ImportError:
            pass
        else:
            sizes.extend([np.uint8(2), np.uint32(2), np.int64(2)])
        with self.conn.cursor() as cursor:
            for size in sizes:
                with self.subTest(size=size):
                    cursor.execute("SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 1100, 1)) x(i)")
                    with self.assertRaises(TypeError):
                        cursor.fetchmany(3.5)
                    for invalid in (0, -1):
                        with self.assertRaises(AssertionError):
                            cursor.fetchmany(invalid)
                    self.assertEqual(cursor.fetchone(), (1,))
                    self.assertEqual(cursor.fetchmany(size), [(2,), (3,)])
                    self.assertEqual(cursor.fetchone(), (4,))
                    self.assertEqual(cursor.fetchmany(1096), [(i,) for i in range(5, 1101)])
                    self.assertEqual(cursor.fetchmany(size), [])

    def test_fetch_hint_is_per_cursor_and_independent_of_arrow(self):
        sql = "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) t(i) ORDER BY i"
        with self.conn.cursor() as cursor, self.conn.cursor() as other:
            cursor.arraysize = 1025
            cursor.jdbc_fetch_size = 37
            self.assertIsNone(other.jdbc_fetch_size)
            for autocommit in (True, False):
                self.conn.jconn.setAutoCommit(autocommit)
                cursor.execute(sql)
                self.assertEqual(cursor._prep.getFetchSize(), 37)
                batches = list(cursor.fetch_arrow_batches())
                self.assertEqual([batch.num_rows for batch in batches], [1025, 1025, 1])
                self.assertEqual([i for b in batches for i in b.column(0).to_pylist()],
                                 list(range(1, 2052)))
                self.assertEqual(self.conn.jconn.getAutoCommit(), autocommit)
            cursor.execute("VALUES (42)")
            cursor.jdbc_fetch_size = 0
            self.assertEqual(cursor._prep.getFetchSize(), 37)
            self.assertEqual(cursor.fetchone(), (42,))
            cursor.execute("VALUES (43)")
            self.assertEqual(cursor._prep.getFetchSize(), 0)
            self.assertEqual(cursor.fetchall(), [(43,)])

    def test_invalid_values_preserve_the_previous_hint(self):
        with self.conn.cursor() as cursor:
            cursor.jdbc_fetch_size = 2**31 - 1
            for value in (True, False, "42", 42.0, object()):
                with self.subTest(value=value), self.assertRaises(TypeError):
                    cursor.jdbc_fetch_size = value
            for value in (-1, -(2**31), 2**31, 2**80):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    cursor.jdbc_fetch_size = value
            self.assertEqual(cursor.jdbc_fetch_size, 2**31 - 1)

    def test_unspecified_hint_is_untouched_and_rejection_stops_execution(self):
        from unittest.mock import Mock

        import jpype

        connection = Mock()
        statement = connection.prepareStatement.return_value
        statement.execute.return_value = True
        with jaydebeapiarrow.Connection(connection).cursor() as cursor:
            cursor.execute("VALUES (1)")
            statement.setFetchSize.assert_not_called()
            cursor.jdbc_fetch_size = 0
            cursor.execute("VALUES (2)")
            statement.setFetchSize.assert_called_once_with(0)
            connection.reset_mock()
            cursor.jdbc_fetch_size = 16
            statement.setFetchSize.side_effect = jpype.java.sql.SQLFeatureNotSupportedException(
                "Fetch hint unsupported")
            with self.assertRaisesRegex(jaydebeapiarrow.DatabaseError, "Fetch hint unsupported"):
                cursor.execute("VALUES (3)")
            statement.setFetchSize.assert_called_once_with(16)
            statement.execute.assert_not_called()
            self.assertEqual(connection.prepareStatement.call_count, 1)
            cursor.jdbc_fetch_size = None
            cursor.execute("VALUES (4)")
            statement.setFetchSize.assert_called_once_with(16)
            statement.execute.assert_called_once_with()


class CursorDescriptionTest(unittest.TestCase):
    """PEP 249 cursor.description conformance (issue #132)."""

    def test_description_is_none_before_first_execute(self):
        """A fresh cursor's description is None (PEP 249: "This attribute
        will be None ... if the cursor has not executed an operation yet"),
        not an AttributeError from a missing _meta attribute."""
        conn = jaydebeapiarrow.connect('org.hsqldb.jdbcDriver',
                                       'jdbc:hsqldb:mem:desc_before_execute',
                                       ['SA', ''])
        try:
            with conn.cursor() as cursor:
                self.assertIsNone(cursor.description)
        finally:
            conn.close()


class HsqldbOtherTypeTest(unittest.TestCase):
    """HSQLDB reports OTHER/OBJECT columns as JDBC Types.OTHER (1111).
    They must be mapped to VARCHAR instead of failing with
    'Unmapped JDBC type: 1111'."""

    def test_other_column_read_as_string(self):
        conn = jaydebeapiarrow.connect('org.hsqldb.jdbcDriver',
                                       'jdbc:hsqldb:mem:other_type_test',
                                       ['SA', ''])
        try:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE other_test (id INT, o OTHER)")
                cursor.execute("INSERT INTO other_test VALUES (1, NULL)")
                cursor.execute("SELECT o FROM other_test WHERE id = 1")
                result = cursor.fetchone()
                self.assertIsNone(result[0])
                # OTHER → STRING fallback
                self.assertIs(cursor.description[0][1], jaydebeapiarrow.STRING)
        finally:
            with conn.cursor() as cursor:
                cursor.execute("DROP TABLE other_test")
            conn.close()


class HsqldbMultipleConnectionsTest(unittest.TestCase):
    """Test that multiple sequential and simultaneous connections work (issue #97)."""

    def _connect(self, db_name):
        driver = 'org.hsqldb.jdbcDriver'
        url = f'jdbc:hsqldb:mem:{db_name}'
        return jaydebeapiarrow.connect(driver, url, ['SA', ''])

    def test_sequential_connections(self):
        """Connect, query, close, then connect again — each cycle should succeed."""
        for i in range(3):
            conn = self._connect(f'seq_test_{i}')
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1 FROM (VALUES(0))")
                rows = cursor.fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0][0], 1)
            conn.close()

    def test_multiple_simultaneous_connections(self):
        """Multiple open connections at the same time should work independently."""
        connections = []
        for i in range(3):
            conn = self._connect(f'sim_test_{i}')
            connections.append(conn)

        for conn in connections:
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1 FROM (VALUES(0))")
                rows = cursor.fetchall()
                self.assertEqual(len(rows), 1)

        for conn in connections:
            conn.close()


class HsqldbHighPrecisionNumericTest(unittest.TestCase):
    """High-precision NUMERIC columns must not crash the Arrow fetch path (issue #119)."""

    def setUp(self):
        self.conn = jaydebeapiarrow.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:hpnumeric',
            ['SA', ''])

    def tearDown(self):
        self.conn.close()

    def test_decimal128_compact_and_wide_values(self):
        import pyarrow as pa

        # The same vector takes both the 18-digit long and BigDecimal paths.
        values = [
            "-99999999999999.9999", "0.0000", "99999999999999.9999", "-0.0001",
            "100000000000000.0000", "-922337203685477.5809", "922337203685477.5808",
            "1234567890123456789012345678901234.5678",
        ]
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_compact (id INT, val NUMERIC(38, 4))")
            for i, value in enumerate(values):
                cursor.execute(f"INSERT INTO t_compact VALUES ({i}, {value})")
            cursor.execute("INSERT INTO t_compact VALUES (99, NULL)")
            query = "SELECT val FROM t_compact ORDER BY id"
            cursor.execute(query)
            actual = [row[0] for row in cursor.fetchall()]
            cursor.execute(query)
            column = cursor.fetch_arrow_table().column(0)
        self.assertEqual(column.type, pa.decimal128(38, 4))
        expected = [Decimal(v) for v in values] + [None]
        for result in [column.to_pylist(), actual]:
            self.assertEqual(result, expected)
            self.assertEqual([v.as_tuple() for v in result[:-1]],
                             [v.as_tuple() for v in expected[:-1]])

    def test_numeric_precision_50_scale_30(self):
        """NUMERIC(50, 30) — decimal256 range. Supported by upstream
        arrow-jdbc, but crashed with 'Decimal size greater than 16 bytes'
        under our decimal128-only type mapping."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp1 (val NUMERIC(50, 30))")
            cursor.execute(
                "INSERT INTO t_hp1 VALUES "
                "(12345678901234567890.123456789012345678901234567890)")
            cursor.execute("SELECT val FROM t_hp1")
            result = cursor.fetchone()
        self.assertEqual(
            result[0], Decimal("12345678901234567890.123456789012345678901234567890"))

    def test_numeric_1000_64_issue_119(self):
        """Exact scenario from issue #119: NUMERIC(1000, 64) crashed with
        'Decimal size greater than 16 bytes: 28'."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp2 (val NUMERIC(1000, 64))")
            cursor.execute("INSERT INTO t_hp2 VALUES (123.4567)")
            cursor.execute("SELECT val FROM t_hp2")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("123.4567"))

    def test_numeric_1000_80_digit_value(self):
        """An 80-digit value in NUMERIC(1000, 0) exceeds decimal256's 76-digit
        capacity; it should still round-trip exactly via the string path."""
        literal = "1" + "0" * 79
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp3 (val NUMERIC(1000, 0))")
            cursor.execute(f"INSERT INTO t_hp3 VALUES ({literal})")
            cursor.execute("SELECT val FROM t_hp3")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], Decimal)
        self.assertEqual(result[0], Decimal(literal))

    def test_arrow_paths_high_precision_numeric(self):
        """Arrow-native paths keep decimal semantics where possible:
        batches label fallback columns with jdbc metadata, tables cast them
        back to decimal256 when the data fits (issue #119)."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp4 (val NUMERIC(1000, 64))")
            cursor.execute("INSERT INTO t_hp4 VALUES (123.4567)")

            cursor.execute("SELECT val FROM t_hp4")
            batch = next(cursor.fetch_arrow_batches())
            self.assertTrue(pa.types.is_string(batch.schema.field(0).type))
            self.assertEqual(
                batch.schema.field(0).metadata.get(b"jdbc_precision"), b"1000")
            self.assertEqual(
                batch.schema.field(0).metadata.get(b"jdbc_scale"), b"64")

            cursor.execute("SELECT val FROM t_hp4")
            table = cursor.fetch_arrow_table()
            self.assertTrue(
                pa.types.is_decimal256(table.schema.field(0).type))
            self.assertEqual(
                table.column(0).to_pylist()[0], Decimal("123.4567"))

    def test_negative_value_through_string_fallback(self):
        """Negative values must ride the string fallback unchanged."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp5 (val NUMERIC(1000, 64))")
            cursor.execute("INSERT INTO t_hp5 VALUES (-123.4567)")
            cursor.execute("SELECT val FROM t_hp5")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal("-123.4567"))

    def test_scientific_notation_cast_in_fetch_arrow_table(self):
        """BigDecimal.toString() emits scientific notation at extreme
        scales; the inferred-widths cast must still parse it."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp6 (val NUMERIC(1000, 64))")
            cursor.execute("INSERT INTO t_hp6 VALUES (0.0000001)")
            cursor.execute("SELECT val FROM t_hp6")
            table = cursor.fetch_arrow_table()
        self.assertTrue(
            pa.types.is_decimal256(table.schema.field(0).type))
        self.assertEqual(
            table.column(0).to_pylist()[0], Decimal("0.0000001"))

    def test_fetchmany_with_fallback_column(self):
        """fetchmany spans buffered rows and a second batch fetch without
        losing the Decimal restore."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp7 (val NUMERIC(1000, 64))")
            cursor.execute("INSERT INTO t_hp7 VALUES (1.5), (2.5), (3.5)")
            cursor.execute("SELECT val FROM t_hp7")
            first = cursor.fetchmany(2)
            rest = cursor.fetchmany(2)
        self.assertEqual(
            [r[0] for r in first], [Decimal("1.5"), Decimal("2.5")])
        self.assertEqual([r[0] for r in rest], [Decimal("3.5")])

    def test_nullable_decimal128_column_skips_restore(self):
        """A nullable decimal128 column led by a NULL must not take the
        string-restore path (regression: first-row value sniffing)."""
        with self.conn.cursor() as cursor:
            cursor.execute("CREATE TABLE t_hp8 (val DECIMAL(10, 2))")
            cursor.execute("INSERT INTO t_hp8 VALUES (NULL), (1.5), (2.5)")
            cursor.execute("SELECT val FROM t_hp8")
            rows = cursor.fetchall()
        self.assertEqual(
            rows, [(None,), (Decimal("1.5"),), (Decimal("2.5"),)])
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT val FROM t_hp8")
            cursor.fetchall()
            self.assertEqual(cursor._decimal_cols, ())


class HsqldbBatchTest(unittest.TestCase):
    """Streaming, row conversion and cursor state across batch boundaries."""

    def setUp(self):
        self.conn = jaydebeapiarrow.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:batchtest', ['SA', ''])
        self.addCleanup(self.conn.close)

    def test_variable_buffers_grow_after_empty_windows(self):
        # Leave two entire windows empty, then mix text and bytes with
        # NULLs. Every end offset must survive the first allocation.
        sql = (
            "SELECT i, CASE WHEN i < 2049 THEN CAST('' AS VARCHAR(8)) "
            "WHEN MOD(i, 2) = 0 THEN CAST('雪' AS VARCHAR(8)) END, "
            "CASE WHEN i >= 2049 AND MOD(i, 2) = 1 THEN X'ff00' END "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 4103, 1)) t(i) ORDER BY i")
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            cursor.arrow_batch_bytes = 4096
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), [
                (i, "" if i < 2049 else "雪" if i % 2 == 0 else None,
                 b"\xff\0" if i >= 2049 and i % 2 else None)
                for i in range(1, 4104)
            ])

    def test_dense_batches_avoid_power_of_two_overallocation(self):
        import gc

        import jpype

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        with self.conn.cursor() as cursor:
            cursor.arraysize = 32768
            cursor.execute("SELECT i, i AS x FROM UNNEST(SEQUENCE_ARRAY(1, 32768, 1)) t(i)")
            gc.collect()
            before = allocator.getAllocatedMemory()
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(len(table), 32768)
            live = allocator.getAllocatedMemory() - before
            # Allow for metadata, padding and C Data structures.
            self.assertLess(live, table.nbytes * 1.25)
            del table
            gc.collect()
            self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_retained_table_trims_sparse_tail(self):
        import gc

        import jpype
        import pyarrow as pa

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        # A one-row tail, a partial validity byte, and a tail after a full
        # large batch. The binary column is entirely null in the first tail.
        for count in (1025, 1037, 33793):
            with self.subTest(count=count), self.conn.cursor() as cursor:
                sql = (
                    "SELECT i, CASE WHEN MOD(i, 3)=0 THEN NULL ELSE CAST(i AS DOUBLE) END AS d, "
                    "CASE WHEN MOD(i, 5)=0 THEN NULL ELSE '雪🌊' || "
                    "CAST(i AS VARCHAR(20)) END AS s, "
                    "CASE WHEN i>1024 THEN NULL ELSE CAST(X'00FF01' AS VARBINARY(3)) END AS b "
                    f"FROM UNNEST(SEQUENCE_ARRAY(1, {count}, 1)) t(i) ORDER BY i")
                gc.collect()
                before = allocator.getAllocatedMemory()
                cursor.execute(sql)
                reference = pa.Table.from_batches(cursor.fetch_arrow_batches())
                raw = allocator.getAllocatedMemory() - before
                cursor.execute(sql)
                table = cursor.fetch_arrow_table()
                retained = allocator.getAllocatedMemory() - before - raw
                table.validate(full=True)
                self.assertTrue(table.equals(reference, check_metadata=True))
                self.assertEqual(len(table), count)
                self.assertLess(retained, raw - 256 * 1024)
                del table, reference
                gc.collect()
                self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_retained_table_compacts_full_windows_after_wide_values(self):
        import gc

        import jpype
        import pyarrow as pa

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        # A 1 KiB text column sizes the next full window to 1,024 rows.
        # Neither the short text nor the null binary values need that space.
        sql = (
            "SELECT i, CASE WHEN i <= 1024 THEN LPAD('x', 1024, 'x') "
            "WHEN MOD(i, 3)=0 THEN NULL ELSE '雪' END AS s, "
            "CASE WHEN i <= 1024 THEN CAST(X'" + "fea1" * 512 +
            "' AS VARBINARY(1024)) ELSE NULL END AS b "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 34816, 1)) t(i) ORDER BY i")
        gc.collect()
        before = allocator.getAllocatedMemory()
        with self.conn.cursor() as cur:
            cur.execute(sql)
            reference = pa.Table.from_batches(cur.fetch_arrow_batches())
            plain = allocator.getAllocatedMemory() - before
            cur.execute(sql)
            table = cur.fetch_arrow_table()
            held = allocator.getAllocatedMemory() - before - plain
        table.validate(full=True)
        self.assertTrue(table.equals(reference, check_metadata=True))
        self.assertEqual([len(c) for c in table.column(0).chunks][:3], [1024, 1024, 32768])
        self.assertEqual(table.column(1)[1024].as_py(), '雪')
        self.assertIsNone(table.column(2)[1024].as_py())
        self.assertGreater(plain - held, 1900 * 1024)
        del table, reference
        gc.collect()
        self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_long_mixed_width_text(self):
        texts = ["A" * 1023, "B" * 1024, "A雪" + "z" * 1021 + "A",
                 "a" + "🦋" * 1500 + "b", "中" * 3500, "w" * 4096, "x" * 4097]
        sql = " UNION ALL ".join(
            f"SELECT {i}, CAST('{t}' AS VARCHAR(8192)) FROM (VALUES(1))"
            for i, t in enumerate(texts))
        with self.conn.cursor() as cursor:
            cursor.execute(sql + " ORDER BY 1")
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(table.column(1).to_pylist(), texts)

    def test_conversion_worker_detaches_on_success_and_failure(self):
        import threading
        from unittest.mock import patch

        import jpype

        from jaydebeapiarrow.lib import arrow_utils

        caller = threading.get_ident()
        ids = set()
        convert = arrow_utils._batch_rows
        mx = jpype.java.lang.management.ManagementFactory.getThreadMXBean()

        def observe(*args):
            # Reproduce a GC-triggered JVM attachment deterministically.
            if threading.get_ident() != caller:
                ids.add(jpype.java.lang.Thread.currentThread().getId())
                if fail:
                    raise ValueError("simulated conversion failure")
            return convert(*args)

        # Require at least two windows after the initial 1,024 rows so
        # worker conversion can run concurrently with another JDBC read.
        sql = "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 40000, 1)) t(i)"
        for fail in (False, True):
            ids.clear()
            with self.conn.cursor() as cursor:
                cursor.execute(sql)
                with patch.object(arrow_utils, "_batch_rows", observe):
                    if fail:
                        with self.assertRaisesRegex(ValueError, "conversion failure"):
                            cursor.fetchall()
                    else:
                        self.assertEqual(len(cursor.fetchall()), 40000)
            self.assertEqual(len(ids), 1)
            self.assertTrue(ids.isdisjoint(mx.getAllThreadIds()))

    def test_skip_worker_without_another_jdbc_read(self):
        from unittest.mock import patch

        with self.conn.cursor() as cursor:
            for n in (10_000, 20_000, 32_768):
                cursor.execute(f"SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, {n}, 1)) t(i)")
                with patch("concurrent.futures.ThreadPoolExecutor",
                           side_effect=AssertionError("unexpected worker")):
                    self.assertEqual(cursor.fetchall(), [(i,) for i in range(1, n + 1)])

    def test_large_fetchmany_shrinks_again_before_fetchone(self):
        import contextlib

        sql = "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 67003, 1)) x(i)"
        with self.conn.cursor() as cursor:
            cursor.execute(sql)
            self.assertEqual(cursor.fetchmany(32_768), [(i,) for i in range(1, 32_769)])
            self.assertEqual(cursor.fetchone(), (32_769,))
            # Consume the retained typed slice, including the last row of
            # the small window, before switching back to large requests.
            with contextlib.closing(cursor.fetch_arrow_batches()) as batches:
                tail = next(batches)
                self.assertEqual(tail.num_rows, 1023)
                self.assertEqual(tail.column(0).to_pylist(), list(range(32_770, 33_793)))
            self.assertEqual(cursor.fetchmany(2**40), [(i,) for i in range(33_793, 67_004)])
            self.assertEqual(cursor.fetchmany(4096), [])
            self.assertIsNone(cursor.fetchone())

    def test_failed_import_releases_unconsumed_c_data(self):
        import gc
        from unittest.mock import patch

        import jpype

        from jaydebeapiarrow.lib import arrow_utils

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        gc.collect()
        before = allocator.getAllocatedMemory()
        with self.conn.cursor() as cursor:
            for fail_first in (True, False):
                cursor.arraysize = 1024
                cursor.execute(
                    "SELECT i, CAST(i AS VARCHAR(20)) "
                    "FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) t(i)")
                stream = cursor.fetch_arrow_batches()
                if not fail_first:
                    self.assertEqual(next(stream).num_rows, 1024)
                with patch.object(arrow_utils, "pa") as pa_mock:
                    pa_mock.RecordBatch._import_from_c.side_effect = ValueError("failed import")
                    with self.assertRaisesRegex(ValueError, "failed import"):
                        next(stream)
                self.assertIsNone(cursor._iter)
                gc.collect()
                self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_bulk_nullable_getters(self):
        # Distinguish genuine zeros, false and empty text from the values
        # returned by JDBC primitive getters for SQL NULL.
        expressions = [
            ("TINYINT", "0", "-31"),
            ("SMALLINT", "0", "-31999"),
            ("INTEGER", "0", "1234567"),
            ("BIGINT", "0", "9007199254740993"),
            ("REAL", "0.0", "-1.25"),
            ("DOUBLE", "0.0", "1.5"),
            ("BOOLEAN", "FALSE", "TRUE"),
            ("VARCHAR(12)", "CAST('' AS VARCHAR(12))", "CAST('réel雪' AS VARCHAR(12))"),
        ]
        columns = ", ".join(
            f"CAST(CASE MOD(i, 3) WHEN 0 THEN {zero} WHEN 1 THEN {other} END AS {sql_type})"
            for sql_type, zero, other in expressions)
        query = (f"SELECT {columns} "
                 "FROM UNNEST(SEQUENCE_ARRAY(0, 4100, 1)) t(i) ORDER BY i")
        expected = [
            (0, 0, 0, 0, 0.0, 0.0, False, ""),
            (-31, -31999, 1234567, 9007199254740993, -1.25, 1.5, True, "réel雪"),
            (None,) * len(expressions),
        ] * 1367
        with self.conn.cursor() as cursor:
            cursor.execute(query)
            result = cursor.fetchall()
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
        table.validate(full=True)
        for rows in (result, list(zip(*(col.to_pylist() for col in table.columns)))):
            self.assertEqual(rows, expected)
            for actual, wanted in zip(rows[:3], expected[:3]):
                self.assertEqual(tuple(map(type, actual)), tuple(map(type, wanted)))

    def test_resume_arrow_after_interleaved_fetches(self):
        query = "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) t(i) ORDER BY i"
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            cursor.execute(query)
            stream = cursor.fetch_arrow_batches()
            self.assertEqual(next(stream).column(0).to_pylist(), list(range(1, 1025)))
            self.assertEqual(cursor.fetchone(), (1025,))
            self.assertEqual(next(stream).column(0).to_pylist(), list(range(1026, 2049)))
            self.assertEqual(cursor.fetchmany(2), [(2049,), (2050,)])
            self.assertEqual(next(stream).column(0).to_pylist(), [2051])
            self.assertEqual(list(stream), [])
            self.assertEqual(cursor.fetchall(), [])

    def test_binary_payloads_separated_by_nulls(self):
        # A skipped offset after a NULL corrupts the next binary write.
        query = (
            "SELECT CASE MOD(i, 5) WHEN 0 THEN X'0001ff' WHEN 2 THEN X'12131415' "
            "WHEN 3 THEN X'' END FROM UNNEST(SEQUENCE_ARRAY(0, 4104, 1)) t(i) ORDER BY i")
        expected = [b"\x00\x01\xff", None, b"\x12\x13\x14\x15", b"", None] * 821
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1025
            cursor.execute(query)
            batches = list(cursor.fetch_arrow_batches())
            for batch in batches:
                batch.validate(full=True)
            self.assertEqual([v for b in batches for v in b.column(0).to_pylist()], expected)
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), [(v,) for v in expected])

    def test_idle_arrow_stream_releases_yielded_batch(self):
        import gc

        import jpype

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        for buffered in (False, True):
            with self.subTest(buffered=buffered), self.conn.cursor() as cursor:
                cursor.arraysize = 1024
                extra = ", CAST(i AS DECIMAL(100, 2))" if buffered else ""
                cursor.execute(
                    f"SELECT i{extra} "
                    "FROM UNNEST(SEQUENCE_ARRAY(1, 1030, 1)) t(i) ORDER BY i")
                gc.collect()
                before = allocator.getAllocatedMemory()
                if buffered:
                    self.assertEqual(cursor.fetchone(), (1, Decimal(1)))
                stream = cursor.fetch_arrow_batches()
                batch = next(stream)
                start = 2 if buffered else 1
                self.assertEqual(batch.column(0).to_pylist(), list(range(start, 1025)))
                if buffered:
                    self.assertEqual(batch.schema.field(1).metadata[b"jdbc_precision"], b"100")
                self.assertGreater(allocator.getAllocatedMemory(), before)
                del batch
                gc.collect()
                self.assertEqual(allocator.getAllocatedMemory(), before)
                if buffered:
                    with self.assertRaisesRegex(ValueError, "cancel"):
                        stream.throw(ValueError("cancel"))
                else:
                    stream.close()
                self.assertIsNone(cursor._iter)
                self.assertEqual([row[0] for row in cursor.fetchmany(2)], [1025, 1026])
                rest = cursor.fetch_arrow_table()
                self.assertEqual(rest.column(0).to_pylist(), list(range(1027, 1031)))
                del rest

    def test_closing_arrow_stream_preserves_jdbc_position(self):
        from unittest.mock import patch

        for count in (1, 1027, 2051):
            with self.subTest(count=count), self.conn.cursor() as cursor:
                cursor.arraysize = 1024
                cursor.execute(
                    f"SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, {count}, 1)) t(i) ORDER BY i")
                stream = cursor.fetch_arrow_batches()
                first = next(stream)
                self.assertEqual(first.num_rows, min(count, 1024))
                if count == 1027:
                    self.assertEqual(cursor.fetchone(), (1025,))
                stream.close()
                self.assertIsNone(cursor._iter)
                start = 1026 if count == 1027 else 1025
                with patch("jaydebeapiarrow.cursor.convert_jdbc_rs_to_arrow_iterator",
                           side_effect=AssertionError("reopened result")):
                    rest = cursor.fetch_arrow_table()
                    self.assertEqual(rest.column(0).to_pylist(), list(range(start, count + 1)))
                    self.assertEqual(rest.schema, first.schema)
                    self.assertIsNone(cursor.fetchone())
                    self.assertEqual(cursor.fetchall(), [])
                    self.assertIsNone(cursor._iter)

    def test_unstarted_arrow_stream_does_not_consume_next_statement(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT 1 FROM (VALUES (0))")
            stream = cursor.fetch_arrow_batches()
            cursor.execute("SELECT 2 FROM (VALUES (0))")
            self.assertEqual(list(stream), [])
            self.assertEqual(cursor.fetchall(), [(2,)])

    def test_exhausted_result_retains_schema(self):
        from unittest.mock import patch

        with self.conn.cursor() as cursor:
            cursor.execute("SELECT 1 AS x, 'foo' AS x FROM (VALUES (0))")
            self.assertEqual(cursor.fetchone(), (1, "foo"))
            schema = cursor._iter._arrow_schema
            with patch("jaydebeapiarrow.cursor.convert_jdbc_rs_to_arrow_iterator",
                       side_effect=AssertionError("reopened exhausted result")):
                empty = cursor.fetch_arrow_table()
                self.assertEqual(empty.num_rows, 0)
                self.assertEqual(empty.schema, schema)
                self.assertIsNone(cursor.fetchone())
                self.assertEqual(cursor.fetchmany(), [])
                self.assertEqual(cursor.fetchall(), [])
                self.assertEqual(cursor.fetch_arrow_table().schema, schema)
            cursor.execute("SELECT 42 FROM (VALUES (0))")
            self.assertEqual(cursor.fetchall(), [(42,)])

    def test_bulk_after_fetchone_can_grow_the_window(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 40000, 1)) t(i) ORDER BY i")
            self.assertEqual(cursor.fetchone(), (1,))
            batches = list(cursor.fetch_arrow_batches())
        self.assertGreater(max(batch.num_rows for batch in batches), 1024)
        self.assertEqual([v for b in batches for v in b.column(0).to_pylist()],
                         list(range(2, 40001)))

    def test_odd_batch_sizes_and_text_buffer_growth(self):
        # End partial validity bytes on different bit boundaries. Force
        # repeated data reallocations while offsets and validity stay fixed.
        query = (
            "SELECT i, CASE WHEN MOD(i, 9) = 1 THEN NULL ELSE "
            "CAST(i AS BIGINT) + 9007199254740992 END, "
            "CASE WHEN MOD(i, 11) = 0 THEN NULL WHEN MOD(i, 13) = 0 THEN '' "
            "WHEN i IN (2, 38, 1026, 2051) THEN REPEAT('雪', 32769) "
            "ELSE CAST(i AS VARCHAR(8)) END "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 2059, 1)) t(i) ORDER BY i")
        expected = [
            (i, None if i % 9 == 1 else 9007199254740992 + i,
             None if i % 11 == 0 else "" if i % 13 == 0 else
             "雪" * 32769 if i in (2, 38, 1026, 2051) else str(i))
            for i in range(1, 2060)
        ]
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1025
            cursor.execute(query)
            batches = list(cursor.fetch_arrow_batches())
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), expected)
        self.assertEqual([b.num_rows for b in batches], [1025, 1025, 9])
        start = 0
        for batch in batches:
            batch.validate(full=True)
            rows = expected[start:start + batch.num_rows]
            for index, column in enumerate(batch.columns):
                values = [row[index] for row in rows]
                self.assertEqual(column.null_count, values.count(None))
                self.assertEqual(column.to_pylist(), values)
            start += batch.num_rows

    def test_small_reads_limit_large_values(self):
        payload = b"x" * 65536
        with self.conn.cursor() as cursor:
            for first in (1, 12):
                with self.subTest(first=first):
                    cursor.execute(
                        "SELECT i, CAST(? AS VARBINARY(65536)) "
                        "FROM UNNEST(SEQUENCE_ARRAY(1, 200, 1)) t(i) ORDER BY i", (payload,))
                    if first == 1:
                        self.assertEqual(cursor.fetchone(), (1, payload))
                    else:
                        self.assertEqual(cursor.fetchmany(first),
                                         [(i, payload) for i in range(1, first + 1)])
                    # The default window should stop at 8 MiB, even for fetchone.
                    self.assertLessEqual(len(cursor._buffer) + first, 128)
                    self.assertEqual(cursor.fetchall(),
                                     [(i, payload) for i in range(first + 1, 201)])

    def test_closing_one_stream_leaves_another_readable(self):
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            for close_older in (True, False):
                with self.subTest(close_older=close_older):
                    cursor.execute(
                        "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 4100, 1)) t(i) ORDER BY i")
                    older = cursor.fetch_arrow_batches()
                    self.assertEqual(next(older).column(0).to_pylist(), list(range(1, 1025)))
                    self.assertEqual(cursor.fetchone(), (1025,))
                    newer = cursor.fetch_arrow_batches()
                    self.assertEqual(next(newer).column(0).to_pylist(), list(range(1026, 2049)))
                    closing, reading = (older, newer) if close_older else (newer, older)
                    closing.close()
                    remaining = [x for batch in reading for x in batch.column(0).to_pylist()]
                    self.assertEqual(remaining, list(range(2049, 4101)))
                    self.assertEqual(cursor.fetchall(), [])
                    self.assertIsNone(cursor._iter)

    def test_failed_arrow_metadata_requires_new_statement(self):
        from unittest.mock import patch

        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            for sibling in (False, True):
                with self.subTest(sibling=sibling):
                    cursor.execute(
                        "SELECT i, CAST(i AS DECIMAL(100, 2)) "
                        "FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) t(i) ORDER BY i")
                    if sibling:
                        older = cursor.fetch_arrow_batches()
                        self.assertEqual(next(older).num_rows, 1024)
                    stream = cursor.fetch_arrow_batches()
                    fail = patch.object(cursor, "_jdbc_decimal_info",
                                        side_effect=ValueError("failed metadata"))
                    with fail, self.assertRaisesRegex(ValueError, "failed metadata"):
                        next(stream)
                    self.assertIsNone(cursor._iter)
                    self.assertIsNone(cursor._resume_plan)
                    if sibling:
                        self.assertEqual(list(older), [])
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        cursor.fetchone()
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        cursor.fetch_arrow_table()
                    cursor.execute("VALUES (42)")
                    self.assertEqual(cursor.fetchall(), [(42,)])

    def test_failed_fetch_requires_new_statement(self):
        from unittest.mock import patch

        # The worker can fail after another JDBC batch has already been read.
        # An incremental conversion can also have advanced the ResultSet.
        with self.conn.cursor() as cursor:
            cursor.arraysize = 8192
            for bulk in (True, False):
                with self.subTest(bulk=bulk):
                    cursor.execute(
                        "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 24576, 1)) t(i) ORDER BY i")
                    target = "lib.arrow_utils" if bulk else "cursor"
                    fail = patch(f"jaydebeapiarrow.{target}._batch_rows",
                                 side_effect=ValueError("failed conversion"))
                    with fail, self.assertRaisesRegex(ValueError, "failed conversion"):
                        if bulk:
                            cursor.fetchall()
                        else:
                            cursor.fetchone()
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        cursor.fetchone()
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        cursor.fetchmany(2)
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        cursor.fetchall()
                    with self.assertRaisesRegex(jaydebeapiarrow.ProgrammingError, "execute"):
                        next(cursor.fetch_arrow_batches())
                    cursor.execute("VALUES (42)")
                    self.assertEqual(cursor.fetchall(), [(42,)])

    def test_size_change_within_bulk_read(self):
        # The leading empty values must not make the following 64 KiB
        # values accumulate in a single 32,768-row vector.
        with self.conn.cursor() as cursor:
            for expr in ("s", "ARRAY[s]"):
                cursor.execute(
                    f"SELECT i, {expr} FROM (SELECT i, CASE WHEN i > 1024 THEN "
                    "REPEAT('x', 65536) END AS s FROM "
                    "UNNEST(SEQUENCE_ARRAY(1, 1234, 1)) AS t(i)) AS data ORDER BY i")
                ids = []
                sizes = []
                for batch in cursor.fetch_arrow_batches():
                    batch.validate(full=True)
                    ids.extend(batch.column(0).to_pylist())
                    sizes.append(batch.num_rows)
                self.assertEqual(ids, list(range(1, 1235)))
                self.assertGreaterEqual(len(sizes), 3)
                self.assertEqual(sizes[0], 1024)
                self.assertLessEqual(sizes[1], 128)

    def test_utf8_window_uses_encoded_width(self):
        # 64 characters take 192 bytes in UTF-8. A character count or a
        # row count alone would put all remaining values in one batch.
        text = "雪" * 64
        query = ("SELECT i, REPEAT('雪', 64) FROM "
                 "UNNEST(SEQUENCE_ARRAY(1, 12000, 1)) AS t(i) ORDER BY i")
        with self.conn.cursor() as cursor:
            cursor.execute(query)
            batches = list(cursor.fetch_arrow_batches())
            self.assertEqual(batches[0].num_rows, 1024)
            self.assertEqual(batches[1].num_rows, (1024 * 1024) // len(text.encode()))
            self.assertEqual([i for b in batches for i in b.column(0).to_pylist()],
                             list(range(1, 12001)))
            for batch in batches:
                batch.validate(full=True)
                self.assertEqual(batch.column(1).to_pylist(), [text] * batch.num_rows)

            # The adaptive target must not override an explicit window.
            cursor.arraysize = 8000
            cursor.execute(query)
            self.assertEqual([b.num_rows for b in cursor.fetch_arrow_batches()], [8000, 4000])

    def test_single_text_value_larger_than_window(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT i, REPEAT('x', 1048577) FROM "
                           "UNNEST(SEQUENCE_ARRAY(1, 11, 1)) t(i) ORDER BY i")
            batches = list(cursor.fetch_arrow_batches())
            # The next window must hold at least one row, even when the
            # measured string size exceeds the whole per-column target.
            # As on other exact boundaries, the last batch is empty.
            self.assertEqual([b.num_rows for b in batches], [8, 1, 1, 1, 0])
            self.assertEqual([i for b in batches for i in b.column(0).to_pylist()],
                             list(range(1, 12)))
            for batch in batches:
                batch.validate(full=True)
                if batch.num_rows:
                    self.assertEqual(len(batch.column(1)[0].as_py()), 1048577)

    def test_arrow_batch_bytes_validation_and_reset(self):
        with self.conn.cursor() as cursor:
            self.assertIsNone(cursor.arrow_batch_bytes)
            cursor.arrow_batch_bytes = 2**31 - 1
            for value in (True, False, "1024", 1024.0):
                with self.subTest(value=value), self.assertRaises(TypeError):
                    cursor.arrow_batch_bytes = value
            for value in (-1, 0, 2**31):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    cursor.arrow_batch_bytes = value
            self.assertEqual(cursor.arrow_batch_bytes, 2**31 - 1)
            cursor.arrow_batch_bytes = None
            self.assertIsNone(cursor.arrow_batch_bytes)

    def test_arrow_byte_target_before_first_wide_allocation(self):
        import gc

        import jpype

        alloc = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        columns = ", ".join(f"CAST(i AS BIGINT) AS n{k}" for k in range(24))
        query = f"SELECT {columns} FROM UNNEST(SEQUENCE_ARRAY(1, 103, 1)) t(i) ORDER BY i"
        gc.collect()
        before = alloc.getAllocatedMemory()
        with self.conn.cursor() as cursor:
            cursor.arraysize = 8192
            cursor.arrow_batch_bytes = 4096
            cursor.execute(query)
            stream = cursor.fetch_arrow_batches()
            first = next(stream)
            first.validate(full=True)
            self.assertGreater(first.num_rows, 0)
            self.assertLessEqual(first.nbytes, 4096)
            # Include padding and C Data structures. Preallocating a single
            # 1,024-row window would use more than 192 KiB for these fields.
            self.assertLess(alloc.getAllocatedMemory() - before, 64 * 1024)
            stream.close()
            self.assertEqual(cursor.fetchall(), [(i,) * 24 for i in range(first.num_rows + 1, 104)])
        self.assertEqual(first.column(23).to_pylist(), list(range(1, first.num_rows + 1)))
        del first
        gc.collect()
        self.assertEqual(alloc.getAllocatedMemory(), before)

    def test_arrow_byte_target_incremental_and_resume(self):
        query = "SELECT i FROM UNNEST(SEQUENCE_ARRAY(1, 4301, 1)) t(i) ORDER BY i"
        with self.conn.cursor() as cursor:
            cursor.execute(query)
            cursor.arrow_batch_bytes = 1024
            self.assertEqual(cursor.fetchone(), (1,))
            self.assertEqual(cursor.fetchmany(503), [(i,) for i in range(2, 505)])
            stream = cursor.fetch_arrow_batches()
            tail = next(stream)
            self.assertLessEqual(tail.num_rows, 256)
            self.assertEqual(tail.column(0).to_pylist(), list(range(505, 505 + tail.num_rows)))
            stream.close()
            # The open result keeps its byte target, including after a
            # cancelled stream. None restores fixed windows on the next query.
            cursor.arrow_batch_bytes = None
            rest = cursor.fetch_arrow_table()
            self.assertTrue(all(len(chunk) <= 256 for chunk in rest.column(0).chunks))
            self.assertEqual(rest.column(0).to_pylist(), list(range(505 + tail.num_rows, 4302)))
            cursor.arraysize = 1500
            for target in (None, 1024 * 1024):
                cursor.arrow_batch_bytes = target
                cursor.execute(query)
                self.assertEqual([b.num_rows for b in cursor.fetch_arrow_batches()],
                                 [1500, 1500, 1301])

    def test_oversize_arrow_row_preserves_offsets_and_other_rows(self):
        sql = (
            "SELECT i, CASE WHEN i = 5 THEN REPEAT('雪', 5000) WHEN MOD(i, 2) = 1 THEN '' END, "
            "CASE WHEN MOD(i, 3) = 1 THEN X'00ff' END, ARRAY[i, NULL] "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 33, 1)) t(i) ORDER BY i")
        expected = [(i, "雪" * 5000 if i == 5 else "" if i % 2 else None,
                     b"\x00\xff" if i % 3 == 1 else None, [i, None]) for i in range(1, 34)]
        with self.conn.cursor() as cursor:
            cursor.jdbc_fetch_size = 17
            for target in (1, 1024):
                cursor.arrow_batch_bytes = target
                cursor.execute(sql)
                batches = list(cursor.fetch_arrow_batches())
                for batch in batches:
                    batch.validate(full=True)
                if target == 1:
                    self.assertEqual(max(b.num_rows for b in batches), 1)
                else:
                    self.assertEqual(batches[0].column(0).to_pylist(), list(range(1, 6)))
                self.assertEqual(
                    [row for b in batches for row in zip(*(c.to_pylist() for c in b.columns))],
                    expected)
                cursor.execute(sql)
                self.assertEqual(cursor.fetchmany(12), expected[:12])
                self.assertEqual(cursor.fetchall(), expected[12:])

    def test_first_batch_of_very_wide_result(self):
        width = 300
        columns = ", ".join(f"i AS n{k}" for k in range(width))
        query = f"SELECT {columns} FROM UNNEST(SEQUENCE_ARRAY(1, 1080, 1)) t(i) ORDER BY i"
        with self.conn.cursor() as cursor:
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertLessEqual(max(map(len, table.column(0).chunks)) * width, 131072)
            self.assertEqual(table.column(width - 1).to_pylist(), list(range(1, 1081)))
            cursor.arraysize = 1024
            cursor.execute(query)
            self.assertEqual([b.num_rows for b in cursor.fetch_arrow_batches()], [1024, 56])

    def test_adaptive_bulk_batches(self):
        with self.conn.cursor() as cursor:
            suffix = "FROM UNNEST(SEQUENCE_ARRAY(1, 5000, 1)) AS t(i) ORDER BY i"
            cursor.execute(f"SELECT i {suffix}")
            narrow = list(cursor.fetch_arrow_batches())
            self.assertEqual([b.num_rows for b in narrow], [1024, 3976])

            # The same row count with large values should limit the next
            # batch by observed bytes. The target is approximate.
            cursor.execute(f"SELECT i, REPEAT('x', 4096) {suffix}")
            wide = list(cursor.fetch_arrow_batches())
            self.assertGreater(len(wide), len(narrow))
            self.assertEqual([v for batch in wide for v in batch.column(0).to_pylist()],
                             list(range(1, 5001)))
            for batch in wide:
                batch.validate(full=True)
                self.assertEqual(batch.column(1)[0].as_py(), "x" * 4096)

            cursor.arraysize = 1500
            cursor.execute(f"SELECT i {suffix}")
            self.assertEqual([b.num_rows for b in cursor.fetch_arrow_batches()],
                             [1500, 1500, 1500, 500])

    def test_arrow_after_partial_row_fetch_preserves_remainder(self):
        with self.conn.cursor() as cursor:
            query = ("SELECT i AS x, CAST(i AS VARCHAR(10)) AS x "
                     "FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) AS t(i) ORDER BY i")
            cursor.execute(query)
            self.assertEqual(cursor.fetchone(), (1, "1"))
            self.assertEqual(cursor.fetchmany(2), [(2, "2"), (3, "3")])
            table = cursor.fetch_arrow_table()
            self.assertEqual(table.column_names, ["X", "X"])
            self.assertEqual(table.column(0).to_pylist(), list(range(4, 2052)))
            self.assertEqual(table.column(1).to_pylist(), [str(i) for i in range(4, 2052)])

            # Closing an older Arrow generator must not discard a newer cursor.
            cursor.arraysize = 1024
            cursor.execute(query)
            stream = cursor.fetch_arrow_batches()
            held = next(stream)
            cursor.execute(query)
            self.assertEqual(cursor.fetchone(), (1, "1"))
            stream.close()
            self.assertEqual(held.column(0)[0].as_py(), 1)
            self.assertEqual(cursor.fetchall(), [(i, str(i)) for i in range(2, 2052)])


class HsqldbArrayTypeTest(unittest.TestCase):
    """Test ARRAY type support — reading and writing with multiple element types."""

    def setUp(self):
        self.conn = jaydebeapiarrow.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:arraytest',
            ['SA', ''])
        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE test_arrays ("
                "  id INT, "
                "  int_vals INT ARRAY, "
                "  str_vals VARCHAR(100) ARRAY, "
                "  bool_vals BOOLEAN ARRAY, "
                "  float_vals DOUBLE ARRAY)")
            cursor.execute(
                "INSERT INTO test_arrays VALUES ("
                "  1, "
                "  ARRAY[10, 20, 30], "
                "  ARRAY['foo', 'bar', 'baz'], "
                "  ARRAY[TRUE, FALSE, TRUE], "
                "  ARRAY[1.5, 2.5, 3.5])")

    def tearDown(self):
        with self.conn.cursor() as cursor:
            cursor.execute("DROP TABLE test_arrays IF EXISTS")
        self.conn.close()

    def test_empty_arrow_offsets(self):
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT CAST(id AS VARCHAR(20)), str_vals FROM test_arrays WHERE id < 0")
            batch = next(cursor.fetch_arrow_batches())
        self.assertEqual(batch.num_rows, 0)
        batch.validate(full=True)
        for array in (batch.column(0), batch.column(1).values):
            self.assertEqual(array.buffers()[1].to_pybytes()[:4], bytes(4))

    def test_small_byte_target_for_arrays(self):
        import gc

        import jpype

        allocator = jpype.JClass(
            "org.jaydebeapiarrow.extension.AllocatorSingleton").getExportAllocator()
        for expr in ("ARRAY[i,NULL]", "CAST(NULL AS INTEGER ARRAY)",
                     "ARRAY[CAST('ab' AS VARCHAR(10)),NULL]"):
            with self.subTest(expr=expr), self.conn.cursor() as cursor:
                fields = ", ".join(f"{expr} AS c{k}" for k in range(12))
                cursor.arrow_batch_bytes = 4096
                cursor.execute(f"SELECT {fields} FROM UNNEST(SEQUENCE_ARRAY(1,100,1)) t(i)")
                gc.collect()
                before = allocator.getAllocatedMemory()
                stream = cursor.fetch_arrow_batches()
                first = next(stream)
                first.validate(full=True)
                self.assertLess(first.nbytes, 4096)
                # Include allocator padding and the exported C Data records.
                self.assertLess(allocator.getAllocatedMemory() - before, 64 * 1024)
                self.assertEqual(first.num_rows + sum(b.num_rows for b in stream), 100)
                del first
                gc.collect()
                self.assertEqual(allocator.getAllocatedMemory(), before)

    def test_nullable_scalar_arrays_across_batches(self):
        query = (
            "SELECT ARRAY[CASE MOD(i,2) WHEN 1 THEN TRUE ELSE FALSE END,NULL,FALSE], "
            "ARRAY[CAST(i AS DOUBLE),NULL,CAST(0 AS DOUBLE)], "
            "ARRAY[CAST('' AS VARCHAR(12)), NULL, CAST('雪' AS VARCHAR(12))], "
            "CASE WHEN MOD(i, 3)=0 THEN NULL ELSE ARRAY[CAST(i AS BIGINT),NULL] END "
            "FROM UNNEST(SEQUENCE_ARRAY(1,4105,1)) t(i) ORDER BY i")
        expected = [
            ([i % 2 == 1, None, False], [float(i), None, 0.0], ["", None, "雪"],
             [i, None] if i % 3 else None)
            for i in range(1, 4106)
        ]
        with self.conn.cursor() as cursor:
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), expected)

    def test_array_fallback(self):
        """Read JDBC values for null-blind, incompatible or unsupported array representations."""
        import jpype

        from jaydebeapiarrow.lib.arrow_utils import (
            _next_record_batch,
            convert_jdbc_rs_to_arrow_iterator,
        )
        for mode in ("primitive", "mixed", "unsupported", "base_type", "broken"):
            with self.subTest(mode=mode), self.conn.cursor() as cursor:
                cursor.execute(
                    "VALUES (ARRAY[CAST(1 AS INT),NULL,0], "
                    "ARRAY[CAST('é😃' AS VARCHAR(20)),NULL,''], "
                    "ARRAY[FALSE,NULL,TRUE], "
                    "ARRAY[CAST(-2 AS DOUBLE),NULL,CAST(0 AS DOUBLE)])")
                rs = cursor._rs
                released, streamed = [], []

                def get_array(column, rs=rs, mode=mode, released=released, streamed=streamed):
                    array = rs.getArray(column)

                    def nested():
                        streamed.append(column)
                        return array.getResultSet()

                    def materialize():
                        if mode == "primitive":
                            return jpype.JArray(jpype.JInt)([2, 0, 42])
                        if mode == "mixed":
                            return jpype.JArray(jpype.JObject)(
                                [None, jpype.java.math.BigDecimal("1.23")])
                        if mode == "unsupported":
                            raise jpype.java.sql.SQLFeatureNotSupportedException(
                                "JDBC array unavailable")
                        if mode == "broken":
                            raise jpype.java.sql.SQLException("connection lost", "08006")
                        return array.getArray()

                    def base_type():
                        if mode == "base_type":
                            raise jpype.java.sql.SQLException("base type unavailable", "0A000")
                        return array.getBaseType()

                    def release():
                        released.append(column)
                        array.free()

                    return jpype.JProxy("java.sql.Array", {
                        "getArray": materialize, "getBaseType": base_type,
                        "getResultSet": nested, "free": release,
                    })

                methods = {name: getattr(rs, name) for name in (
                    "wasNull", "next", "getMetaData", "getStatement", "close")}
                proxy = jpype.JProxy("java.sql.ResultSet", {**methods, "getArray": get_array})
                with convert_jdbc_rs_to_arrow_iterator(proxy) as it:
                    if mode == "broken":
                        with self.assertRaisesRegex(jaydebeapiarrow.Error, "connection lost"):
                            _next_record_batch(it)
                        self.assertEqual(released, [1])
                        self.assertEqual(streamed, [])
                        continue
                    batch = _next_record_batch(it)
                    batch.validate(full=True)
                self.assertEqual([column[0].as_py() for column in batch.columns], [
                    [1, None, 0], ["é😃", None, ""], [False, None, True], [-2.0, None, 0.0],
                ])
                self.assertEqual(released, [1, 2, 3, 4])
                self.assertEqual(streamed, [2] if mode == "base_type" else [1, 2, 3, 4])

    def test_incompatible_array_class_uses_nested_result_once_per_row(self):
        """A typed vendor array can skip repeated full materialization."""
        import jpype

        from jaydebeapiarrow.lib.arrow_utils import (
            _next_record_batch,
            convert_jdbc_rs_to_arrow_iterator,
        )

        materialized = []
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT ARRAY[i, NULL] FROM UNNEST(SEQUENCE_ARRAY(1, 5, 1)) t(i)")
            rs = cursor._rs

            def get_array(column):
                array = rs.getArray(column)

                def load():
                    materialized.append(column)
                    return jpype.JArray(jpype.java.math.BigDecimal)(
                        [jpype.java.math.BigDecimal("1.0"), None])

                return jpype.JProxy("java.sql.Array", {
                    "getArray": load, "getResultSet": array.getResultSet, "free": array.free,
                })

            methods = {name: getattr(rs, name) for name in (
                "wasNull", "next", "getMetaData", "getStatement", "close")}
            proxy = jpype.JProxy("java.sql.ResultSet", {**methods, "getArray": get_array})
            with convert_jdbc_rs_to_arrow_iterator(proxy) as it:
                batch = _next_record_batch(it)
                batch.validate(full=True)
            self.assertEqual(batch.column(0).to_pylist(), [[i, None] for i in range(1, 6)])
            self.assertEqual(materialized, [1])

    def test_array_locators_released(self):
        """Free every SQL array, including arrays whose nested cursor fails."""
        import jpype

        from jaydebeapiarrow.lib.arrow_utils import (
            _next_record_batch,
            convert_jdbc_rs_to_arrow_iterator,
        )

        released = []
        handles = []
        for fail in (False, True):
            with self.conn.cursor() as cursor:
                cursor.execute(
                    "VALUES (ARRAY[1,NULL], ARRAY[CAST('abc' AS VARCHAR(20)),NULL], "
                    "ARRAY[FALSE,NULL], "
                    "ARRAY[CAST(1.23 AS DECIMAL(10,2)),NULL], "
                    "ARRAY[TIMESTAMP '2020-02-03 04:05:06',NULL])")
                rs = cursor._rs

                def get_array(column, rs=rs, fail=fail):
                    array = rs.getArray(column)

                    def nested():
                        if fail and column == 5:
                            raise jpype.java.sql.SQLException("array read failed")
                        return array.getResultSet()

                    def release():
                        released.append(column)
                        array.free()

                    handle = jpype.JProxy("java.sql.Array", {
                        "getBaseType": array.getBaseType, "getArray": array.getArray,
                        "getResultSet": nested, "free": release,
                    })
                    handles.append(handle)
                    return handle

                methods = {name: getattr(rs, name) for name in (
                    "wasNull", "next", "getMetaData", "getStatement", "close")}
                proxy = jpype.JProxy("java.sql.ResultSet", {**methods, "getArray": get_array})
                released.clear()
                with convert_jdbc_rs_to_arrow_iterator(proxy) as it:
                    if fail:
                        with self.assertRaisesRegex(jaydebeapiarrow.Error, "array read failed"):
                            _next_record_batch(it)
                    else:
                        batch = _next_record_batch(it)
                        batch.validate(full=True)
                self.assertEqual(released, [1, 2, 3, 4, 5])

    def test_read_integer_array(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT int_vals FROM test_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], [10, 20, 30])

    def test_read_varchar_array(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT str_vals FROM test_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], ["foo", "bar", "baz"])

    def test_read_boolean_array(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT bool_vals FROM test_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], [True, False, True])

    def test_read_float_array(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT float_vals FROM test_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], [1.5, 2.5, 3.5])

    def test_bind_string_list(self):
        with self.conn.cursor() as cursor:
            cursor.execute(
                "INSERT INTO test_arrays (id, str_vals) VALUES (?, ?)",
                (2, ["one", "two"]))
            cursor.execute("SELECT str_vals FROM test_arrays WHERE id = 2")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], ["one", "two"])

    def test_bind_int_list(self):
        with self.conn.cursor() as cursor:
            cursor.execute(
                "INSERT INTO test_arrays (id, int_vals) VALUES (?, ?)",
                (3, [100, 200]))
            cursor.execute("SELECT int_vals FROM test_arrays WHERE id = 3")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], [100, 200])

    def test_read_multiple_array_columns(self):
        """Multiple ARRAY columns in a single row."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT int_vals, str_vals FROM test_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], [10, 20, 30])
        self.assertEqual(result[1], ["foo", "bar", "baz"])

    def test_retained_batches_with_duplicate_labels(self):
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            cursor.execute(
                "SELECT i AS x, CAST(i AS VARCHAR(12)) AS x, ARRAY[i, i+1] "
                "FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) AS t(i) ORDER BY i")
            batches = list(cursor.fetch_arrow_batches())
            cursor.execute("SELECT str_vals FROM test_arrays")
            self.assertEqual(cursor.fetchall(), [(["foo", "bar", "baz"],)])

        self.assertEqual([b.num_rows for b in batches], [1024, 1024, 3])
        for batch, first in zip(batches, [1, 1025, 2049]):
            batch.validate(full=True)
            self.assertEqual(batch.schema.names[:2], ["X", "X"])
            self.assertEqual(batch.column(0)[0].as_py(), first)
            self.assertEqual(batch.column(1)[0].as_py(), str(first))
            self.assertEqual(batch.column(2)[0].as_py(), [first, first + 1])

    def test_timestamp_array_microseconds_and_utc_offsets(self):
        from datetime import datetime, timezone

        sql = (
            "SELECT ARRAY[TIMESTAMP '2000-02-29 01:02:03.123456', NULL], "
            "ARRAY[TIMESTAMP '2000-02-29 01:02:03.123456+02:00', NULL], "
            "TIMESTAMP '2000-02-29 01:02:03.123456-07:00' "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 2051, 1)) AS t(i)")
        expected = (
            [datetime(2000, 2, 29, 1, 2, 3, 123456), None],
            [datetime(2000, 2, 28, 23, 2, 3, 123456, tzinfo=timezone.utc), None],
            datetime(2000, 2, 29, 8, 2, 3, 123456, tzinfo=timezone.utc),
        )
        with self.conn.cursor() as cursor:
            cursor.execute(sql)
            self.assertEqual(cursor.fetchall(), [expected] * 2051)
            cursor.execute(sql)
            batches = list(cursor.fetch_arrow_batches())
        self.assertGreater(len(batches), 1)
        self.assertEqual(sum(batch.num_rows for batch in batches), 2051)
        for batch in batches:
            batch.validate(full=True)
            for column, value in zip(batch.columns, expected):
                self.assertEqual(column.to_pylist(), [value] * batch.num_rows)

    def test_integer_arrays_keep_nulls_and_large_values(self):
        query = (
            "SELECT CASE MOD(i,4) WHEN 0 THEN CAST(NULL AS INTEGER ARRAY) "
            "WHEN 1 THEN CAST(ARRAY[] AS INTEGER ARRAY) "
            "WHEN 2 THEN ARRAY[CAST(NULL AS INT),CAST(NULL AS INT)] "
            "ELSE ARRAY[0,1,CAST(NULL AS INT)] END AS a, "
            "ARRAY[CAST(9007199254740992 + i AS BIGINT), "
            "CAST(NULL AS BIGINT), CAST(-i AS BIGINT)] AS b "
            "FROM UNNEST(SEQUENCE_ARRAY(1, 4101, 1)) AS t(i) ORDER BY i")
        kinds = (None, [], [None, None], [0, 1, None])
        expected = [(kinds[i % 4], [2**53 + i, None, -i]) for i in range(1, 4102)]
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1025
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), expected)
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
        table.validate(full=True)
        self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)

    def test_int_array_arrow_paths(self):
        """ARRAY columns work on the Arrow-native paths via the C Data
        Interface (issue #125: the pa.jvm bridge rejected ListVector)."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT int_vals FROM test_arrays WHERE id = 1")
            table = cursor.fetch_arrow_table()
            self.assertTrue(pa.types.is_list(table.schema.field(0).type))
            self.assertEqual(table.column(0).to_pylist(), [[10, 20, 30]])

            cursor.execute("SELECT int_vals FROM test_arrays WHERE id = 1")
            batch = next(cursor.fetch_arrow_batches())
            self.assertEqual(batch.column(0).to_pylist(), [[10, 20, 30]])


class HsqldbDecimalArrayTest(unittest.TestCase):
    """DECIMAL ARRAY columns ride the unbounded-decimal string fallback:
    element precision/scale are unknowable from ResultSetMetaData, so
    elements transfer as utf8 strings and are rebuilt as Decimal on the
    Python side (issue #121). Previously any DECIMAL ARRAY column failed
    the whole query with IllegalArgumentException."""

    BIG = ('1234567890123456789012345678901234567890'
           '1234567890123456789012345678901234567890')  # 82 digits > 76

    def setUp(self):
        self.conn = jaydebeapiarrow.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:decarraytest',
            ['SA', ''])
        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE test_dec_arrays ("
                "  id INT, "
                "  dec_vals DECIMAL(20,4) ARRAY, "
                "  unbounded_vals DECIMAL ARRAY)")
            cursor.execute(
                "INSERT INTO test_dec_arrays VALUES ("
                "  1, "
                "  ARRAY[1.50, 2.25], "
                "  ARRAY[10, 20])")
            cursor.execute(
                "INSERT INTO test_dec_arrays VALUES ("
                f"  2, ARRAY[99.9999], ARRAY[{self.BIG}])")
            cursor.execute("INSERT INTO test_dec_arrays VALUES (3, NULL, NULL)")
            cursor.execute(
                "INSERT INTO test_dec_arrays VALUES (4, ARRAY[NULL, 5.5000], NULL)")

    def tearDown(self):
        with self.conn.cursor() as cursor:
            cursor.execute("DROP TABLE test_dec_arrays IF EXISTS")
        self.conn.close()

    def test_decimal_array_elements_are_decimal(self):
        """Fractional elements round-trip exactly, with scale preserved."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals FROM test_dec_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertIsInstance(result[0], list)
        self.assertEqual(result[0], [Decimal('1.5000'), Decimal('2.2500')])
        self.assertTrue(all(isinstance(v, Decimal) for v in result[0]))

    def test_unbounded_decimal_array_small_values(self):
        """A bare DECIMAL ARRAY no longer fails the query; elements come
        back as Decimal (HSQLDB stores bare DECIMAL elements at scale 0)."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT unbounded_vals FROM test_dec_arrays WHERE id = 1")
            result = cursor.fetchone()
        self.assertEqual(result[0], [Decimal('10'), Decimal('20')])

    def test_unbounded_decimal_array_beyond_decimal256(self):
        """Elements beyond decimal256's 76 digits ride the string fallback
        and are restored to exact Decimals."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT unbounded_vals FROM test_dec_arrays WHERE id = 2")
            result = cursor.fetchone()
        self.assertEqual(result[0], [Decimal(self.BIG)])

    def test_null_array_and_null_elements(self):
        """NULL arrays stay None; NULL elements inside arrays stay None."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals, unbounded_vals FROM test_dec_arrays "
                "WHERE id IN (3, 4) ORDER BY id")
            nulls, with_null_element = cursor.fetchall()
        self.assertIsNone(nulls[0])
        self.assertIsNone(nulls[1])
        self.assertEqual(with_null_element[0], [None, Decimal('5.5000')])

    def test_fetchall_decimal_array(self):
        """fetchall restores Decimal elements across every row."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals FROM test_dec_arrays WHERE id = 1")
            rows = cursor.fetchall()
        self.assertEqual(rows, [( [Decimal('1.5000'), Decimal('2.2500')], )])

    def test_decimal_array_arrow_table_casts_to_decimal256(self):
        """fetch_arrow_table returns list<decimal256> for decimal arrays
        whose elements fit, with jdbc metadata attached (issue #125)."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals FROM test_dec_arrays WHERE id = 1")
            table = cursor.fetch_arrow_table()
        field = table.schema.field(0)
        self.assertTrue(pa.types.is_list(field.type))
        self.assertTrue(pa.types.is_decimal256(field.type.value_type))
        self.assertEqual(field.metadata.get(b"jdbc_type"), b"DECIMAL ARRAY")
        self.assertEqual(
            table.column(0).to_pylist(),
            [[Decimal('1.5000'), Decimal('2.2500')]])

    def test_decimal_array_arrow_batches_keep_utf8_elements(self):
        """Raw batches expose the fallback as list<utf8> plus jdbc
        metadata, so consumers can cast deliberately (issue #125)."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals FROM test_dec_arrays WHERE id = 1")
            batch = next(cursor.fetch_arrow_batches())
        field = batch.schema.field(0)
        self.assertTrue(pa.types.is_list(field.type))
        self.assertTrue(pa.types.is_string(field.type.value_type))
        self.assertEqual(field.metadata.get(b"jdbc_type"), b"DECIMAL ARRAY")
        self.assertEqual(batch.column(0).to_pylist(), [["1.5000", "2.2500"]])

    def test_beyond_decimal256_array_stays_utf8_in_table(self):
        """Elements beyond 76 digits keep utf8 elements in fetch_arrow_table
        (same contract as singular fallback columns)."""
        import pyarrow as pa
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT unbounded_vals FROM test_dec_arrays WHERE id = 2")
            table = cursor.fetch_arrow_table()
        field = table.schema.field(0)
        self.assertTrue(pa.types.is_list(field.type))
        self.assertTrue(pa.types.is_string(field.type.value_type))
        self.assertEqual(table.column(0).to_pylist(), [[self.BIG]])

    def test_decimal_array_multi_batch_zero_copy_integrity(self):
        """Batches are imported zero-copy over the C Data Interface;
        earlier batches must stay intact while later ones stream (#125)."""
        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE t_dec_mb (id INT, dec_vals DECIMAL(20,4) ARRAY)")
            # Force multiple batches even with the larger bulk-read default.
            cursor.arraysize = 1024
            for i in range(2100):
                cursor.execute(
                    "INSERT INTO t_dec_mb VALUES (?, "
                    "ARRAY[CAST(? AS DECIMAL(20,4)), "
                    "CAST(? AS DECIMAL(20,4))])",
                    (i, Decimal(i) / 4, Decimal(i) + Decimal('0.5')))
            cursor.execute("SELECT id, dec_vals FROM t_dec_mb ORDER BY id")
            table = cursor.fetch_arrow_table()
        self.assertEqual(table.num_rows, 2100)
        self.assertEqual(table.column(1).num_chunks, 3)
        values = table.column(1).to_pylist()
        for i in (0, 1, 1023, 1024, 2047, 2048, 2099):
            self.assertEqual(
                values[i], [Decimal(i) / 4, Decimal(i) + Decimal('0.5')])

    def test_decimal_array_fetch_df(self):
        """fetch_df rebuilds Decimal elements inside list columns."""
        try:
            import pandas  # noqa: F401
        except ImportError:
            self.skipTest("pandas not installed")
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT dec_vals FROM test_dec_arrays WHERE id = 1")
            df = cursor.fetch_df()
        # pandas 3 stores list cells as object ndarrays; compare as lists
        self.assertEqual(
            list(df.iloc[0, 0]), [Decimal('1.5000'), Decimal('2.2500')])

    def test_beyond_decimal256_array_fetch_df(self):
        """fetch_df rebuilds Decimal elements even when they exceed
        decimal256 and stay utf8 through the table cast (#121). to_pandas()
        hands list cells back as ndarrays, which the rebuild must handle."""
        try:
            import pandas  # noqa: F401
        except ImportError:
            self.skipTest("pandas not installed")
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT unbounded_vals FROM test_dec_arrays WHERE id = 2")
            df = cursor.fetch_df()
        cell = df.iloc[0, 0]
        self.assertEqual(list(cell), [Decimal(self.BIG)])
        self.assertTrue(
            all(isinstance(e, Decimal) for e in cell),
            f"elements must be Decimal, got {[type(e).__name__ for e in cell]}")


class HsqldbFetchPerformanceTest(unittest.TestCase):
    """Relative speed vs the row-by-row JPype path (original jaydebeapi),
    on small in-memory tables: only the ratio is asserted, never an
    absolute duration, so the result is machine-independent. Required
    speedups sit far below the measured ones (~5.5-7x mixed columns,
    ~3-4x high-precision fallback) so CI jitter cannot flip them.
    """

    ROWS = 10000
    REPS = 3
    REQUIRED_SPEEDUP = 2.0
    # The fallback column's floor under load is much closer to the
    # threshold than the mixed-column one, so demand less of it.
    REQUIRED_SPEEDUP_HIGH_PRECISION = 1.2

    HP_VALUE = ('123.4567890123456789012345678901234567890'
                '123456789012345678901234')

    @classmethod
    def setUpClass(cls):
        if jaydebeapi is None:
            raise unittest.SkipTest(
                'original jaydebeapi is not installed; install it to run '
                'the performance regression tests')
        cls.conn = jaydebeapiarrow.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:perftest',
            ['SA', ''])
        # Same in-memory DB through the row-by-row library, reusing the
        # running JVM.
        cls.legacy_conn = jaydebeapi.connect(
            'org.hsqldb.jdbcDriver', 'jdbc:hsqldb:mem:perftest', ['SA', ''])
        with cls.conn.cursor() as cursor:
            cursor.execute(
                'CREATE TABLE perf_mixed ('
                'id BIGINT, int_val INT, double_val DOUBLE, '
                'str_val VARCHAR(64), dec_val NUMERIC(20, 4))')
            cursor.execute(
                'INSERT INTO perf_mixed VALUES ('
                "1, 42, 3.14, 'the quick brown fox jumps', 12345.6789)")
            cls._double_rows(cursor, 'perf_mixed',
                             ('id', 'int_val', 'double_val',
                              'str_val', 'dec_val'), cls.ROWS)
            cursor.execute('CREATE TABLE perf_hp (id BIGINT, val NUMERIC(1000, 64))')
            cursor.execute(f'INSERT INTO perf_hp VALUES (1, {cls.HP_VALUE})')
            cls._double_rows(cursor, 'perf_hp', ('id', 'val'), cls.ROWS)

    @classmethod
    def tearDownClass(cls):
        with cls.conn.cursor() as cursor:
            cursor.execute('DROP TABLE perf_mixed IF EXISTS')
            cursor.execute('DROP TABLE perf_hp IF EXISTS')
        cls.conn.close()
        cls.legacy_conn.close()

    @staticmethod
    def _double_rows(cursor, table, columns, target):
        """Grow `table` to `target` rows by repeated INSERT..SELECT doubling."""
        count = 1
        while count < target:
            step = min(count, target - count)
            select_list = ', '.join(
                f'{col} + {count}' if col == 'id' else col
                for col in columns)
            cursor.execute(
                f'INSERT INTO {table} SELECT {select_list} FROM {table} '
                f'WHERE id <= {step}')
            count += step

    def _fetchall(self, connection, table):
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT * FROM {table}')
            return cursor.fetchall()

    @staticmethod
    def _best_of_ms(fetch, reps):
        """Fastest of `reps` timed calls, in milliseconds, plus the result."""
        best_ms = None
        rows = None
        for _ in range(reps):
            start = time.perf_counter()
            rows = fetch()
            elapsed = (time.perf_counter() - start) * 1000.0
            best_ms = elapsed if best_ms is None else min(best_ms, elapsed)
        return best_ms, rows

    def _assert_faster(self, table, required_speedup):
        """Assert fetchall() through Arrow stays ahead of jaydebeapi on
        identical data."""
        # Warmup: class loading and JIT otherwise dominate the first run.
        self._fetchall(self.conn, table)
        self._fetchall(self.legacy_conn, table)

        # A load spike on the runner can distort one round; measure twice
        # and keep the best ratio before declaring a regression.
        speedup = 0.0
        arrow_rows = None
        for _ in range(2):
            arrow_ms, arrow_rows = self._best_of_ms(
                lambda: self._fetchall(self.conn, table), self.REPS)
            legacy_ms, legacy_rows = self._best_of_ms(
                lambda: self._fetchall(self.legacy_conn, table), self.REPS)
            speedup = max(speedup, legacy_ms / arrow_ms)

        self.assertEqual(len(arrow_rows), self.ROWS)
        self.assertEqual(len(legacy_rows), self.ROWS)
        # Compare only columns where jaydebeapi returns Python natives;
        # its NUMERIC converter degrades scaled values to doubles.
        for arrow_row, legacy_row in zip(arrow_rows[:1] + arrow_rows[-1:],
                                         legacy_rows[:1] + legacy_rows[-1:]):
            self.assertEqual(arrow_row[0], legacy_row[0])

        self.assertGreaterEqual(
            speedup, required_speedup,
            'Arrow fetchall() lost its speedup over the JPype row-by-row '
            f'path (best of two rounds: {speedup:.2f}x)')
        return arrow_rows

    def test_fetchall_faster_than_jaydebeapi(self):
        """fetchall() must stay well ahead of the row-by-row path on
        typical mixed-column data."""
        arrow_rows = self._assert_faster('perf_mixed', self.REQUIRED_SPEEDUP)
        self.assertEqual(arrow_rows[0][3], 'the quick brown fox jumps')
        self.assertEqual(arrow_rows[0][4], Decimal('12345.6789'))

    def test_high_precision_decimal_fetch_faster_than_jaydebeapi(self):
        """The issue #119 string fallback must stay faster than the
        row-by-row path it replaces."""
        arrow_rows = self._assert_faster(
            'perf_hp', self.REQUIRED_SPEEDUP_HIGH_PRECISION)
        self.assertEqual(arrow_rows[0][1], Decimal(self.HP_VALUE))

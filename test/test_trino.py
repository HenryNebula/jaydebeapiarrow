
import os
import unittest
from decimal import Decimal

import jaydebeapiarrow

try:
    from test._base import _THIS_DIR, IntegrationTestBase
except ImportError:
    from _base import _THIS_DIR, IntegrationTestBase


class TrinoTest(IntegrationTestBase, unittest.TestCase):

    def connect(self):

        import jpype

        host = os.environ.get("JY_TRINO_HOST", "localhost")
        port = os.environ.get("JY_TRINO_PORT", "18080")
        user = os.environ.get("JY_TRINO_USER", "test")

        driver, url, driver_args = (
            'io.trino.jdbc.TrinoDriver',
            f'jdbc:trino://{host}:{port}/memory/default',
            {'user': user}
        )

        try:
            db, conn = jaydebeapiarrow, self._quiet_connect(
                driver, url, driver_args)
        except jpype.JException:
            self.fail("Can not connect with Trino. Please check if the instance is up and running.")
        else:
            return db, conn

    def setUpSql(self):
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'create_trino.sql'))
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'insert_trino.sql'))

    def tearDown(self):
        with self.conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS ACCOUNT")
            cursor.execute("DROP TABLE IF EXISTS NUMERIC_TEST")
            cursor.execute("DROP TABLE IF EXISTS NUMERIC_COMBO")
        self.conn.close()

    def test_execute_reset_description_without_execute_result(self):
        """Trino memory connector does not support DELETE."""
        self.skipTest("Trino memory connector does not support modifying table rows")

    def test_boxed_array_fields(self):
        """Trino supplies boxed values but has no nested JDBC result set."""
        from datetime import date

        import pyarrow as pa

        sql = (
            "SELECT IF(i % 3 = 0, NULL, IF(i % 3 = 1, ARRAY[CAST(i AS INTEGER),NULL], "
            "CAST(ARRAY[] AS ARRAY(INTEGER)))), "
            "ARRAY[BIGINT '9223372036854775807',NULL,BIGINT '-1'], "
            "ARRAY[TINYINT '-128',NULL,TINYINT '127'], "
            "ARRAY[SMALLINT '-32768',NULL,SMALLINT '32767'], "
            "ARRAY[REAL '1.25',NULL], ARRAY[DOUBLE '-2.5',NULL], "
            "ARRAY[TRUE,NULL,FALSE], ARRAY['雪',NULL,''], "
            "ARRAY[X'0080FF',NULL,X''], "
            "ARRAY[DATE '1969-12-31', NULL, DATE '2000-02-29'], "
            "ARRAY[DECIMAL '9007199254740993.25',NULL,DECIMAL '0.00'] "
            "FROM UNNEST(sequence(1, 2051)) t(i) ORDER BY i")
        values = (
            [2**63 - 1, None, -1], [-128, None, 127], [-32768, None, 32767],
            [1.25, None], [-2.5, None], [True, None, False], ["雪", None, ""],
            [b"\x00\x80\xff", None, b""], [date(1969, 12, 31), None, date(2000, 2, 29)],
            [Decimal("9007199254740993.25"), None, Decimal("0.00")],
        )
        expected = [([None, [i, None], []][i % 3], *values) for i in range(1, 2052)]
        with self.conn.cursor() as cursor:
            cursor.arraysize = 1024
            cursor.execute(sql)
            self.assertEqual(cursor.fetchall(), expected)
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(table.column(1).type, pa.list_(pa.int64()))
            self.assertEqual(table.column(4).type, pa.list_(pa.float32()))
            self.assertEqual(table.column(8).type, pa.list_(pa.binary()))
            self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)

    def test_numeric_types(self):
        """Trino memory connector does not support INSERT INTO ... VALUES — use CTAS instead."""
        with self.conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS NUMERIC_TEST")
            cursor.execute(
                "CREATE TABLE NUMERIC_TEST AS "
                "SELECT 1 AS ID, CAST(NULL AS DECIMAL(10, 2)) AS NUM_COL "
                "UNION ALL "
                "SELECT 2, CAST(99.99 AS DECIMAL(10, 2)) "
                "UNION ALL "
                "SELECT 3, CAST(100.00 AS DECIMAL(10, 2))")
            cursor.execute("SELECT NUM_COL FROM NUMERIC_TEST ORDER BY ID")
            result = cursor.fetchall()
        self.assertEqual(len(result), 3)
        self.assertIsNone(result[0][0])
        self.assertEqual(result[1][0], Decimal('99.99'))
        self.assertEqual(result[2][0], Decimal('100.00'))

    def test_numeric_precision_scale_combos(self):
        """Trino memory connector does not support INSERT — use CTAS instead."""
        with self.conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS NUMERIC_COMBO")
            cursor.execute(
                "CREATE TABLE NUMERIC_COMBO AS "
                "SELECT 1 AS ID, "
                "CAST(12345.67 AS DECIMAL(10, 2)) AS DEC_S2, "
                "CAST(12345.6789 AS DECIMAL(15, 4)) AS DEC_S4, "
                "CAST(987654321012345678 AS DECIMAL(18, 0)) AS DEC_S0, "
                "CAST(0.12345 AS DECIMAL(5, 5)) AS DEC_PES, "
                "CAST(99.99 AS DECIMAL(10, 2)) AS NUM_S2, "
                "CAST(42 AS DECIMAL(10, 0)) AS NUM_S0, "
                "CAST(12345.6789 AS DECIMAL(15, 4)) AS NUM_S4, "
                "CAST(0.1234 AS DECIMAL(4, 4)) AS NUM_PES, "
                "CAST(-99.99 AS DECIMAL(10, 2)) AS NUM_NEG")
            cursor.execute("SELECT DEC_S2, DEC_S4, DEC_S0, DEC_PES, "
                           "NUM_S2, NUM_S0, NUM_S4, NUM_PES, NUM_NEG "
                           "FROM NUMERIC_COMBO ORDER BY ID")
            result = cursor.fetchone()
        self.assertEqual(result[0], Decimal('12345.67'))
        self.assertEqual(result[1], Decimal('12345.6789'))
        self.assertEqual(result[2], Decimal('987654321012345678'))
        self.assertEqual(result[3], Decimal('0.12345'))
        self.assertEqual(result[4], Decimal('99.99'))
        self.assertEqual(result[5], Decimal('42'))
        self.assertEqual(result[6], Decimal('12345.6789'))
        self.assertEqual(result[7], Decimal('0.1234'))
        self.assertEqual(result[8], Decimal('-99.99'))

    def test_timestamp_subsecond_leading_zeros(self):
        """Trino's JDBC driver truncates sub-second precision."""
        self.skipTest("Trino JDBC driver truncates sub-second precision")

    def test_timestamp_microsecond_precision(self):
        """Trino's JDBC driver does not support getObject(_, LocalDateTime.class)."""
        self.skipTest("Trino JDBC driver cannot convert TIMESTAMP to LocalDateTime")

    def test_binary_non_utf8_roundtrip(self):
        """Trino memory connector does not support VARBINARY in CTAS for non-UTF-8 bytes."""
        self.skipTest("Trino memory connector does not support VARBINARY round-trip via CTAS")

    def test_varchar_non_ascii_roundtrip(self):
        """Trino memory connector does not support INSERT INTO ... VALUES."""
        self.skipTest("Trino memory connector does not support INSERT INTO ... VALUES")

    def test_timestamp_utc_roundtrip_no_timezone_shift(self):
        """Trino memory connector does not support INSERT INTO ... VALUES."""
        self.skipTest("Trino memory connector does not support INSERT INTO ... VALUES")

    def test_varchar_columns_return_data(self):
        """Trino memory connector does not support INSERT INTO ... VALUES."""
        self.skipTest("Trino memory connector does not support INSERT INTO ... VALUES")

    def test_commit_with_autocommit_disabled(self):
        self.skipTest("Trino memory connector does not support transactions")

    def test_commit_with_autocommit_enabled(self):
        self.skipTest("Trino memory connector does not support transactions")

    def test_rollback_with_autocommit_disabled(self):
        self.skipTest("Trino memory connector does not support transactions")

    def test_rollback_with_autocommit_enabled(self):
        self.skipTest("Trino memory connector does not support transactions")

    def test_lastrowid_populated_for_identity_column(self):
        self.skipTest("Trino does not support identity/auto-increment columns")

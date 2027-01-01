
import os
import unittest

import jaydebeapiarrow

try:
    from test._base import _THIS_DIR, IntegrationTestBase
except ImportError:
    from _base import _THIS_DIR, IntegrationTestBase


class MySQLTest(IntegrationTestBase, unittest.TestCase):

    def connect(self, **options):

        import jpype

        host = os.environ.get("JY_MYSQL_HOST", "localhost")
        port = os.environ.get("JY_MYSQL_PORT", "13306")
        db_name = os.environ.get("JY_MYSQL_DB", "test_db")
        user = os.environ.get("JY_MYSQL_USER", "user")
        password = os.environ.get("JY_MYSQL_PASSWORD", "password")

        driver, url, driver_args = (
            'com.mysql.cj.jdbc.Driver',
            f'jdbc:mysql://{host}:{port}/{db_name}?user={user}&password={password}',
            options or None
        )

        try:
            db, conn = jaydebeapiarrow, self._quiet_connect(
                driver, url, driver_args)
        except jpype.JException:
            self.fail("Can not connect with MySQL. Please check if the instance is up and running.")
        else:
            return db, conn

    def setUpSql(self):
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'create_mysql.sql'))
        self.sql_file(os.path.join(_THIS_DIR, 'data', 'insert.sql'))

    def test_client_and_server_prepared_results(self):
        import struct

        # The two protocols differ for BIGINT and DOUBLE. Use bit patterns
        # which look like decimal digits even in binary representation.
        digits = b"12345678"
        big = int.from_bytes(digits, "little")
        fp = struct.unpack("<d", digits)[0]
        text = "café 東京 🦋"
        for server in ("false", "true"):
            _, conn = self.connect(useServerPrepStmts=server)
            with self.subTest(server=server), conn, conn.cursor() as cursor:
                cursor.execute(
                    "CREATE TEMPORARY TABLE protocol_values (i INT, n BIGINT, d DOUBLE, "
                    "s VARCHAR(120) CHARACTER SET utf8mb4, b VARBINARY(16), c CHAR(4))")
                cursor.execute(
                    "INSERT INTO protocol_values VALUES "
                    f"(0, {big}, {fp!r}, 'ascii', X'00ff', 'a'), "
                    f"(1, -9223372036854775808, -1.25e-13, "
                    f"CONVERT(X'{text.encode().hex()}' USING utf8mb4), X'80', 'z'), "
                    "(2, NULL, NULL, NULL, NULL, NULL), "
                    "(3, 9223372036854775807, 2.5e300, '', X'', ''), "
                    "(4, -8, 0, 'last', X'0102', 'end')")
                cursor.execute("SELECT n, d, s, b, c FROM protocol_values ORDER BY i")
                table = cursor.fetch_arrow_table()
                table.validate(full=True)
                self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), [
                    (big, fp, "ascii", b"\0\xff", "a"),
                    (-(2**63), -1.25e-13, text, b"\x80", "z"),
                    (None,) * 5,
                    (2**63 - 1, 2.5e300, "", b"", ""),
                    (-8, 0.0, "last", b"\x01\x02", "end"),
                ])

    def test_non_utf8_varchar(self):
        with self.conn.cursor() as cursor:
            cursor.execute("SELECT CONVERT(X'636166e9' USING latin1)")
            self.assertEqual(cursor.fetchall(), [("café",)])

    def test_unsigned_integer_boundaries(self):
        import pyarrow as pa

        with self.conn.cursor() as cursor:
            cursor.execute(
                "CREATE TEMPORARY TABLE unsigned_test (id INT, a TINYINT UNSIGNED, "
                "b SMALLINT UNSIGNED, c INT UNSIGNED, d BIGINT UNSIGNED)")
            expected = [(255, 65535, 4294967295, 18446744073709551615),
                        (0, 0, 0, 0), (None, None, None, None)]
            cursor.execute("INSERT INTO unsigned_test VALUES "
                           "(1,255,65535,4294967295,18446744073709551615),"
                           "(2,0,0,0,0),(3,NULL,NULL,NULL,NULL)")
            query = "SELECT a,b,c,d FROM unsigned_test ORDER BY id"
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), expected)
            cursor.execute(query)
            table = cursor.fetch_arrow_table()
            table.validate(full=True)
            self.assertEqual(table.schema.types,
                             [pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()])
            self.assertEqual(list(zip(*(c.to_pylist() for c in table.columns))), expected)

    def _autoincrement_create_sql(self):
        return ("CREATE TABLE LASTROWID_TEST "
                "(id INT AUTO_INCREMENT PRIMARY KEY, "
                "val VARCHAR(50))")

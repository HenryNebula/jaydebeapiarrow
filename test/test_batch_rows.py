"""Verify exact DB-API values and Python types through bulk row conversion."""

import datetime
import math
import unittest
from decimal import Decimal
from unittest.mock import patch

import pyarrow as pa

from jaydebeapiarrow.lib import arrow_utils


class TestBatchRows(unittest.TestCase):
    def _check(self, arrays):
        batch = pa.record_batch(arrays, names=["x"] * len(arrays))
        expected = list(zip(*(column.to_pylist() for column in arrays)))
        actual = arrow_utils._batch_rows(batch)
        self.assertEqual(actual, expected)
        for a, b in zip(actual, expected):
            self.assertIs(type(a), tuple)
            self.assertEqual(tuple(map(type, a)), tuple(map(type, b)))

    def test_nulls_slices_duplicate_names_and_fallback_types(self):
        cases = [
            (pa.int64(), [-(2**63), 2**63 - 1, 0]),
            (pa.uint64(), [2**64 - 1, 2**53 + 1, 0]),
            (pa.int32(), [-17, 0, 1]),
            (pa.float32(), [0.0, -1.5, float("inf")]),
            (pa.float64(), [1.123, -1.234, -float("inf")]),
            (pa.bool_(), [True, False, False]),
            (pa.string(), ["", "a\0b", "日本語🌊"]),
            (pa.binary(), [b"\0", b"", b"\xff\0\xba"]),
            (pa.decimal128(8, 3), [Decimal("1.123"), Decimal("-12"), Decimal(0)]),
            (pa.list_(pa.int32()), [[], [1, 2], [None]]),
            (pa.timestamp("us", "UTC"), [-1, 0, 1]),
            (pa.date32(), [-1, 0, 1]),
            (pa.time64("us"), [0, 1, 2]),
        ]
        for nullable in (False, True):
            arrays = [
                pa.array((values + ([None] if nullable else [])) * 64, type=dtype).slice(3)
                for dtype, values in cases
            ]
            self._check(arrays)
            with patch.object(arrow_utils, "np", None):
                self._check(arrays)

    def test_timestamp_boundaries(self):
        for unit, scale in (("s", 1), ("ms", 1000), ("us", 1_000_000)):
            dtype = pa.timestamp(unit)
            ticks = [-62_135_596_800 * scale, -1, None, 0, 1, 253_402_300_800 * scale - 1]
            self._check([pa.array(ticks * 32, type=dtype)])
            for invalid in (-62_135_596_800 * scale - 1, 253_402_300_800 * scale, -(2**63)):
                batch = pa.record_batch([pa.array([invalid] * 256, type=dtype)], names=["x"])
                with self.assertRaises(OverflowError):
                    arrow_utils._batch_rows(batch)

    def test_sliced_arrays_with_null_rows_and_elements(self):
        self._check([
            pa.array([[], None, [2**63 - 1, None], [0]] * 64, type=pa.list_(pa.int64())).slice(5),
            pa.array([[None], [], ["a", None], ["🌊"]] * 64, type=pa.list_(pa.string())).slice(5),
        ])
        # Some legal null arrays have non-empty child ranges. The timestamp
        # below would overflow if boxed even though its parent row is null.
        child = pa.array([0, -(2**63), 1] * 64, type=pa.timestamp("us"))
        array = pa.ListArray.from_arrays(
            list(range(len(child) + 1)), child, mask=pa.array([False, True, False] * 64)
        )
        self._check([array])
        with patch.object(arrow_utils, "np", None):
            self._check([array.slice(1)])
            nested = pa.array([[[1, 2], [3]], None, [None], [[]]] * 1024)
            self._check([nested.slice(5)])
            integers = pa.array([[None, 2**63 - 1, 0]] * 1024)
            strings = pa.array([["🌊", "a\0b", "", None]] * 1024)
            self._check([integers.slice(13), strings.slice(13)])
            # Bound the number of extra references to the flattened children.
            huge = pa.array([list(range(1025))] * 128)
            self._check([huge])

    def test_buffer_conversion_without_numpy(self):
        # Sliced offsets refer to the original buffer. Include embedded NULs
        # and non-ASCII strings whose character and byte counts differ.
        arrays = [
            pa.array(["a", "bb", "", "a\x00z"] * 66),
            pa.array(["", "😀", "雪", "é"] * 66),
            pa.array([b"xyz", b"", b"\x00", b"\xff"] * 66),
            pa.array([""] * 264),
            pa.array([-62135596800000000, -1, 0, 253402300799999999] * 66,
                     type=pa.timestamp("us")),
            pa.array([-1, 123, 0, 999999] * 66, type=pa.timestamp("us", "UTC")),
        ]
        with patch.object(arrow_utils, "np", None):
            self._check([a.slice(3, 256) for a in arrays])
            self._check([a.slice(0, 256) for a in arrays])
            out_of_range = pa.array([-(2**63)] * 128, type=pa.timestamp("us"))
            with self.assertRaises(OverflowError):
                arrow_utils._batch_rows(pa.record_batch([out_of_range], names=["x"]))

    def test_bulk_text_without_numpy(self):
        # Test the split between chunks, a nonzero slice and a NUL in the
        # final chunk. A single embedded separator must preserve all offsets.
        strings = ["", "a", "雪", "🦉", None] * 1700
        embedded = strings.copy()
        embedded[-10] = "a\0b\0"
        dates = [-62135596800000000, 0, -1, None, 253402300799999999] * 1700
        arrays = [pa.array(strings), pa.array(embedded), pa.array(dates, type=pa.timestamp("us"))]
        with patch.object(arrow_utils, "np", None):
            self._check([a.slice(3) for a in arrays])
            # A non-null slice keeps its underlying offset through conversion.
            dense = pa.array(["", "x", "é", "雪", "🦉"] * 1700)
            stamps = pa.array(list(range(-4200, 4300)), type=pa.timestamp("us"))
            self._check([dense.slice(19), stamps.slice(19)])
            self._check([pa.array(["a" * 520] * 1024)])
            for value in (-(2**63), -62135596800000001, 253402300800000000, 2**63 - 1):
                invalid = pa.array([0] * 8192 + [value], type=pa.timestamp("us"))
                with self.assertRaises(OverflowError):
                    arrow_utils._column_values(invalid)

    def test_null_buffers_hide_invalid_data(self):
        # Invalid calendar ticks and malformed UTF-8 behind a null must
        # never be converted. Exercise a slice with a nonzero bit offset.
        validity = pa.py_buffer(bytes([0x55]) * 32)
        arrays = []
        for dtype, values in [
            (pa.date32(), [0, -(2**31)]),
            (pa.time32("ms"), [123, -1]),
            (pa.timestamp("us"), [-1, -(2**63)]),
            (pa.string(), [b"ok", b"\xff"]),
        ]:
            raw_type = pa.binary() if pa.types.is_string(dtype) else dtype
            source = pa.array(values * 128, type=raw_type)
            arrays.append(pa.Array.from_buffers(
                dtype, len(source), [validity, *source.buffers()[1:]]).slice(3, 249))
        with patch.object(arrow_utils, "np", None):
            self._check(arrays)
            self._check([
                pa.array([0, 86_399_999, None, -1] * 64, type=pa.time32("ms")),
                pa.array([0, None, 1, -1] * 64, type=pa.date32()),
            ])

    def test_calendar_and_clock_boundaries(self):
        self._check([pa.array([-719_162, -1, None, 0, 2_932_896] * 32, type=pa.date32())])
        for invalid in (-719_163, 2_932_897):
            batch = pa.record_batch([pa.array([invalid] * 128, type=pa.date32())], names=["x"])
            with self.assertRaises(OverflowError):
                arrow_utils._batch_rows(batch)
        for unit, scale in (("s", 1), ("ms", 1000), ("us", 1_000_000)):
            dtype = pa.time64(unit) if unit == "us" else pa.time32(unit)
            end = 86_400 * scale
            self._check([pa.array([0, 1, end - 1, None] * 32, type=dtype)])
            self._check([pa.array([-1, end, None, 0] * 32, type=dtype)])
            zoned = pa.timestamp(unit, "UTC")
            ticks = [-62_135_596_800 * scale, -1, None, 0, 1, 253_402_300_800 * scale - 1]
            array = pa.array(ticks * 32, type=zoned).slice(1)
            self._check([array])
            rows = arrow_utils._batch_rows(pa.record_batch([array], names=["x"]))
            self.assertIs(type(rows[0][0].tzinfo), type(array[0].as_py().tzinfo))

    def test_decimal_precision_and_scale(self):
        for dtype, number in [
            (pa.decimal128(38, -2), "12300"),
            (pa.decimal128(38, 7), "-1.2340000"),
            (pa.decimal256(76, 40), "9" * 36 + "." + "7" * 40),
        ]:
            array = pa.array([Decimal(number), None, Decimal(0)] * 64, type=dtype)
            self._check([array])
            rows = arrow_utils._batch_rows(pa.record_batch([array], names=["x"]))
            self.assertEqual([v.as_tuple() for (v,) in rows if v is not None],
                             [v.as_tuple() for v in array.to_pylist() if v is not None])

    def test_dense_decimal_text_fallback_and_context(self):
        import decimal

        for bad in (0, 129, 255, None):
            values = ["-0.00000", "9" * 79 + ".00120", "2E-77", "1.0"] * 64
            if bad is not None:
                values[bad] = "arbitrary text"
            batch = pa.record_batch([pa.array(values), pa.array(range(256))], names=["x", "x"])
            for trap in (True, False):
                with decimal.localcontext() as ctx:
                    ctx.traps[decimal.InvalidOperation] = trap
                    rows = arrow_utils._batch_rows(batch, (0,))
                    self.assertEqual(len(rows), len(values))
                    for i, (value, index) in enumerate(rows):
                        self.assertEqual(index, i)
                        if i == bad and trap:
                            self.assertEqual(value, values[i])
                        else:
                            self.assertEqual(value.as_tuple(), Decimal(values[i]).as_tuple())

    def test_large_explicit_window_releases_before_the_next_read(self):
        # Fixed arraysize can produce batches larger than the usual byte
        # target. Holding the worker's input would pin two of these at once.
        import weakref

        value = b"x" * 1024
        rows = []

        def windows():
            batch = pa.record_batch([pa.array([value] * 8192)], names=["payload"])
            previous = weakref.ref(batch)
            yield batch
            del batch
            self.assertIsNone(previous())
            yield pa.record_batch([pa.array([b"end"])], names=["payload"])

        arrow_utils.append_batch_rows(windows(), rows, lambda _: ())
        self.assertEqual(len(rows), 8193)
        self.assertEqual(rows[0], (value,))
        self.assertEqual(rows[-1], (b"end",))

    def test_decimal_text_and_arrays_in_worker(self):
        import decimal

        values = ["1.340", "-1E-70", None, "arbitrary text"] * 2048
        arrays = [["1.0", None], [], None, ["1E50", "-1.01"]] * 2048
        batch = pa.record_batch(
            [pa.array(values), pa.array(arrays), pa.array(values)], names=["x"] * 3)
        rows = []
        arrow_utils.append_batch_rows([batch, batch.slice(0, 1)], rows, lambda _: (0, 1))
        self.assertEqual(len(rows), 8193)
        self.assertEqual(rows[:4], [
            (Decimal("1.340"), [Decimal("1.0"), None], "1.340"),
            (Decimal("-1E-70"), [], "-1E-70"),
            (None, None, None),
            ("arbitrary text", [Decimal("1E50"), Decimal("-1.01")], "arbitrary text"),
        ])
        self.assertEqual(rows[0], rows[-1])
        with decimal.localcontext() as ctx:
            ctx.traps[decimal.InvalidOperation] = False
            rows = []
            arrow_utils.append_batch_rows([batch], rows, lambda _: (0,))
            self.assertTrue(rows[3][0].is_nan())

    def test_sql_null_nan_and_negative_zero(self):
        values = [float("nan"), None, -0.0] * 128
        batch = pa.record_batch([pa.array(values, type=pa.float64())], names=["x"])
        rows = arrow_utils._batch_rows(batch)
        self.assertTrue(math.isnan(rows[0][0]))
        self.assertIsNone(rows[1][0])
        self.assertEqual(math.copysign(1, rows[2][0]), -1)

    def test_small_empty_all_null(self):
        self._check([pa.array([datetime.datetime(2000, 2, 29)])])
        self._check([pa.array([], type=pa.int32())])
        self._check([pa.nulls(256, dtype) for dtype in
                     (pa.int64(), pa.string(), pa.timestamp("us"), pa.bool_())])
        self.assertEqual(arrow_utils._batch_rows(pa.record_batch([], names=[])), [])

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from itertools import islice

import pyarrow as pa
from pyarrow.cffi import ffi as arrow_c

import jaydebeapiarrow._bridge as _bridge

try:
    import numpy as np
except ImportError:  # PyArrow can run without NumPy.
    np = None


def _to_decimal(value):
    """Convert a string-fallback DECIMAL/NUMERIC cell to Decimal.

    The string-transfer policy (#121) assumes such columns carry numeric
    text, but drivers can report non-numeric text as NUMERIC — most notably
    SQLite, where columns declared with an unrecognized type name (e.g.
    ``JSON``) are NUMERIC to JDBC while holding arbitrary text (#150).
    Return the raw string when it does not parse instead of raising
    decimal.InvalidOperation mid-fetch.
    """
    try:
        return Decimal(value)
    except (ArithmeticError, ValueError, TypeError):
        return value


def _dense_decimal_values(values):
    # Dense numeric text needs no per-value Python wrapper. If a driver
    # reports arbitrary text as NUMERIC, resume where conversion stopped
    # and preserve that text via _to_decimal.
    restored = []
    try:
        restored.extend(map(Decimal, values))
    except (ArithmeticError, ValueError, TypeError):
        restored.extend(map(_to_decimal, islice(values, len(restored), None)))
    return restored


_BUFFER_FORMATS = {
    pa.int8(): "b", pa.int16(): "h", pa.int32(): "i", pa.int64(): "q",
    pa.uint8(): "B", pa.uint16(): "H", pa.uint32(): "I", pa.uint64(): "Q",
    pa.float32(): "f", pa.float64(): "d",
}
_TIMESTAMP_SCALE = {"s": 1, "ms": 1000, "us": 1_000_000}


def _calendar_values(array, start, stop, utc=False):
    # datetime64.tolist() returns integers outside Python years 1..9999 and
    # treats INT64_MIN as NaT. Preserve Arrow's errors in both cases.
    values = array.to_numpy(zero_copy_only=False)
    ticks = values.view(np.int64)
    in_range = (ticks >= start) & (ticks < stop)
    if np.count_nonzero(in_range) != len(array) - array.null_count:
        return array.to_pylist()
    if utc:
        # NumPy strips the timezone. Reuse this Arrow version's UTC tzinfo.
        zone = pa.scalar(0, type=array.type).as_py().tzinfo
        return [v.replace(tzinfo=zone) if v is not None else None for v in values.tolist()]
    return values.tolist()


def _null_indices(array):
    import pyarrow.compute as pc

    return _dense_values(pc.indices_nonzero(array.is_null()))


def _list_values(array):
    # ListArray.values includes unsliced children. Convert only this slice,
    # preserving the distinction between empty lists and SQL NULL.
    # Null lists may hide unconvertible children. Leave those to Arrow.
    missing = ()
    if np is None:
        edges = _dense_values(array.offsets)
        start, stop = edges[0], edges[-1]
        if stop - start > 131_072:
            # Bound extra references to the flattened children.
            return array.to_pylist()
        if array.null_count:
            missing = _null_indices(array)
            if any(edges[i] != edges[i + 1] for i in missing):
                return array.to_pylist()
        if start:
            edges = [i - start for i in edges]
    else:
        offsets = array.offsets.to_numpy()
        start, stop = int(offsets[0]), int(offsets[-1])
        if array.null_count:
            missing = np.flatnonzero(array.is_null().to_numpy(zero_copy_only=False))
            if np.any(offsets[missing] != offsets[missing + 1]):
                return array.to_pylist()
        edges = (offsets - start).tolist()
    values = _column_values(array.values.slice(start, stop - start))
    result = [values[i:j] for i, j in zip(edges, edges[1:])]
    for row in missing:
        result[row] = None
    return result


def _buffer_values(array):
    """Use CPython's buffer protocol when NumPy is absent."""
    if (pa.types.is_string(array.type) or pa.types.is_binary(array.type)) and (
            array.nbytes > 2 * 1024 * 1024):
        # Avoid multiple temporary payload copies for large objects.
        return array.to_pylist()
    if not array.null_count:
        return _dense_values(array)

    # A null may hide a nonempty byte range or an invalid date. Replace
    # these before decoding. Primitive values can simply be discarded.
    dtype = array.type
    if dtype in _BUFFER_FORMATS or pa.types.is_boolean(dtype):
        dense = array
    elif pa.types.is_string(dtype) or pa.types.is_binary(dtype):
        dense = array.fill_null("" if pa.types.is_string(dtype) else b"")
    elif pa.types.is_date32(dtype) or pa.types.is_timestamp(dtype) or pa.types.is_time32(dtype):
        dense = array.fill_null(pa.scalar(0, type=dtype))
    else:
        return array.to_pylist()

    values = _dense_values(dense)
    for index in _null_indices(array):
        values[index] = None
    return values


def _joined_values(array, *, timestamps=False):
    """Box short UTF-8 or naive timestamp values without a scalar per row."""
    import pyarrow.compute as pc

    if timestamps:
        # Some Arrow versions print out-of-range years as ordinary text.
        # Preserve the normal datetime overflow instead of parsing it.
        bounds = pc.min_max(array.view(pa.int64())).as_py()
        if bounds["min"] < -62_135_596_800_000_000 or bounds["max"] >= 253_402_300_800_000_000:
            return None

    out = []
    for start in range(0, len(array), 4096):
        chunk = array.slice(start, 4096)
        if timestamps:
            # Arrow emits ISO dates with all six fractional digits.
            chunk = chunk.cast(pa.string())
        elif chunk.nbytes > 256 * 1024:
            # A single astral character can widen the entire Python string.
            return None
        # All nulls have been filled or handled by the caller. One split in
        # CPython avoids creating Python offsets and slicing per element.
        group = pa.ListArray.from_arrays([0, len(chunk)], chunk)
        text = pc.binary_join(group, "\0")[0].as_py()
        values = text.split("\0", len(chunk))
        if len(values) != len(chunk):
            # Embedded NUL. Use the original Arrow offsets for this column.
            return None
        if timestamps:
            try:
                out.extend(map(datetime.fromisoformat, values))
            except ValueError:
                return None
        else:
            out.extend(values)
    return out


def _dense_values(array):
    dtype = array.type
    fmt = _BUFFER_FORMATS.get(dtype)
    if fmt:
        width = dtype.bit_width // 8
        start = array.offset * width
        buf = memoryview(array.buffers()[1])[start:start + len(array) * width]
        return buf.cast(fmt).tolist()
    if pa.types.is_boolean(dtype):
        # Unpack Arrow bits into one byte per value in C++.
        data = array.cast(pa.uint8())
        start = data.offset
        return memoryview(data.buffers()[1])[start:start + len(data)].cast("?").tolist()
    if pa.types.is_date32(dtype):
        days = _dense_values(array.view(pa.int32()))
        try:
            return [date.fromordinal(719_163 + day) for day in days]
        except (ValueError, OverflowError):
            return array.to_pylist()
    if pa.types.is_time32(dtype) and dtype.unit == "ms":
        try:
            array.validate(full=True)
        except pa.ArrowInvalid:
            return array.to_pylist()
        ticks = _dense_values(array.view(pa.int32()))
        return [time(ms // 3_600_000, ms // 60_000 % 60, ms // 1000 % 60, ms % 1000 * 1000)
                for ms in ticks]
    if pa.types.is_timestamp(dtype) and dtype.unit == "us" and dtype.tz in (None, "UTC"):
        if dtype.tz is None and len(array) >= 512:
            values = _joined_values(array, timestamps=True)
            if values is not None:
                return values
        start = array.offset * 8
        buf = memoryview(array.buffers()[1])[start:start + len(array) * 8]
        epoch = pa.scalar(0, type=dtype).as_py()
        return [epoch + timedelta(0, 0, ticks) for ticks in buf.cast("q")]
    if pa.types.is_string(dtype) or pa.types.is_binary(dtype):
        if pa.types.is_string(dtype) and len(array) >= 512:
            values = _joined_values(array)
            if values is not None:
                return values
        # String offsets are bytes, including for a slice of a larger array.
        _, offsets, data = array.buffers()
        start = array.offset * 4
        edges = memoryview(offsets)[start:start + (len(array) + 1) * 4].cast("i").tolist()
        first = edges[0]
        blob = data.slice(first, edges[-1] - first).to_pybytes() if data else b""
        if first:
            edges = [i - first for i in edges]
        if pa.types.is_string(dtype):
            if not blob.isascii():
                return [blob[i:j].decode("utf8") for i, j in zip(edges, edges[1:])]
            blob = blob.decode("ascii")
        return [blob[i:j] for i, j in zip(edges, edges[1:])]
    return array.to_pylist()


def _column_values(array):
    """Box compatible columns in bulk without allocating an Arrow Scalar per cell."""
    if array.null_count == len(array):
        return [None] * len(array)
    dtype = array.type
    if pa.types.is_list(dtype):
        return _list_values(array)
    if np is None:
        return _buffer_values(array)
    if pa.types.is_integer(dtype) or pa.types.is_float32(dtype) or pa.types.is_float64(dtype):
        if array.null_count:
            # Direct NumPy conversion promotes nullable integers to float, losing
            # precision beyond 2**53 and conflating floating NaN with SQL NULL.
            mask = array.is_null().to_numpy(zero_copy_only=False)
            return np.where(mask, None, array.fill_null(0).to_numpy()).tolist()
        return array.to_numpy().tolist()
    if (pa.types.is_string(dtype) or pa.types.is_binary(dtype)
            or pa.types.is_boolean(dtype) or pa.types.is_decimal(dtype)):
        return array.to_numpy(zero_copy_only=False).tolist()
    if pa.types.is_time(dtype) and dtype.unit != "ns":
        # Arrow scalars wrap out-of-day times, e.g. 24:00, while NumPy
        # conversion rejects them. Leave these to the scalar path.
        try:
            array.validate(full=True)
        except pa.ArrowInvalid:
            return array.to_pylist()
        return array.to_numpy(zero_copy_only=False).tolist()
    if pa.types.is_date32(dtype):
        return _calendar_values(array, -719_162, 2_932_897)
    if (pa.types.is_timestamp(dtype) and dtype.tz in (None, "UTC")
            and dtype.unit in _TIMESTAMP_SCALE):
        scale = _TIMESTAMP_SCALE[dtype.unit]
        return _calendar_values(array, -62_135_596_800 * scale, 253_402_300_800 * scale,
                                utc=dtype.tz == "UTC")
    return array.to_pylist()


def _batch_rows(batch, decimal_columns=()):
    # Position matters for duplicate SQL labels (e.g. SELECT a, a FROM t).
    if not batch.num_columns:
        return [()] * batch.num_rows
    if batch.num_rows < 128:
        columns = [column.to_pylist() for column in batch.columns]
    else:
        columns = [_column_values(column) for column in batch.columns]
    # Restore unbounded decimals before zipping. This avoids rebuilding each
    # tuple and keeps the work on the conversion thread for large batches.
    for index in decimal_columns:
        if pa.types.is_list(batch.schema.field(index).type):
            columns[index] = [
                [_to_decimal(v) if v is not None else None for v in row]
                if row is not None else None for row in columns[index]
            ]
        elif batch.num_rows >= 128 and not batch.column(index).null_count:
            columns[index] = _dense_decimal_values(columns[index])
        else:
            columns[index] = [_to_decimal(v) if v is not None else None for v in columns[index]]

    return list(zip(*columns))


def _overlap_conversion(batch):
    # A fixed arraysize can produce batches far larger than the adaptive
    # byte target. Release those before reading the next JDBC window.
    if batch.num_rows >= 8192:
        return batch.nbytes <= 8 * 1024 * 1024
    return (batch.num_rows >= 2048 and batch.num_rows * batch.num_columns >= 65536
            and batch.nbytes <= 4 * 1024 * 1024)


def append_batch_rows(batches, result, decimal_indexes, has_next=None):
    """Materialize Arrow batches, keeping all JDBC calls on the caller thread."""
    # JPype releases the GIL during the JDBC read. Box the preceding batch
    # concurrently, with only one pending batch and in-order delivery.
    pool = pending = work = None

    def convert():
        # The caller holds this cell until the future completes. Passing the
        # batch to submit() directly can leave its last reference in a worker
        # and attach that thread to the JVM through the C Data release hook.
        return _batch_rows(*work)

    try:
        for batch in batches:
            if pending is not None:
                result.extend(pending.result())
                pending = work = None
            indexes = decimal_indexes(batch.schema)
            # A short final batch can be large enough to justify the worker
            # but leave it no JDBC work to overlap. Avoid starting it then.
            # Wider batches may already contain a full window of values.
            if not _overlap_conversion(batch) or (
                    pool is None and has_next is not None and not has_next()):
                result.extend(_batch_rows(batch, indexes))
            else:
                if pool is None:
                    from concurrent.futures import ThreadPoolExecutor
                    from contextvars import copy_context

                    # Even Python-only materialization can collect an older
                    # Arrow buffer and attach this worker through its release
                    # callback. Detach once, when our private thread exits.
                    pool = ThreadPoolExecutor(
                        max_workers=1, initializer=_bridge._detach_on_thread_exit)
                # Preserve the caller's decimal context when parsing NUMERIC.
                work = batch, indexes
                pending = pool.submit(copy_context().run, convert)
            # A serial read can release the Arrow buffers before the next
            # Java allocation. The caller pins any pending batch in work.
            del batch
        if pending is not None:
            result.extend(pending.result())
    finally:
        if pool is not None:
            pool.shutdown(wait=True)
        work = None


def _get_jdbc_utils():
    """Return the JDBCUtils class of the arrow-jdbc extension.

    Normally resolved from the JVM classpath (where connect() places the
    extension jar when it starts the JVM).  When the JVM was started
    externally without the extension jar, connect() loads it through a
    URLClassLoader and injects the class into _bridge so the fetch path
    keeps working with zero classpath configuration.
    """
    if _bridge._jdbc_utils_class is not None:
        return _bridge._jdbc_utils_class
    import jpype
    return jpype.JClass("org.jaydebeapiarrow.extension.JDBCUtils")


def convert_jdbc_rs_to_arrow_iterator(rs, batch_size=1024, batch_bytes=0):
    it = _get_jdbc_utils().convertResultSetToIterator(rs, batch_size, batch_bytes)
    # The schema is fixed for a ResultSet. Keep it on this JPype wrapper
    # so only the first batch exports its schema through the C Data API.
    it._arrow_schema = None
    it._has_next = True
    return it


def _next_record_batch(it, limit=None, *, compact=False):
    # Only the first record batch needs a schema export. The C Data consumer
    # moves the contents but never frees the top-level structs.
    array = arrow_c.new("struct ArrowArray*")
    schema = arrow_c.new("struct ArrowSchema*") if it._arrow_schema is None else None
    array_ptr = int(arrow_c.cast("uintptr_t", array))
    schema_ptr = int(arrow_c.cast("uintptr_t", schema)) if schema is not None else 0
    try:
        try:
            it._has_next = it.exportNext(array_ptr, schema_ptr, limit or 0, compact)
        except Exception as e:
            decimal_message = _find_decimal_conversion_message(e)
            if decimal_message:
                raise RuntimeError(decimal_message) from e
            if _bridge._handle_sql_exception is not None:
                _bridge._handle_sql_exception()
            raise
        schema_arg = it._arrow_schema if schema is None else schema_ptr
        batch = pa.RecordBatch._import_from_c(array_ptr, schema_arg)
        if schema is not None:
            it._arrow_schema = batch.schema
        return batch
    finally:
        # A failed export or import can leave either structure unconsumed.
        if array.release != arrow_c.NULL:
            array.release(array)
        if schema is not None and schema.release != arrow_c.NULL:
            schema.release(schema)


def _find_decimal_conversion_message(exc):
    current = exc
    while current is not None:
        message = str(current)
        marker = "Could not convert DECIMAL/NUMERIC value"
        if marker in message:
            return message[message.find(marker):]
        try:
            current = current.getCause()
        except AttributeError:
            return None
    return None


def create_pyarrow_batches_from_list(rows):
    if not rows:
        return []

    if not isinstance(rows[0], (list, tuple)):
        # wrap single column values in a list
        rows = [rows, ]

    n_cols = len(rows[0])
    column_wise = [[] for _ in range(n_cols)]

    for r_idx, row in enumerate(rows):
        # Shape Check: Ensure consistency across all rows
        if len(row) != n_cols:
            raise ValueError(
                f"Shape mismatch at row {r_idx}. "
                f"Expected {n_cols} columns, got {len(row)}."
            )

        for c_idx, col in enumerate(row):
            column_wise[c_idx].append(col)

    batch = pa.RecordBatch.from_pydict(
        {f"col_{i}": column_wise[i] for i in range(n_cols)}
    )
    return [batch, ]


def add_pyarrow_batches_to_statement(batches, prepared_statement, is_batch=False):
    JDBCUtils = _get_jdbc_utils()

    if len(batches) == 0:
        return

    reader = pa.RecordBatchReader.from_batches(batches[0].schema, batches)
    c_stream = arrow_c.new("struct ArrowArrayStream*")
    c_stream_ptr = int(arrow_c.cast("uintptr_t", c_stream))
    reader._export_to_c(c_stream_ptr)
    JDBCUtils.prepareStatementFromStream(c_stream_ptr, prepared_statement, is_batch)

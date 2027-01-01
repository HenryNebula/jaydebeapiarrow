# DB-API 2.0 Cursor object and the DECIMAL/NUMERIC fallback helpers it uses
# for columns that exceed Arrow's decimal256 capacity.  Extracted from
# __init__.py; re-exported there so `import jaydebeapiarrow` keeps working.

import datetime
import operator
from contextlib import closing, suppress
from decimal import Decimal
from numbers import Integral

import jaydebeapiarrow._bridge as _bridge
from jaydebeapiarrow._dbapi import (
    DBAPITypeObject,
    Error,
    InterfaceError,
    ProgrammingError,
)
from jaydebeapiarrow.lib.arrow_utils import (
    _batch_rows,
    _next_record_batch,
    _to_decimal,
    add_pyarrow_batches_to_statement,
    append_batch_rows,
    convert_jdbc_rs_to_arrow_iterator,
    create_pyarrow_batches_from_list,
)


# DB-API 2.0 Cursor Object
def _decimal_field_metadata(jdbc_type_name, precision, scale):
    """Arrow field metadata marking a utf8 column as a DECIMAL/NUMERIC that
    exceeded Arrow's decimal256 capacity (or had no declared precision), so
    downstream consumers can recover its intended type."""
    return {
        "jdbc_type": str(jdbc_type_name),
        "jdbc_precision": str(int(precision)),
        "jdbc_scale": str(int(scale)),
    }


def _is_decimal_array_type_name(type_name):
    """True for JDBC ARRAY type names whose elements are DECIMAL/NUMERIC.
    Mirrors ExplicitTypeMapper.inferElementJdbcType's decimal branch, which
    routes these to VARCHAR elements (element precision is unknowable)."""
    upper = type_name.upper().strip()
    return ("DECIMAL ARRAY" in upper or "NUMERIC ARRAY" in upper
            or upper.startswith("ARRAY(DECIMAL(")
            or upper in ("DECIMAL[]", "NUMERIC[]", "_NUMERIC", "_DECIMAL"))


def _decimal_fallback_indexes(schema, decimal_meta):
    """Map schema field index -> (jdbc_type_name, precision, scale) for
    fields that arrived as utf8 (or list<utf8> for DECIMAL arrays) but were
    DECIMAL/NUMERIC in JDBC metadata."""
    import pyarrow as pa

    def is_stringy(dtype):
        return (pa.types.is_string(dtype)
                or pa.types.is_large_string(dtype))

    fallback = {}
    for index, jdbc_type_name, precision, scale in decimal_meta:
        if index < len(schema):
            dtype = schema.field(index).type
            if is_stringy(dtype):
                fallback[index] = (jdbc_type_name, precision, scale)
            elif (pa.types.is_list(dtype)
                    and is_stringy(dtype.value_type)):
                # DECIMAL ARRAY transferred with utf8 elements (#121)
                fallback[index] = (jdbc_type_name, precision, scale)
    return fallback


def _infer_decimal_widths(strings, *, common_scale=False):
    """Return the largest individual precision and scale.

    Arrow stores a whole column at a single scale. In that case reserve
    space for both the widest integer and the widest fraction, even if
    they occur on different rows.
    """
    max_digits = 0
    max_scale = 0
    for value in strings:
        if value is None:
            continue
        if "E" in value or "e" in value:
            # BigDecimal.toString() uses scientific notation, e.g. "1E-7"
            # A driver may also label arbitrary text as NUMERIC. Avoid
            # interpreting the "e" in a JSON property as an exponent.
            try:
                number = Decimal(value)
            except (ArithmeticError, ValueError):
                return None, None
            if not number.is_finite():
                return None, None
            t = number.as_tuple()
            # A positive exponent pads the integer part ("1E+7" = 8 digits).
            digits = len(t.digits) + max(0, t.exponent)
            scale = max(0, -t.exponent)
        else:
            int_part, _, frac = value.partition(".")
            digits = len(int_part.lstrip("+-0" if common_scale else "-")) + len(frac)
            scale = len(frac)
        if common_scale:
            digits = max(0, digits - scale)
        if digits > max_digits:
            max_digits = digits
        if scale > max_scale:
            max_scale = scale
    return (max_digits + max_scale if common_scale else max_digits), max_scale


def _checked_size(name, value, minimum):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, Integral):
        raise TypeError(f"{name} must be an integer or None")
    value = int(value)
    if not minimum <= value <= 2**31 - 1:
        raise ValueError(f"{name} must be between {minimum} and 2147483647")
    return value


class Cursor:

    _rs = None
    _meta = None
    _description = None
    _iter = None
    _buffer = None
    _row_batch = None
    _exhausted_schema = None
    _resume_plan = None
    _open_streams = 0
    _fetch_failed = False
    _decimal_cols = None
    _decimal_info = None

    def __init__(self, connection):
        self._connection = connection
        self._buffer = []
        self._prep = None
        self._jdbc_fetch_size = None
        self._arrow_batch_bytes = None
        self.rowcount = -1
        self.lastrowid = None
        # Whether execute()/executemany() has ever run on this cursor;
        # fetch methods raise ProgrammingError before the first execute
        # (PEP 249) but stay lenient after a statement that produced no
        # result set.
        self._executed = False

    @property
    def connection(self):
        return self._connection

    @property
    def jdbc_fetch_size(self):
        """Row-count hint for subsequent execute() calls. None preserves driver settings."""
        return self._jdbc_fetch_size

    @jdbc_fetch_size.setter
    def jdbc_fetch_size(self, value):
        self._jdbc_fetch_size = _checked_size("jdbc_fetch_size", value, 0)

    @property
    def arrow_batch_bytes(self):
        """Approximate bytes per Arrow batch, selected on the first fetch of each result."""
        return self._arrow_batch_bytes

    @arrow_batch_bytes.setter
    def arrow_batch_bytes(self, value):
        self._arrow_batch_bytes = _checked_size("arrow_batch_bytes", value, 1)

    @property
    def description(self):
        if self._description:
            return self._description
        m = self._meta
        if m:
            count = m.getColumnCount()
            self._description = []
            for col in range(1, count + 1):
                size = m.getColumnDisplaySize(col)
                jdbc_type = m.getColumnType(col)
                if jdbc_type == 0:
                    # PEP-0249: SQL NULL values are represented by the
                    # Python None singleton
                    dbapi_type = None
                else:
                    dbapi_type = DBAPITypeObject._map_jdbc_type_to_dbapi(jdbc_type)
                col_desc = ( m.getColumnLabel(col),
                             dbapi_type,
                             size,
                             size,
                             m.getPrecision(col),
                             m.getScale(col),
                             m.isNullable(col),
                             )
                self._description.append(col_desc)
            return self._description

#   optional callproc(self, procname, *parameters) unsupported

    def close(self):
        try:
            self._close_last()
        finally:
            self._connection = None

    def _close_iter(self):
        it, self._iter = self._iter, None
        self._open_streams = 0
        if it is not None:
            try:
                it.close()
            except Exception:
                pass

    def _close_last(self):
        """Close the result set and reset collected metadata."""
        self._close_iter()
        self._buffer = []
        self._row_batch = None
        self._exhausted_schema = None
        self._resume_plan = None
        self._fetch_failed = False
        result, self._rs = self._rs, None
        statement, self._prep = self._prep, None
        self._meta = None
        self._description = None
        self._decimal_cols = None
        self._decimal_info = None
        # A streaming driver can fail while draining unread rows. Drop
        # references first and still close the statement on that error.
        try:
            if result is not None:
                result.close()
        except BaseException:
            if statement is not None:
                with suppress(Exception):
                    statement.close()
            raise
        if statement is not None:
            statement.close()

    def _stringify_params(self, params, is_batch):
        if not params:
            return params

        def _to_str(x):
            if isinstance(x, (datetime.date, datetime.time, datetime.datetime)):
                return str(x)
            return x

        if is_batch:
            # params is a sequence of sequences
            return [[_to_str(p) for p in row] for row in params]
        else:
            # params is a sequence
            return [_to_str(p) for p in params]

    def _set_stmt_parms(self, statement, parameters, is_batch=False):
        if self._connection._stringify_dates:
             parameters = self._stringify_params(parameters, is_batch)
        try:
            batches = create_pyarrow_batches_from_list(parameters)
            add_pyarrow_batches_to_statement(batches, statement, is_batch=is_batch)
        except Exception:
            self._set_stmt_parms_fallback(statement, parameters, is_batch)

    def _set_stmt_parms_fallback(self, statement, parameters, is_batch=False):
        """Fallback using standard JDBC setObject() for drivers that don't
        support Arrow-stream parameter binding (e.g. Trino)."""
        import jpype

        Types_NULL = jpype.java.sql.Types.NULL

        def _to_java(p):
            """Convert Python types to Java SQL types for setObject()."""
            if p is None:
                return p  # JPype passes Python None as Java null; setObject(i, null) is valid JDBC
            if isinstance(p, bool):
                return p
            if isinstance(p, (bytes, bytearray)):
                return jpype.JArray(jpype.JByte)(p)
            if isinstance(p, datetime.datetime):
                return jpype.JClass("java.sql.Timestamp").valueOf(
                    p.strftime("%Y-%m-%d %H:%M:%S.%f"))
            if isinstance(p, datetime.date):
                return jpype.JClass("java.sql.Date").valueOf(p.isoformat())
            if isinstance(p, datetime.time):
                return jpype.JClass("java.sql.Time").valueOf(
                    p.strftime("%H:%M:%S"))
            if isinstance(p, Decimal):
                return jpype.JClass("java.math.BigDecimal")(str(p))
            if isinstance(p, list):
                return _list_to_java_array(p)
            return p

        def _list_to_java_array(lst):
            """Convert a Python list to a Java array for setArray() binding."""
            if not lst:
                return jpype.JArray(jpype.JString)(0)

            # Infer element type from first non-None element
            sample = None
            for item in lst:
                if item is not None:
                    sample = item
                    break

            if sample is None:
                return jpype.JArray(jpype.JString)([None] * len(lst))
            if isinstance(sample, bool):
                return jpype.JArray(jpype.JBoolean)(lst)
            if isinstance(sample, int):
                return jpype.JArray(jpype.JInt)(lst)
            if isinstance(sample, float):
                return jpype.JArray(jpype.JDouble)(lst)
            if isinstance(sample, str):
                return jpype.JArray(jpype.JString)(lst)
            if isinstance(sample, Decimal):
                return jpype.JArray(jpype.JString)([str(x) for x in lst])

            return jpype.JArray(jpype.JString)([str(x) for x in lst])

        def _bind_param(stmt, idx, p):
            """Bind a parameter, using setArray for list values."""
            if isinstance(p, list):
                java_arr = _list_to_java_array(p)
                try:
                    conn = stmt.getConnection()
                    sql_type = _infer_sql_type_name(java_arr)
                    sql_array = conn.createArrayOf(sql_type, java_arr)
                    stmt.setArray(idx, sql_array)
                except Exception:
                    stmt.setObject(idx, java_arr)
            else:
                stmt.setObject(idx, _to_java(p))

        def _infer_sql_type_name(java_arr):
            """Map a Java array class to its SQL type name for createArrayOf()."""
            import jpype
            cls = java_arr.getClass().getComponentType()
            if cls == jpype.JBoolean:
                return "BOOLEAN"
            if cls == jpype.JInt:
                return "INTEGER"
            if cls == jpype.JDouble:
                return "DOUBLE"
            if cls == jpype.JString:
                return "VARCHAR"
            return "VARCHAR"

        if is_batch:
            for row in parameters:
                for i, p in enumerate(row):
                    if p is None:
                        statement.setNull(i + 1, Types_NULL)
                    elif isinstance(p, list):
                        _bind_param(statement, i + 1, p)
                    else:
                        statement.setObject(i + 1, _to_java(p))
                statement.addBatch()
        else:
            for i, p in enumerate(parameters):
                if p is None:
                    statement.setNull(i + 1, Types_NULL)
                elif isinstance(p, list):
                    _bind_param(statement, i + 1, p)
                else:
                    statement.setObject(i + 1, _to_java(p))

    def _verify_open(self):
        if self._connection is None:
            raise ProgrammingError("Cursor is closed")
        if self._connection._closed:
            raise Error("Connection is closed")

    def execute(self, operation, parameters=None):
        self._verify_open()
        if not parameters:
            parameters = ()
        self._close_last()
        self.lastrowid = None
        self._executed = True
        try:
            self._prep = self._connection.jconn.prepareStatement(operation, 1)
        except Exception:
            try:
                self._prep = self._connection.jconn.prepareStatement(operation)
            except Exception:
                _bridge._handle_sql_exception()
        self._set_stmt_parms(self._prep, parameters, is_batch=False)
        try:
            # Some drivers buffer rows during execution. Apply an explicit
            # request here, outside the prepareStatement fallback above.
            if self._jdbc_fetch_size is not None:
                self._prep.setFetchSize(self._jdbc_fetch_size)
            is_rs = self._prep.execute()
        except Exception:
            _bridge._handle_sql_exception()
        if is_rs:
            self._rs = self._prep.getResultSet()
            self._meta = self._rs.getMetaData()
            self.rowcount = -1
        else:
            self.rowcount = self._prep.getUpdateCount()
            try:
                gk_rs = self._prep.getGeneratedKeys()
                if gk_rs.next():
                    self.lastrowid = int(gk_rs.getLong(1))
                    if gk_rs.wasNull():
                        self.lastrowid = None
            except Exception:
                pass


    def executemany(self, operation, seq_of_parameters):
        self._verify_open()
        self._close_last()
        self.lastrowid = None
        self._executed = True
        try:
            self._prep = self._connection.jconn.prepareStatement(operation, 1)
        except Exception:
            try:
                self._prep = self._connection.jconn.prepareStatement(operation)
            except Exception:
                _bridge._handle_sql_exception()
        self._set_stmt_parms(self._prep, seq_of_parameters, is_batch=True)
        try:
            update_counts = self._prep.executeBatch()
        except Exception:
            _bridge._handle_sql_exception()
        # Some drivers return null instead of an int[] (e.g. the
        # Mockito-backed MockDriver's unstubbed executeBatch); PEP 249 says
        # rowcount is -1 when the count is not determinable by the interface.
        if update_counts is None:
            self.rowcount = -1
        else:
            self.rowcount = sum(update_counts)
        self._close_last()

    def _get_iter(self, *, bulk=False):
        if self._iter is not None:
            if bulk and self.arraysize == 1:
                self._iter.enableBulk()
            return self._iter
        if not self._rs:
            raise Error()
        # Zero selects a small first batch followed by size-aware bulk
        # reads. Preserve the existing fixed window for incremental reads
        # and explicit arraysize settings.
        try:
            adaptive = self.arraysize == 1 and (bulk or self._arrow_batch_bytes is not None)
            batch_size = 0 if adaptive else max(self.arraysize, 1024)
            if self._resume_plan is None:
                self._iter = convert_jdbc_rs_to_arrow_iterator(
                    self._rs, batch_size=batch_size, batch_bytes=self._arrow_batch_bytes or 0)
            else:
                plan, schema = self._resume_plan
                self._iter = plan.open(self._rs, batch_size)
                self._iter._arrow_schema = schema
                self._iter._has_next = True
                self._resume_plan = None
        except Exception:
            # Iterator creation inspects ResultSetMetaData and can reject
            # unsupported types (e.g. STRUCT columns raise a descriptive
            # SQLException from the extension, #153). Surface it as a DB-API
            # error like every other JDBC failure instead of a raw Java
            # exception.
            try:
                _bridge._handle_sql_exception()
            except InterfaceError as exc:
                # A JDK 24+ warn/debug-mode class-init failure never names
                # the option that caused it; translate it.
                import jaydebeapiarrow
                jaydebeapiarrow._translate_arrow_init_failure(exc)
        return self._iter

    def _jdbc_decimal_info(self):
        """Cached (0-based index, jdbc type name, precision, scale) tuples
        for the result set's DECIMAL/NUMERIC columns, plus DECIMAL ARRAY
        columns (whose elements transfer as strings; precision/scale are
        unknowable for array elements, so 0/0 is reported)."""
        if self._decimal_info is not None:
            return self._decimal_info
        if self._meta is None:
            return ()

        # Java has already classified the result. Restrict JPype metadata
        # calls to columns that might require decimal restoration.
        m = self._meta
        candidates = (self._iter.getDecimalCandidates() if self._iter is not None
                      else range(1, m.getColumnCount() + 1))
        rows = []
        if len(candidates):
            import jpype
            types = jpype.java.sql.Types
            decimal_types = (int(types.DECIMAL), int(types.NUMERIC))
            for col in candidates:
                jdbc_type = int(m.getColumnType(col))
                type_name = str(m.getColumnTypeName(col))
                if jdbc_type in decimal_types:
                    rows.append((col - 1, type_name,
                                 int(m.getPrecision(col)), int(m.getScale(col))))
                elif jdbc_type == types.ARRAY and _is_decimal_array_type_name(type_name):
                    rows.append((col - 1, type_name, 0, 0))
        self._decimal_info = tuple(rows)
        return self._decimal_info

    def _decimal_indexes(self, schema):
        """Inspect JDBC metadata on the caller thread, once per result set."""
        if self._decimal_cols is None:
            self._decimal_cols = tuple(_decimal_fallback_indexes(
                schema, self._jdbc_decimal_info()))
        return self._decimal_cols

    def _verify_fetchable(self, method_name):
        """PEP 249: fetch methods raise an Error when no execute() has been
        made on the cursor.  A statement that was executed but produced no
        result set (DDL/DML, executemany) keeps the established lenient
        None/[] behavior — see the fetch_after_ddl tests in test_hsqldb."""
        self._verify_open()
        if self._fetch_failed:
            raise ProgrammingError(
                "A previous fetch failed. Call execute() again before fetching more rows.")
        if not self._rs and not self._executed:
            raise ProgrammingError(
                f'{method_name}() called before execute()')

    def _refill(self, requested=1):
        if self._exhausted_schema is not None:
            return False
        it = self._get_iter()
        try:
            if it._has_next:
                # Explicit arraysize sets a row ceiling. Bound huge Python
                # integers before conversion to a Java int on the default path.
                limit = min(requested, 2**31 - 1) if self.arraysize == 1 else None
                batch = _next_record_batch(it, limit)
                if batch.num_rows:
                    self._buffer = _batch_rows(batch, self._decimal_indexes(batch.schema))
                    # Pop from the end so reading a row never shifts the remainder.
                    self._buffer.reverse()
                    # Keep the original columns if the caller switches to Arrow.
                    self._row_batch = batch
                    return True
        except BaseException:
            self._fetch_failed = True
            self._close_iter()
            raise
        self._exhausted_schema = it._arrow_schema
        self._close_iter()
        return False

    def fetchone(self):
        self._verify_fetchable('fetchone')
        if not self._rs or (not self._buffer and not self._refill()):
            return None
        row = self._buffer.pop()
        if not self._buffer:
            self._row_batch = None
        return row

    def fetchmany(self, size=None):
        self._verify_fetchable('fetchmany')
        if not self._rs:
            return []

        size = operator.index(self.arraysize if size is None else size)

        assert size > 0, f"Fetchmany expects positive size other than size={size}."

        result = []
        while len(result) < size:
            needed = size - len(result)
            if not self._buffer and not self._refill(needed):
                break
            if needed >= len(self._buffer):
                result.extend(reversed(self._buffer))
                self._buffer.clear()
                self._row_batch = None
            else:
                result.extend(self._buffer[:-needed - 1:-1])
                del self._buffer[-needed:]
        return result

    def fetchall(self):
        self._verify_fetchable('fetchall')
        if not self._rs:
            return []

        result, self._buffer = self._buffer, []
        self._row_batch = None
        result.reverse()
        try:
            with closing(self._record_batches()) as batches:
                append_batch_rows(
                    batches, result, self._decimal_indexes, lambda: self._iter._has_next)
        except BaseException:
            # A failed conversion can race the next JDBC read. The cursor
            # cannot rewind a forward-only ResultSet to recover those rows.
            self._fetch_failed = True
            raise
        return result

    def _take_buffered_batch(self):
        start = self._row_batch.num_rows - len(self._buffer)
        batch = self._row_batch.slice(start)
        self._buffer.clear()
        self._row_batch = None
        return batch

    def _record_batches(self, *, streaming=False, compact=False):
        emit_empty = streaming
        if self._exhausted_schema is not None and self._buffer:
            # A row fetch ran while the stream was suspended on a yield.
            yield self._take_buffered_batch()
            return
        if self._exhausted_schema is None:
            it = self._get_iter(bulk=True)
            if streaming:
                self._open_streams += 1
            close_on_exit = True
            try:
                while self._iter is it:
                    if self._buffer:
                        emit_empty = False
                        yield self._take_buffered_batch()
                    elif it._has_next:
                        emit_empty = False
                        yield _next_record_batch(it, compact=compact)
                    else:
                        self._exhausted_schema = it._arrow_schema
                        break
            except GeneratorExit:
                if streaming and self._iter is it:
                    self._open_streams -= 1
                    if self._open_streams:
                        # All streams on this statement share one position.
                        # A sibling can still be suspended on this iterator.
                        close_on_exit = False
                    elif it._has_next:
                        # Preserve the schema for a later fetch. Reclassifying
                        # on a NULL row can change it on dynamic drivers.
                        self._resume_plan = it.getReadPlan(), it._arrow_schema
                    else:
                        self._exhausted_schema = it._arrow_schema
                raise
            except BaseException:
                self._fetch_failed = True
                raise
            finally:
                # A suspended generator can outlive the original statement.
                if close_on_exit and self._iter is it:
                    self._close_iter()
        # Some forward-only drivers reject next() after the end of the
        # result. Keep the schema for a subsequent typed empty Arrow read.
        if emit_empty and self._exhausted_schema is not None:
            import pyarrow as pa

            schema = self._exhausted_schema
            yield pa.RecordBatch.from_arrays(
                [pa.array([], type=field.type) for field in schema], schema=schema)

    # optional nextset() unsupported

    arraysize = 1

    def setinputsizes(self, sizes):
        pass

    def setoutputsize(self, size, column=None):
        pass

    def fetch_arrow_batches(self):
        """
        Fetch results as Arrow RecordBatches (zero-copy, native Arrow format).

        This is the most efficient way to retrieve data for Arrow-native workflows.
        Returns a generator that yields pyarrow.RecordBatch objects.

        Example:
            for batch in cursor.fetch_arrow_batches():
                # Process Arrow batch directly (zero-copy)
                df = batch.to_pandas()  # If you need pandas
                # OR: process with any Arrow-compatible library

        Returns:
            Generator[pyarrow.RecordBatch]: Arrow RecordBatches from the query result

        Note:
            This avoids converting each cell to a Python object for Arrow-native workflows.

            Batches are imported zero-copy through the Arrow C Data
            Interface, so every Arrow type the JVM produces is supported,
            including ARRAY columns and decimal256.

            DECIMAL/NUMERIC columns beyond decimal256 capacity (declared
            precision > 76, or unbounded numerics) arrive as utf8 carrying
            jdbc_type/jdbc_precision/jdbc_scale field metadata, so consumers
            can recover the intended type and cast deliberately.
        """
        return self._arrow_batches(self._rs)

    def _arrow_batches(self, result, *, compact=False):
        # Bind even an unstarted stream to the statement that created it.
        if result is None:
            raise Error("No result set")
        if self._rs is not result:
            return
        self._verify_fetchable("fetch_arrow_batches")

        import pyarrow as pa
        schema = fallback = None

        def with_metadata(batch):
            nonlocal schema, fallback
            try:
                if schema is None:
                    schema = batch.schema
                    fallback = _decimal_fallback_indexes(schema, self._jdbc_decimal_info())
                    for index, info in fallback.items():
                        field = schema.field(index).with_metadata(_decimal_field_metadata(*info))
                        schema = schema.set(index, field)
                if fallback:
                    return pa.RecordBatch.from_arrays(batch.columns, schema=schema)
                return batch
            except BaseException:
                # The JDBC position advanced before metadata was applied.
                # Invalidate sibling streams too. Closing the generator alone
                # would treat this as cancellation and skip the failed rows.
                self._fetch_failed = True
                self._close_iter()
                raise

        with closing(self._record_batches(streaming=True, compact=compact)) as batches:
            # Neither generator should retain the last batch while suspended.
            yield from map(with_metadata, batches)

    def fetch_arrow_table(self):
        """
        Fetch all results as a single pyarrow.Table.

        This is a convenience method that collects all RecordBatches into one Table.

        Example:
            table = cursor.fetch_arrow_table()
            df = table.to_pandas()  # Efficient conversion to pandas

        Returns:
            pyarrow.Table: Complete result set as an Arrow Table
        """
        import pyarrow as pa
        batches = list(self._arrow_batches(self._rs, compact=True))
        if not batches:
            # Return empty table with inferred schema
            return pa.Table.from_arrays([])
        table = pa.Table.from_batches(batches)
        # Cast fallback columns back to decimal256 when the data fits.
        fallback = _decimal_fallback_indexes(
            table.schema, self._jdbc_decimal_info())
        for index in fallback:
            old_field = table.schema.field(index)
            column = table.column(index)
            if pa.types.is_list(old_field.type):
                # DECIMAL ARRAY fallback: scan the string elements, then
                # cast the child utf8 -> decimal256 when they all fit.
                elements = (value
                            for chunk in column.chunks
                            for row in chunk.to_pylist() if row is not None
                            for value in row if value is not None)
            else:
                elements = (value for chunk in column.chunks
                            for value in chunk.to_pylist())
            max_digits, max_scale = _infer_decimal_widths(elements, common_scale=True)
            if max_digits is None or max_digits > 76 or max_scale > 76:
                continue
            if pa.types.is_list(old_field.type):
                target = pa.list_(pa.decimal256(max(max_digits, 1), max_scale))
            else:
                target = pa.decimal256(max(max_digits, 1), max_scale)
            try:
                casted = column.cast(target)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                continue
            jdbc_type, precision, scale = fallback[index]
            field = pa.field(
                old_field.name, target, nullable=old_field.nullable,
                metadata=_decimal_field_metadata(jdbc_type, precision, scale))
            table = table.set_column(index, field, casted)
        return table

    def fetch_df(self):
        """
        Fetch all results as a pandas DataFrame (optimized Arrow path).

        This is more efficient than fetchall() + manual pandas conversion
        because it uses Arrow's optimized pandas conversion.

        Example:
            df = cursor.fetch_df()
            # Work with DataFrame directly

        Returns:
            pandas.DataFrame: Query result as a pandas DataFrame
        """
        try:
            import pandas  # noqa: F401
        except ImportError:
            raise ImportError(
                "fetch_df() requires pandas. "
                "Install it with: pip install jaydebeapiarrow[pandas]"
            ) from None
        table = self.fetch_arrow_table()
        df = table.to_pandas()
        # Columns still utf8 (beyond decimal256) become Decimal objects too,
        # so every decimal column has the same object dtype.
        fallback = _decimal_fallback_indexes(
            table.schema, self._jdbc_decimal_info())
        for index in fallback:
            # Positional access: column names may repeat. isetitem replaces
            # the column wholesale (needed for the modern str dtype); pandas
            # < 1.5 falls back to iloc assignment, where string columns are
            # still object dtype. Decimal ARRAY columns arrive as lists of
            # strings; rebuild each element.
            def to_decimal(v):
                if isinstance(v, str):
                    return _to_decimal(v)
                if hasattr(v, "tolist"):
                    # to_pandas() materializes list cells as ndarrays
                    v = v.tolist()
                if isinstance(v, list):
                    return [_to_decimal(e) if isinstance(e, str) else e
                            for e in v]
                return v

            column = df.iloc[:, index].map(to_decimal)
            if hasattr(df, 'isetitem'):
                df.isetitem(index, column)
            else:
                df.iloc[:, index] = column
        return df

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

# Data Mapping

JayDeBeApiArrow converts JDBC data types through two stages: **JDBC to Arrow** (in the JVM) and **Arrow to Python** (on the Python side). This page documents the mapping and known limitations.

## Type Mapping Table

Arrow fields allow NULL even when the source column is declared NOT NULL.
Some JDBC drivers return the source constraint for columns on the unmatched
side of an outer join. The reader checks the actual returned values.

### Numeric Types

| JDBC Type | Arrow Type | Python Type | Notes |
|---|---|---|---|
| `INTEGER` | `Int32` or `Int64` | `int` | Xerial SQLite uses `Int64` because later rows can exceed the width inferred from the first value. |
| `BIGINT` | `Int64` | `int` | |
| `SMALLINT` | `Int16` | `int` | |
| `TINYINT` | `Int8` | `int` | |
| Integer types explicitly reported as unsigned | `UInt8`, `UInt16`, `UInt32`, `UInt64` | `int` | Includes Connector/J type names ending in ` UNSIGNED` |
| `BOOLEAN` / `BIT` | `Boolean` | `bool` | |
| `FLOAT` / `REAL` | `Float32` | `float` | |
| `DOUBLE` | `Float64` | `float` | |
| `DECIMAL` / `NUMERIC` (precision up to 38) | `Decimal128` | `decimal.Decimal` | Full precision preserved |
| `DECIMAL` / `NUMERIC` (precision 39-76) | `Decimal256` | `decimal.Decimal` | Full precision preserved |
| `DECIMAL` / `NUMERIC` (precision above 76, or unbounded) | `Utf8` | `decimal.Decimal` | String fallback; see [High-Precision Decimals](#high-precision-decimals) |

### String Types

| JDBC Type | Arrow Type | Python Type | Notes |
|---|---|---|---|
| `VARCHAR` | `Utf8` | `str` | |
| `CHAR` / `NCHAR` | `Utf8` | `str` | |
| `NVARCHAR` | `Utf8` | `str` | |
| `LONGVARCHAR` / `LONGNVARCHAR` | `Utf8` | `str` | |
| `CLOB` / `NCLOB` | `Utf8` | `str` | |
| `OTHER` | `Utf8` | `str` | Fallback via `getString()` - all `OTHER` columns (e.g. PostgreSQL `inet`, `interval`, `uuid`, `json`/`jsonb`, ranges; HSQLDB `OBJECT`) |

### Temporal Types

| JDBC Type | Arrow Type | Python Type | Notes |
|---|---|---|---|
| `DATE` | `Date32` | `datetime.date` | |
| `TIME` | `Time32` | `datetime.time` | Millisecond resolution when supplied by the driver |
| `TIME_WITH_TIMEZONE` | `Utf8` | `str` | Fallback - not natively supported by Arrow |
| `TIMESTAMP` | `Timestamp` | `datetime.datetime` | Naive (no timezone) |
| `TIMESTAMP_WITH_TIMEZONE` | `Timestamp(tz=UTC)` | `datetime.datetime` | Timezone-aware, UTC |

### Binary Types

| JDBC Type | Arrow Type | Python Type | Notes |
|---|---|---|---|
| `BINARY` | `Binary` | `bytes` / `memoryview` | |
| `VARBINARY` | `Binary` | `bytes` / `memoryview` | |
| `BLOB` | `Binary` | `bytes` / `memoryview` | |
| `LONGVARBINARY` | `Binary` | `bytes` / `memoryview` | |

### Special Types

| JDBC Type | Arrow Type | Python Type | Notes |
|---|---|---|---|
| `ARRAY` | `list` | `list` | Nested list per element type (e.g. `[1, 2, 3]` for `INT ARRAY`) |
| `SQLXML` | `Utf8` | `str` | Fallback via `getString()` |
| `ROWID` | `Utf8` | `str` | Fallback via `getString()` |
| `NCLOB` | `Utf8` | `str` | Fallback via `getString()` (`CLOB` is handled natively) |
| `TIME_WITH_TIMEZONE` | `Utf8` | `str` | Fallback - not natively supported by Arrow |
| `DATALINK` | `Utf8` | `str` | Fallback via `getString()` |

## How Type Detection Works

The `ExplicitTypeMapper` in `arrow-jdbc-extension.jar` inspects `ResultSetMetaData` to build a per-column type mapping. It handles driver-specific quirks:

1. **Standard types** - JDBC type codes like `Types.INTEGER`, `Types.VARCHAR` are mapped directly
2. **Unknown type codes** - Some drivers use non-standard codes (e.g., Oracle `BINARY_DOUBLE` = 101). The mapper falls back to matching the column type *name* against known patterns, and maps anything still unrecognized to `VARCHAR` (string via `getString()`)
3. **Misreported types** - Some drivers misreport types (e.g., SQLite reports `TIME` as `VARCHAR`). The mapper detects these by comparing type code against type name

## Known Limitations

### Timestamp limits

A timestamp is stored as a signed 64-bit count of microseconds from the Unix
epoch. A value outside that range, including PostgreSQL positive and negative
infinity, raises `DatabaseError` during the read. Cast these fields to text
in the query to preserve the original spelling. Arrow can still represent
some finite dates outside Python's years 1–9999. Use the column's integer
microseconds when those dates cannot be converted to Python objects.

### Arrow-Unsupported Types

These types are **not natively supported** by the Arrow JDBC adapter. They are mapped to `VARCHAR` and returned as strings via `getString()`:

- **`OTHER`** - Returned as string, for **every** `OTHER` column regardless of type name: PostgreSQL `inet`, `cidr`, `macaddr`, `interval`, geometric types, `hstore`, `citext`, `tsvector`, `tsquery`, range types, `json`/`jsonb`, `uuid`, `xml`, `void`, and HSQLDB `OTHER`/`OBJECT` columns, among others. (Previously only type names containing `JSON`, `UUID`, or `XML` were auto-detected.)
- **Vendor-specific type codes** - Codes without a `java.sql.Types` constant (Oracle `INTERVALYM`/-103, `INTERVALDS`/-104, `VECTOR`/-105..-108, `BFILE`/-13, `JSON`/2016; SQL Server `DATETIMEOFFSET`/-155, `SQL_VARIANT`/-156, `GUID`/-145) are returned as strings too, unless the type name identifies a better representation (`BINARY_DOUBLE`/`BINARY_FLOAT` → `DOUBLE`, `*TIMESTAMP*` names → `TIMESTAMP`/`TIMESTAMP_WITH_TIMEZONE`).
- **`SQLXML`** - Returned as string via `getString()`.
- **`ROWID`** - Returned as string (e.g., Oracle `ROWID` pseudo-columns).
- **`NCLOB`** - Returned as string (`CLOB` is handled natively).
- **`TIME_WITH_TIMEZONE`** - Not natively supported. Falls back to string representation.
- **`DATALINK`** - Returned as string.

Structured types — `STRUCT`, `JAVA_OBJECT`, `DISTINCT`, `REF`, `REF_CURSOR` — have no flat representation and fail fast at fetch time with a `DatabaseError` naming the column, JDBC type, and type name (e.g. PostgreSQL composite types and `refcursor`). Cast them to text in SQL if you need their contents ([#153](https://github.com/HenryNebula/jaydebeapiarrow/issues/153)).

### High-Precision Decimals

The reader chooses a decimal width from the declared precision and scale.
For example, a column declared as `NUMERIC(4,5)` needs five fractional places
to preserve `0.01234`. A scale of -2 adds two integer places. The following
limits apply after these adjustments.

- Up to 38 digits: Arrow `decimal128`
- 39 to 76 digits: Arrow `decimal256`
- Above 76 digits, or with no declared precision (e.g. PostgreSQL `numeric`): transferred as `Utf8`, because no Arrow decimal type can hold the value

String-fallback columns carry `jdbc_type` / `jdbc_precision` / `jdbc_scale` field metadata. All fetch paths restore exact `decimal.Decimal` values from these strings, so decimals round-trip with full precision at any width. If such a column holds non-numeric text (drivers can report text as NUMERIC — most notably SQLite columns declared with an unrecognized type name such as `JSON`), the raw string is returned instead of raising. In the Arrow-native paths (`fetch_arrow_batches`, `fetch_arrow_table`) fallback columns stay `utf8` with the metadata attached; `fetch_arrow_table` additionally casts a column back to `decimal256` when the returned data fits within 76 digits.

`DECIMAL` / `NUMERIC` ARRAY columns use the same fallback: element precision is not available from JDBC metadata, so elements always transfer as strings. The row fetch paths (`fetchone`, `fetchmany`, `fetchall`) restore every element to an exact `decimal.Decimal` — including values beyond decimal256 — and preserve NULL arrays and NULL elements ([#121](https://github.com/HenryNebula/jaydebeapiarrow/issues/121)). On the Arrow-native paths, decimal arrays arrive as `list<utf8>` with `jdbc_type` field metadata; `fetch_arrow_table` casts the elements back to `decimal256` when they fit within 76 digits, and `fetch_df` rebuilds `decimal.Decimal` elements ([#125](https://github.com/HenryNebula/jaydebeapiarrow/issues/125)).

### Driver-Specific Quirks

#### Trino

Trino exposes arrays as `array(type)`. The reader uses boxed JDBC values
for arrays of signed integers, real and double values, booleans, varchar,
varbinary, dates and decimals. This preserves empty lists, NULL arrays and
NULL elements even when the driver lacks a nested result set. The scope is
one-dimensional arrays with these element types.

#### SQLite

- **TIME type**: SQLite JDBC reports `TIME` columns as `VARCHAR`. This is auto-detected and corrected.
- **NUMERIC/DECIMAL precision**: SQLite stores all numeric values as doubles internally, so precision information from `ResultSetMetaData` is unreliable.

#### Oracle

- **BINARY_DOUBLE**: Oracle JDBC reports this with type code 101 (non-standard). Auto-detected by type name matching.
- **TIMESTAMP WITH TIME ZONE**: Type code varies between `ojdbc8` (101) and `ojdbc11` (2013). Auto-detected by type name matching.
- **BIGINT**: Not supported natively by some Oracle JDBC driver versions.

#### PostgreSQL

- **TIMESTAMPTZ**: Reported as `Types.TIMESTAMP` by the PostgreSQL JDBC driver. Auto-detected by checking if the type name is `"timestamptz"` and overriding to `TIMESTAMP_WITH_TIMEZONE`.
- **bit(n)**: Reported as `Types.BIT` with type name `"bit"` — identical metadata to `boolean` (`"bool"`) — and pgjdbc cannot convert multi-bit strings to boolean. JDBC metadata cannot distinguish `bit(1)` from `bit(n)`, so every `bit` column is returned as its string form (`'10101'`); `boolean` columns are unaffected.
- **timetz (TIME WITH TIME ZONE)**: Reported as `Types.TIME`, and the time conversion silently mangles the offset. Returned as the driver rendering with the offset preserved (`'10:30:00+02'`).

### Parameter Binding

| Python Type | JDBC Type | Example |
|---|---|---|
| `str` | `VARCHAR` | `"hello"` |
| `int` | `INTEGER` | `42` |
| `float` | `DOUBLE` | `3.14` |
| `bool` | `BOOLEAN` | `True` |
| `decimal.Decimal` | `DECIMAL` | `Decimal("10.50")` |
| `datetime.datetime` | `TIMESTAMP` | `datetime(2024, 1, 15, 10, 30)` |
| `datetime.date` | `DATE` | `date(2024, 1, 15)` |
| `datetime.time` | `TIME` | `time(10, 30, 0)` |
| `bytes` / `bytearray` | `BINARY` | `b"\x00\x01\x02"` |
| `None` | `NULL` | `None` (uses `setNull()` internally) |
| `list` | `ARRAY` | `[1, 2, 3]` converted to Java array |

`None` parameters are handled via JDBC `setNull()` rather than `setObject(i, null)` for driver compatibility (e.g., Teradata rejects `setObject` with null).

`list` parameters are converted to Java arrays (`int[]`, `String[]`, etc.) and bound via `setObject()`. The ARRAY column type is supported for both reading and writing with drivers that implement `java.sql.Array`.

## Comparison with Parent JayDeBeApi

| Column Type | Parent (jaydebeapi) | Fork (jaydebeapiarrow) |
|---|---|---|
| `TIMESTAMP` | `str` | `datetime.datetime` (naive) |
| `TIME` | `str` | `datetime.time` |
| `DATE` | `str` | `datetime.date` |
| `DECIMAL` / `NUMERIC` | `float` / `int` | `decimal.Decimal` (full precision) |
| `BINARY` | `str` | `bytes` / `memoryview` |
| `TIMESTAMP_WITH_TIMEZONE` | Raw Java object | `datetime.datetime` (timezone-aware) |
| `ARRAY` | Raw Java object | `list` (read and write) |

See [Differences](differences.md) for the full list of changes from the parent project.

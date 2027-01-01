# Design

## Overview

JayDeBeApiArrow is a Python [DB-API 2.0](http://www.python.org/dev/peps/pep-0249/) driver that connects to any database with a JDBC driver. It's a fork of [jaydebeapi](https://github.com/baztian/jaydebeapi), redesigned around **Apache Arrow** for high-performance data transfer between the JVM and Python.

The same reader handles every JDBC driver. Every result passes through Arrow.
For DB-API rows, the last step creates Python values and tuples. Applications
that accept columnar data can keep the Arrow batches.

```mermaid
flowchart LR
    DB[(Database)] --> Driver[JDBC ResultSet]
    Driver --> Java[Arrow vectors in Java]
    Java -->|Arrow C Data| Arrow[PyArrow RecordBatch]
    Arrow --> Table[Arrow batches or table]
    Arrow -->|Bulk conversion| Rows[Python tuples]
    Table --> Pandas[pandas DataFrame]
```

## Reading a result set

A row-by-row Python JDBC adapter crosses the Python–Java boundary for each value.
For five million rows and four columns, that means twenty million individual values.
The shared reader retrieves those values inside the JVM. Python interacts with
the resulting Arrow batches and their schema. The JDBC driver still determines
how much data it buffers at query execution and how it communicates with the server.

### From JDBC to Arrow

1. `ExplicitTypeMapper` inspects the result metadata, including driver-specific
   overrides and array element types. It records which columns may require decimal
   restoration so Python can limit its metadata calls. The reader treats result
   fields as nullable. An outer join can return NULL for a column that the
   driver describes using the base table’s NOT NULL constraint.
2. `JdbcBatchIterator` builds a schema and reads the result once in column order.
   For primitive numeric and boolean getters the reader only checks `wasNull()`
   when the value could indicate SQL NULL. Numeric columns use the Arrow data
   buffer directly. The validity bits start set and the reader clears them for
   SQL NULLs. UTF-8 and binary columns get an end offset for every row, including
   NULL and empty values. Their data buffers can grow independently of the offsets.
   The reader drains JDBC binary streams before asking for the next column and
   shares one scratch buffer across those streams. For suitable long strings it
   reuses a bounded encoder scratch buffer. Both text paths use Java's UTF-8
   replacement policy for malformed input.
3. Bulk reads start with a small batch. The next window depends on the byte count
   and number of columns. The reader shares an 8 MiB estimate for variable-width
   payloads across columns. When choosing the next batch size it also targets
   1 MiB per text column, based on the average encoded width. The limit avoids
   large string buffers while preserving the maximum window for columns of
   32 bytes or less. Neither estimate can bound a single large value.
   The first and later adaptive windows also limit the total cell count. An
   explicit `arrow_batch_bytes` target reserves space for values, offsets and
   validity bits before allocating the first batch. A per-cursor JDBC fetch hint
   is independent of this target. Each batch owns its vectors. The iterator
   releases partially filled vectors if a read fails.
4. The Arrow C Data Interface transfers ownership of buffer references to PyArrow.
   The first batch supplies a schema that later batches can reuse. Columns are
   matched by position so duplicate labels are safe. Reading the next batch,
   exporting it and closing the Java root take one JPype call. Java rounds large
   allocations to 1 KiB segments. Adding a validity bitmap to a power-of-two
   data buffer no longer doubles its reservation.

For retained tables, a sharp drop in text or binary width can leave a large data
buffer almost empty even when the row window is full. The adaptive reader checks
for data buffers of at least 64 KiB with at most a quarter of the capacity in use.
It also checks fixed-width and variable-width scalar vectors when the last batch
occupies less than a quarter of its row window after an earlier batch.

For either case the JVM packs a vector only if its total reservation is at least
64 KiB and its aligned contents use at most a quarter of that reservation.
It copies the live data into one smaller allocation before export. Each buffer
starts at a multiple of 64 bytes from the start of the allocation. The transfer
to PyArrow still shares the buffers. Streaming and DB-API row methods skip this
copy.

### Choosing JDBC getters

The reader normally uses typed JDBC getters. It inspects public driver metadata
once per result set to recognize a few cases where `getBytes()` avoids a round
trip through Java strings. Every route writes the same Arrow vectors.

* For pgjdbc, the driver type, built-in column OID, field-size setting and
  representation determine eligibility. UTF-8 text, decoded `bytea`, text
  `float8` and ISO or integer-binary timestamps without a time zone can use
  bytes. Date formats outside the recognized range use the typed getter.
* For MySQL Connector/J, the reader can copy ASCII values from UTF-8
  `VARCHAR` columns and bytes from `VARBINARY` columns. Client-side
  prepared statements using the text protocol can also provide numeric bytes
  for signed `BIGINT` and `DOUBLE` columns. Server-side prepared statements
  keep their typed numeric getters.
* Missing optional metadata, unknown drivers and wrapped result sets retain
  the standard path. The reader leaves connection properties, transactions
  and the query unchanged.

### Arrays and time values

The reader can copy boxed signed integers, booleans, floating-point values,
strings and binary values directly from a JDBC array. It uses a nested result
set for drivers that expose a primitive array without a NULL mask, an unexpected
element class or no object array. A known incompatible component class lets
later arrays in the batch skip the extra materialization. Trino returns boxed
arrays and does not offer a nested result set. Its date and decimal elements
use the driver's JDBC dates and exact decimal values. The reader closes the nested
cursor and frees JDBC array locators on success and failure, where supported.

Timestamp array elements use the same microsecond conversion as single values. For zoned
timestamps, the reader requests an `OffsetDateTime` and converts the instant to
UTC. Drivers without this conversion use `getTimestamp` with a UTC calendar.
A naive timestamp keeps the local date and time. Conversion checks the
signed 64-bit microsecond range, including before the Unix epoch. Each legacy timestamp
consumer reuses one UTC calendar. The reader propagates known disconnects,
timeouts and cancellations without retrying a legacy getter.

### DB-API rows

`fetchall()` converts compatible columns in bulk and zips them into tuples.
When NumPy is absent, Python can use Arrow's offsets and typed buffers. For
short text and naive microsecond timestamps, it can also join groups of up to
4,096 values in Arrow, split them in Python and parse ISO timestamps. An
embedded NUL changes the split count, so the reader decodes that column from
its offsets. It checks timestamp bounds before formatting. Null values are
masked out before the conversion and restored afterward. The list reader
uses a slice of the child array to preserve null elements and empty lists.
Without NumPy it leaves columns with more than 131,072 children to PyArrow
to limit extra references to flattened values.

Tuple conversion preserves query order and column position.
One conversion worker can overlap this work with the next JDBC read. Only the caller touches JDBC. At most one conversion is outstanding.
The caller retains each batch through conversion and joins the worker on error or
completion. Batches of at least 8,192 rows can overlap up to 8 MiB of logical
data. A wide batch with at least 2,048 rows and 65,536 cells can overlap up to
4 MiB. Smaller or oversized batches convert on the calling thread. If the
first eligible batch exhausts the result, the caller can avoid starting the
worker. Releasing an older Arrow object during garbage collection can attach a
Python worker to the JVM.
The private conversion worker detaches on exit.

`fetchone()` and `fetchmany()` share a buffer. Large `fetchmany(size)` calls can use
larger conversion windows. The next `fetchone()` returns to the small default window
after consuming any outstanding rows. The cursor keeps the original Arrow batch until the buffer is empty so a switch to an Arrow fetch can return the
unconsumed slice without reconstructing columns from Python objects.
A suspended stream releases its reference to the batch it just yielded. The
caller can retain that batch independently. Closing a stream early leaves the
result position on the cursor. At end of
input the cursor keeps the schema so a later fetch can return an empty typed
table without advancing a forward-only result again.

### Arrow and pandas

`fetch_arrow_batches()` yields batches without creating Python tuples.
`fetch_arrow_table()` keeps all the chunks and may cast decimal fallback columns
when the values fit. `fetch_df()` additionally converts the table to pandas.
The [benchmarks](benchmarks.md) describe which work each measurement includes.

## Architecture

```mermaid
flowchart TB
    subgraph Python["Python Process"]
        Connect[connect] --> JPype[JPype Bridge]
        Cursor[Cursor] --> JPype
        JPype <-->|JNI| JVM["Java JVM"]
    end

    subgraph JVM["Java JVM (started on first connect)"]
        DM[DriverManager]
        Driver[JDBC Driver JARs]
        Ext[arrow-jdbc-extension.jar]
        TM[ExplicitTypeMapper]
        Alloc[Arrow Allocator]
    end

    subgraph Transfer["Data Transfer"]
        CDI[Arrow C Data Interface]
    end

    Driver --> DM
    Ext --> TM
    Ext --> Alloc
    DM --> DB[(Database)]
    Alloc --> CDI --> PyArrow[pyarrow]

    style JPype fill:#42A5F5,color:#fff
    style Ext fill:#4CAF50,color:#fff
    style CDI fill:#FF9800,color:#fff
```

### Python Layer

- **`connect()`** - entry point that starts the JVM (if needed), loads JDBC drivers, and returns a DB-API connection
- **`Connection`** - wraps a Java `Connection` with transaction management and context manager support
- **`Cursor`** - provides both standard DB-API fetch methods and Arrow-specific methods
- **JPype Bridge** - the JNI layer connecting Python to the JVM

### Java Layer

- **arrow-jdbc-extension.jar** - bundled with the Python package, handles all in-JVM data conversion
- **ExplicitTypeMapper** - inspects column metadata from each JDBC driver and builds a per-column type mapping, compensating for driver-specific quirks (see [Data Mapping](data-mapping.md))
- **Arrow Allocator** - shared memory pool for Arrow vectors

### Data Transfer

Python allocates the top-level C structures. Java exports the schema with
`Data.exportSchema` and the columns through a temporary struct view with
`Data.exportVector`. PyArrow imports them with `pa.RecordBatch._import_from_c`.
The caller releases unconsumed exports on failure. After a successful import,
the shared allocator tracks the buffers until the last Arrow owner releases them.
A batch can outlive its cursor and connection. Keep the JVM running for the
lifetime of any shared buffers.

## JVM Lifecycle

The JVM starts on the first `connect()` call and persists for the lifetime of the Python process. JPype does **not** support `fork()` after JVM startup - see [Usage](usage.md#fork-safety) for workarounds.

# Usage

## Installation

```bash
pip install JayDeBeApiArrow
```

Requires Python 3.9+ and a JDK (8+). JPype and PyArrow are installed automatically as dependencies.

### Optional extras

```bash
pip install "JayDeBeApiArrow[pandas]"   # pandas DataFrame support
pip install "JayDeBeApiArrow[fast]"     # NumPy row conversion
```

Or with uv:

```bash
uv add "JayDeBeApiArrow[pandas]"
uv add "JayDeBeApiArrow[fast]"
```

### Development

```bash
git clone https://github.com/HenryNebula/jaydebeapiArrow.git
cd jaydebeapiArrow
bash test/build.sh
uv sync --group dev
```

## Drop-In Replacement

JayDeBeApiArrow is a **drop-in replacement** for the original [jaydebeapi](https://github.com/baztian/jaydebeapi). If your code uses jaydebeapi today, simply change the import:

```python
# Before
import jaydebeapi

# After
import jaydebeapiarrow
```

Everything else - `connect()`, `execute()`, `fetchall()`, `fetchone()`, `fetchmany()`, `executemany()`, parameter binding, transactions - works identically. No code changes needed.

The driver converts JDBC results to Arrow record batches inside the JVM.
Python converts each batch into DB-API tuples. See the [benchmarks](benchmarks.md)
for timings and the distinction between tuple reads and Arrow-only reads.

```python
import jaydebeapiarrow

conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",
    "jdbc:postgresql://host:5432/db",
    ["user", "password"],
    "/path/to/pgjdbc.jar"
)

curs = conn.cursor()
curs.execute("SELECT * FROM large_table")
rows = curs.fetchall()  # list of Python tuples
curs.close()
conn.close()
```

## Bulk reads across JDBC drivers

All JDBC drivers use the same reader. Java turns each result into Arrow batches
and passes their buffers to PyArrow. Row fetches then convert those batches to
tuples. The optional `fast` extra installs NumPy for this last step. Rebuild the
Java extension JAR before installing from a checkout.

```sh
bash test/build.sh
python -m pip install -e '.[fast]'
```

Use the usual DB-API methods. `cursor.fetchall()` returns a list of tuples.
If NumPy is available, batches of at least 128 rows convert common columns in bulk.
Unsupported types and values outside the fast conversion range use PyArrow's scalar conversion.
Without NumPy, the reader uses Arrow compute functions and Python's buffer protocol
for common numeric, text, binary, date, time, timestamp and list columns. It can
convert short strings and naive microsecond timestamps in groups of up to 4,096
values. Embedded NUL characters and empty strings survive conversion. SQL NULL
values become Python `None`.
Timestamp arrays mapped to Arrow timestamps preserve microseconds. Zoned values
use the UTC instant, including offsets that cross a date boundary.

For large results, `fetchall()` can convert one batch to Python objects on a worker while the
calling thread reads the next batch through JDBC. The worker never accesses the connection,
statement or result set. It finishes before `fetchall()` returns or raises. Small batches
and batches larger than 8 MiB convert on the calling thread. This releases oversized
buffers before the next read, even with an explicit row window. The returned list
still needs memory for every row. To bound Python memory, consume batches as they arrive.

```python
with conn.cursor() as cursor:
    cursor.execute("SELECT * FROM readings")
    for batch in cursor.fetch_arrow_batches():
        process(batch)
```

An adaptive bulk read starts with **up to 1,024 rows**. Later batches can grow to
32,768 rows. The reader targets about 8 MiB overall and limits the window to
131,072 cells, so very wide queries use shorter batches. The reader estimates the next batch
from the number of columns and the previous batch's byte counts. For each text
column it targets about 1 MiB of UTF-8 data. For example, a column averaging
256 encoded bytes per row limits the next window to 4,096 rows.
If variable-width values grow suddenly, the reader can close a batch
as soon as the current row takes the payload to the target. A single row can exceed
that target. Buffer capacity, Python objects and any memory the driver uses are extra.
The driver may materialize an entire JDBC array in memory. When an array
contains primitive values without a NULL mask, the reader uses the nested
result set to distinguish missing elements from zero and false.

With the default `arraysize`, `fetchone()` and small `fetchmany()` calls read
up to 1,024 rows into a shared buffer at a time. The same approximate 8 MiB
payload target applies when text, binary or array values are large. For large `fetchmany(size)`
calls, the window can grow to match the request within the bulk limits. A later
`fetchone()` goes back to the smaller window. A switch to `fetchall()` or an
Arrow fetch resumes adaptive batching. For a fixed window, leave
`cursor.arrow_batch_bytes` at its default of `None` and set
`cursor.arraysize` above one before the first fetch. For example, `cursor.arraysize = 1024`
keeps the previous conversion window. A fixed window has a minimum of 1,024 rows.
The setting also controls how many rows `fetchmany()` returns by default.

When you retain an entire table, `fetch_arrow_table()` can compact large,
mostly empty buffers in the JVM before exporting them. This helps when a
query ends just past a batch boundary or a column of long text or binary
values gives way to short values or NULLs. Only adaptive table reads can
trigger this copy. `fetch_arrow_batches()` and the row methods skip it.

A cursor can switch between row and batch fetches. Multiple batch generators
on the same cursor share a single position. Each fetch advances it for all
readers. Closing one generator leaves unread rows available to the others.
Closing the cursor or executing another statement ends that result.

If a JDBC read or row conversion fails, execute the statement again before
fetching more rows. A forward-only result set may already have advanced past
the failed batch. Subsequent fetches raise `ProgrammingError` until a new
statement executes.

Arrow fields allow NULL because
some drivers report a base column’s NOT NULL constraint even in an outer join.

If you replace the Python package or rebuild the extension JAR, restart any existing
JVM. A previously loaded extension can have an incompatible C Data interface.

### Arrow batch size in bytes

Set `cursor.arrow_batch_bytes` before the first fetch of a result to target
a smaller or larger Arrow batch. For example, this targets 512 KiB per batch
when reading a wide result.

```python
with conn.cursor() as cursor:
    cursor.arrow_batch_bytes = 512 * 1024
    cursor.execute("SELECT * FROM readings")
    for batch in cursor.fetch_arrow_batches():
        process(batch)
```

Use an integer from 1 through 2,147,483,647. The target applies to row and Arrow
fetches, including after closing a batch generator. Later changes apply to the
next result. Set `None` to restore the usual adaptive 8 MiB target or fixed row
window. With an explicit byte target, the row window set by `arraysize` above
one becomes a ceiling and batches may be shorter. The usual adaptive row and
column limits still apply. The default count for `fetchmany()` stays the same.

The target estimates Arrow data, null bitmaps and offsets. A single large row
can overshoot it. Allocation padding, JDBC buffering, conversion work and any
batches or rows you retain also use memory. Smaller batches can increase the
number of Java calls. Process batches as they arrive to avoid retaining the
whole result in `fetch_arrow_table()` or `fetchall()`.

### JDBC fetch size

A JDBC driver can buffer a whole result during `execute()`, before Arrow conversion
starts. Set `cursor.jdbc_fetch_size` **before** execution to ask the driver for
a particular number of rows per fetch. The setting applies to subsequent
`execute()` calls on this cursor. It leaves the active result and `executemany()`
unchanged.

```python
with conn.cursor() as cursor:
    cursor.jdbc_fetch_size = 8192
    cursor.execute("SELECT * FROM readings")
    for batch in cursor.fetch_arrow_batches():
        process(batch)
```

The default `None` leaves the driver's fetch settings alone. Set an integer
from 0 through 2,147,483,647 to call JDBC `setFetchSize()` on each new statement.
Zero asks the driver to ignore the hint. A driver may ignore a positive hint
or require additional connection settings. If the driver rejects the hint,
`execute()` raises an error without retrying the statement.

This hint does not limit the result size or guarantee a memory bound. It leaves
autocommit and transaction boundaries unchanged. Use `cursor.arraysize` to
control the Arrow conversion window and the default `fetchmany()` count.

## Native Arrow API

Choose the method that matches the data your application needs. Each fetch consumes
rows, so execute the query again to try another method on the same result.

```python
with conn.cursor() as cursor:
    cursor.execute("SELECT * FROM large_table")
    table = cursor.fetch_arrow_table()
    # The table remains readable after the cursor closes.
```

| Method | Returns | When to use it |
|---|---|---|
| `fetchone()` | `tuple` or `None` | Read one row |
| `fetchmany()` | `list[tuple]` | Process a fixed number of Python rows at a time |
| `fetchall()` | `list[tuple]` | Materialize all remaining Python rows |
| `fetch_arrow_batches()` | `Iterator[pyarrow.RecordBatch]` | Process columnar batches incrementally |
| `fetch_arrow_table()` | `pyarrow.Table` | Retain all remaining batches as a table |
| `fetch_df()` | `pandas.DataFrame` | Convert the result to pandas with the `pandas` extra installed |

Arrow batches share buffers with the JVM. Release batches, tables and any views of them
before shutting down the JVM. A module-level reference that survives until interpreter
shutdown can produce a Java C Data release warning. Keeping these objects in a function
lets Python release them when the function returns.

See [Benchmarks](benchmarks.md) for separate timings of tuple and Arrow reads.

## Connecting

### Basic Connection

```python
conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",          # JDBC driver class name
    "jdbc:postgresql://host:5432/db", # JDBC connection URL
    ["user", "password"],             # credentials (list or dict)
    "/path/to/pgjdbc.jar"             # driver JAR path(s)
)
```

### Connection Properties (Dict)

```python
conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",
    "jdbc:postgresql://host:5432/db",
    {
        "user": "user",
        "password": "password",
        "ssl": "true",
        "loginTimeout": "10"
    },
    "/path/to/pgjdbc.jar"
)
```

### PostgreSQL bulk read settings

The shared reader works with ordinary connection properties. For a large pgjdbc
read on a dedicated connection, the [benchmark](benchmarks.md#postgresql-and-psycopg2)
also tests binary transfer and JDBC fetch hints of 8,192 and 32,768 rows
inside a transaction. These settings leave the Arrow conversion window adaptive.

```python
import jaydebeapiarrow


def read_postgres(url, user, password, jar):
    properties = {
        "user": user,
        "password": password,
        "prepareThreshold": "-1",
    }
    with jaydebeapiarrow.connect("org.postgresql.Driver", url, properties, jars=[jar]) as conn:
        conn.jconn.setAutoCommit(False)
        try:
            with conn.cursor() as cursor:
                cursor.jdbc_fetch_size = 8192
                cursor.execute("SELECT * FROM benchmark_test")
                return cursor.fetchall()
        finally:
            conn.rollback()
```

For this SELECT, pgjdbc can use binary transfer for supported types. A fetch window
allows it to read the result in chunks inside a transaction. The example ends its
dedicated read transaction with a rollback. Use your application's transaction
boundaries when a connection also carries writes. `fetchall()` still retains the
full Python list. To process one batch at a time, consume `fetch_arrow_batches()`
inside the cursor block instead.

For this five-million-row test, setting `cursor.jdbc_fetch_size = 32768`
reduced the time to fetch all tuples in both measured rounds with NumPy. A larger hint can reduce round trips and give
the driver more rows to buffer. Compare both settings with representative
row widths, especially when the result includes large values.

The prepare threshold is specific to pgjdbc. The fetch hint uses standard JDBC
`setFetchSize()`. Other drivers decide whether and how to honor it. If a connection
already sets pgjdbc's `defaultRowFetchSize`, leave `cursor.jdbc_fetch_size` at
`None` to preserve that default.

### Context Manager

```python
with jaydebeapiarrow.connect(
    "org.hsqldb.jdbcDriver",
    "jdbc:hsqldb:mem:.",
    ["SA", ""],
    "/path/to/hsqldb.jar"
) as conn:
    with conn.cursor() as curs:
        curs.execute("SELECT * FROM customers")
        print(curs.fetchall())
```

### `connect()` Parameters

| Parameter | Type | Description |
|---|---|---|
| `jclassname` | `str` | Fully-qualified Java driver class name |
| `url` | `str` | JDBC connection URL |
| `driver_args` | `list` or `dict` or `None` | `[user, password]` or connection properties dict |
| `jars` | `str` or `list[str]` or `None` | Path(s) to JDBC driver JAR(s). Also works on an already-running JVM (see [Starting the JVM Yourself](#starting-the-jvm-yourself)) |
| `libs` | `str` or `list[str]` or `None` | Path(s) to native libraries |
| `jvm_args` | `list[str]` or `None` | Extra JVM arguments passed to `startJVM()`. Only takes effect on the first `connect()` call (when the JVM is started). Ignored on subsequent calls. |
| `experimental` | `dict` or `None` | Experimental feature flags. See [Experimental Features](#experimental-features). |

### Starting the JVM Yourself

Usually you let `connect()` start the JVM (it builds the classpath from `jars`, adds the module opens Arrow needs, and honors `jvm_args` for anything else). If other code in your process starts the JVM first, `connect()` still works: `jars` are loaded dynamically via a `URLClassLoader`, and the packaged Arrow extension is loaded the same way when missing from the classpath.

```python
import jpype
import jaydebeapiarrow

jpype.startJVM(
    jpype.getDefaultJVMPath(),
    "--enable-native-access=ALL-UNNAMED",          # your own JVM flags
    "--add-opens=java.base/java.nio=ALL-UNNAMED",  # required by Arrow (Java 9+)
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    ignoreUnrecognized=True,
)

# No classpath needed above — jars load dynamically:
conn = jaydebeapiarrow.connect(
    "org.h2.Driver", "jdbc:h2:mem:test", ["sa", ""],
    jars="h2.jar",
)
```

!!! warning "Module opens cannot be granted after JVM start"
    Arrow's memory layer must reflect on `java.nio`, which requires `--add-opens=java.base/java.nio=ALL-UNNAMED` at JVM startup on JDK 16+ (older JDKs permit it by default). When the flag is missing, `connect()` fails fast with that guidance instead of an obscure `InaccessibleObjectException` at first fetch.

!!! note "`sun.misc.Unsafe` deprecation warnings on JDK 24+ (suppressed by default)"
    The bundled Arrow/Netty stack still relies on the `sun.misc.Unsafe` memory-access methods that JDK 24+ [deprecates for removal](https://openjdk.org/jeps/498) (upstream migration is tracked in [arrow-java #511](https://github.com/apache/arrow-java/issues/511)). Left alone, the JVM prints a one-time `terminally deprecated method` warning on the first query. `connect()` therefore starts the JVM with `--sun-misc-unsafe-memory-access=allow`, which restores the pre-JDK 24 behavior and keeps logs clean. The option does not exist on JDK ≤ 22 and is simply ignored there. To see the warnings again — or to watch readiness for the eventual removal — pass your own mode in `jvm_args`, e.g. `--sun-misc-unsafe-memory-access=warn`; a user-supplied value always wins. The bundled extension deliberately uses Arrow's netty-free memory backend, which works under every mode on JDK 24+ — Arrow's default netty-backed allocator does not (explicit `=warn`/`=debug` crash it during class initialization, [arrow-java #728](https://github.com/apache/arrow-java/issues/728)). `=deny` still fails by design: the stack genuinely needs `sun.misc.Unsafe` until the FFM migration lands. If you [start the JVM yourself](#starting-the-jvm-yourself), add the flag to your own `startJVM()` call.

!!! note "Drivers with external dependencies"
    Drivers whose JARs reference libraries they don't bundle (e.g. sqlite-jdbc needs `slf4j`) work out of the box here: the packaged extension JAR's shaded `slf4j` backs them as a fallback. If you supply your own copy of such a library in `jars`, yours always wins — bring the API *and* a matching binding (a lone API jar gives you slf4j's default no-op logging with a "no providers found" notice).

## Cursor Methods

### Standard DB-API 2.0

```python
curs = conn.cursor()

# Execute queries
curs.execute("SELECT * FROM users WHERE age > %s", (25,))
curs.execute("INSERT INTO users (name, age) VALUES (?, ?)", ("Alice", 30))

# Batch inserts
curs.executemany(
    "INSERT INTO users (name, age) VALUES (?, ?)",
    [("Bob", 25), ("Carol", 28), ("Dave", 32)]
)

# Fetch results
row = curs.fetchone()          # single tuple or None
rows = curs.fetchmany(100)     # list of tuples
all_rows = curs.fetchall()     # all remaining rows
```

### Arrow-Specific Methods

```python
# Zero-copy Arrow record batches
for batch in curs.fetch_arrow_batches():
    print(batch.num_rows)
    # batch is a pyarrow.RecordBatch

# Single Arrow table (concatenates all batches)
table = curs.fetch_arrow_table()
# table is a pyarrow.Table

# Direct to pandas DataFrame (requires pandas: pip install jaydebeapiarrow[pandas])
df = curs.fetch_df()
# df is a pandas.DataFrame
```

## Cursor Attributes

| Attribute | Description |
|---|---|
| `rowcount` | Number of rows produced/affected by the last `execute*()`. `-1` if no execute has been performed or the count cannot be determined (e.g. SELECT queries). |
| `lastrowid` | The auto-generated key from the last `INSERT` on a table with an identity/auto-increment column. `None` if no key was generated or the table has no identity column. Uses JDBC `getGeneratedKeys()`. |
| `arrow_batch_bytes` | Optional Arrow batch size target in bytes. Defaults to `None`. |
| `jdbc_fetch_size` | Optional JDBC row-count hint for future `execute()` calls. Defaults to `None`. |
| `description` | Column metadata for the last query. `None` before execution. |

!!! note "Oracle limitation"
    Oracle JDBC returns ROWID instead of the numeric identity value via `getGeneratedKeys()`. For Oracle, `lastrowid` will always be `None`. Use `RETURNING INTO` for Oracle-specific identity retrieval.

## Parameter Binding

```python
curs.execute("SELECT * FROM users WHERE name = ? AND age > ?", ("Alice", 25))
curs.execute("INSERT INTO events (ts, value) VALUES (?, ?)",
             (datetime(2024, 1, 15, 10, 30), Decimal("99.99")))
```

See [Data Mapping - Parameter Binding](data-mapping.md#parameter-binding) for the full type mapping table.

## Connection Management

```python
# Check the JDBC connection's autocommit setting when managing transactions.
conn.commit()
conn.rollback()

# Close connection
conn.close()

# Connection info
print(conn.jconn)           # underlying Java Connection object
```

## Fork Safety

JPype does not support `fork()` after the JVM has started. JayDeBeApiArrow enforces this with a PID check: if `connect()` detects that the process was forked after JVM startup, it raises `InterfaceError` with an actionable message.

### Thread Safety

The JVM is started exactly once, guarded by a `threading.Lock`. Multiple threads can call `connect()` concurrently - the first thread to acquire the lock starts the JVM; all others wait and then reuse the already-running JVM. Each thread that calls into JPype gets attached to the JVM automatically.

### Process Patterns

| Pattern | Works | Notes |
|---|---|---|
| Single process, multiple threads | Yes | JVM started once, shared across threads |
| `gunicorn --preload` with lazy connections | Yes | Fork happens before JVM start, each worker starts its own JVM |
| `gunicorn` without `--preload` | No | Fork happens after JVM start in parent, PID check fails |
| `multiprocessing` (spawn) | Yes | New process starts fresh, no fork |
| `multiprocessing` (fork) | No | Fork copies JVM state, which is unsafe |

### Workaround: Dynamic Classpath

For forked processes that need to connect, enable the DriverShim pattern:

```python
conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",
    "jdbc:postgresql://host:5432/db",
    ["user", "password"],
    "/path/to/pgjdbc.jar",
    experimental={"dynamic_classpath": True}
)
```

This bypasses the fork-after-JVM-start guard and loads JDBC drivers dynamically via `URLClassLoader`. Note that shared JVM state from the parent process is still present.

## Experimental Features

### Dynamic Classpath Loading

Since dynamic loading became the default for already-running JVMs (see [Starting the JVM Yourself](#starting-the-jvm-yourself)), the `experimental={'dynamic_classpath': True}` flag now has one remaining purpose: it forces drivers through the **DriverShim pattern** (new JARs loaded via Java's `URLClassLoader`, a shim proxy registered with `DriverManager`) even when the driver class is already on the classpath, and it bypasses the fork-after-JVM-start guard — which is what makes it suitable for `gunicorn --preload` workers.

!!! warning "Experimental"
    This feature is experimental and may change in future versions.

## Logging

When `connect()` starts the JVM, Java-side logging is configured for you:

- SLF4J is routed into `java.util.logging` (JUL) — the bundled extension JAR
  carries the `slf4j-jdk14` binding, so Arrow, netty and JDBC-driver logs all
  flow through JUL.
- The JVM receives `-Djava.util.logging.config.file=` pointing at a packaged
  `logging.properties` with root level `WARNING` and a single-line console
  format. INFO chatter (`org.apache.arrow.memory ...`) is off by default;
  warnings and errors still print to stderr.

Bring your own JUL config to change level or format — the default injection is
skipped as soon as you pass `java.util.logging.config.file` (or `.class`)
yourself:

```python
conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",
    "jdbc:postgresql://host:5432/db",
    ["user", "password"],
    jvm_args=["-Djava.util.logging.config.file=/path/to/logging.properties"],
)
```

The packaged file (at `site-packages/jaydebeapiarrow/logging.properties`) is a
good template. As with all `jvm_args`, it only takes effect on the `connect()`
that starts the JVM.

!!! note "Pre-started JVMs are untouched"
    The default is injected only when `connect()` starts the JVM. If you call
    `jpype.startJVM()` yourself, configure `java.util.logging` however you like.

!!! warning "Bundled SLF4J binding"
    The extension JAR contains an SLF4J-to-JUL binding. Adding another binding
    (Logback, `log4j-slf4j2-impl`, ...) to the classpath makes SLF4J warn about
    multiple providers and pick one, following classpath order (`jars=` first,
    then `CLASSPATH`, then the bundled extension). Passing a binding via `jars=`
    does **not** replace the bundled one — use the `CLASSPATH` environment
    variable or your own `startJVM()` for that.

For quick debug output from the JDBC bridge itself, see [Debugging](#debugging).

## Debugging

Enable Java-level debug logging from the JDBC bridge:

```python
import jaydebeapiarrow
jaydebeapiarrow.set_debug(True)

# Now connect and run queries - Java JUL debug messages will appear in stderr
```

## Supported Databases

Any database with a JDBC driver should work. Confirmed compatibility:

| Database | Driver Class |
|---|---|
| PostgreSQL | `org.postgresql.Driver` |
| MySQL | `com.mysql.cj.jdbc.Driver` |
| SQLite (Xerial) | `org.sqlite.JDBC` |
| Oracle | `oracle.jdbc.OracleDriver` |
| SQL Server | `com.microsoft.sqlserver.jdbc.SQLServerDriver` |
| DB2 | `com.ibm.db2.jcc.DB2Driver` |
| HSQLDB | `org.hsqldb.jdbcDriver` |
| Apache Drill | `org.apache.drill.jdbc.Driver` |
| Trino | `io.trino.jdbc.TrinoDriver` |
| Teradata | `com.teradata.jdbc.TeraDriver` |
| Netezza | `org.netezza.Driver` |
| Mimer SQL | `com.mimer.jdbc.Driver` |

## Troubleshooting

### JAVA_HOME not set

```
RuntimeError: Unable to start JVM
```

Set the `JAVA_HOME` environment variable:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk
```

### JVM already started (fork issue)

```
InterfaceError: Cannot use jaydebeapiarrow in a forked process.
```

Use `gunicorn --preload` with lazy connections, or enable dynamic classpath - see [Fork Safety](#fork-safety).

### Non-ASCII characters garbled

Some JDBC drivers (notably IBM Db2) convert strings through the JVM's default
charset. When that default is not UTF-8 (e.g. `ANSI_X3.4-1968` on minimal
server locales), non-ASCII characters — umlauts, CJK, emoji — raise
`java.io.CharConversionException` during result-set traversal.

Add JVM encoding argument or set environment variable:

```python
conn = jaydebeapiarrow.connect(
    "org.postgresql.Driver",
    "jdbc:postgresql://host:5432/db",
    ["user", "password"],
    "/path/to/pgjdbc.jar",
    jvm_args=["-Dfile.encoding=UTF-8"]
)
```

```bash
JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8" python your_script.py
```

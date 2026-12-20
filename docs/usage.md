# Usage

## Installation

```bash
pip install JayDeBeApiArrow
```

Requires Python 3.9+ and a JDK (8+). JPype and PyArrow are installed automatically as dependencies.

### Optional extras

```bash
pip install "JayDeBeApiArrow[pandas]"   # pandas DataFrame support
```

Or with uv:

```bash
uv add "JayDeBeApiArrow[pandas]"
```

### Development

```bash
git clone https://github.com/HenryNebula/jaydebeapiArrow.git
cd jaydebeapiArrow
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

The drop-in path still benefits from the Arrow fast path under the hood: data is converted to Arrow record batches in-JVM (bypassing the slow row-by-row JPype serialization), then converted to Python tuples for DB-API 2.0 compatibility. This alone gives a **~6.8x speedup** over the original jaydebeapi at 5M rows.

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
rows = curs.fetchall()  # standard DB-API - but ~7x faster than jaydebeapi
curs.close()
conn.close()
```

## Native Arrow API

For maximum performance, use the Arrow-native methods to skip the tuple conversion entirely:

```python
with conn.cursor() as curs:
    curs.execute("SELECT * FROM large_table")

    # Streaming - yields pyarrow.RecordBatch objects (memory-efficient for huge results)
    for batch in curs.fetch_arrow_batches():
        print(batch.num_rows)

    # All-at-once - returns a single pyarrow.Table
    table = curs.fetch_arrow_table()

    # Direct to pandas
    df = curs.fetch_df()
```

| Method | Returns | Speedup vs jaydebeapi | Use Case |
|---|---|---|---|
| `fetchall()` / `fetchone()` / `fetchmany()` | `tuple` / `list[tuple]` | ~6.8x | Drop-in replacement, DB-API compatibility |
| `fetch_arrow_batches()` | `Iterator[pyarrow.RecordBatch]` | ~23.7x | Streaming large results |
| `fetch_arrow_table()` | `pyarrow.Table` | ~23.7x | All data at once |
| `fetch_df()` | `pandas.DataFrame` | ~23.7x | Quick path to pandas (requires `pip install jaydebeapiarrow[pandas]`) |

The performance gap between Drop-in and Native grows with column count, because the tuple conversion cost scales linearly with the number of cells. See [Benchmarks](benchmarks.md) for details.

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
# Transactions (autocommit is off by default)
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

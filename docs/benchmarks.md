# JDBC read benchmarks

The adaptive reader improved `fetchall()` throughput in **23 of 24** driver
and query combinations. Across those 24 comparisons the median speedup was
**2.62×** with the optional NumPy extra and **2.46×** without NumPy. Counting
rows in streamed Arrow batches improved by a median **1.15×** with NumPy
installed. This smaller gain makes sense because streaming skips Python tuple
creation.

These are local measurements of the adaptive reader during development,
compared with the [previous Arrow reader at 9b3ed76](https://github.com/HenryNebula/jaydebeapiarrow/commit/9b3ed76663837367e3a843fc6686ea2e7c58da7a).
The measurements predate two corrections for mixed-width SQLite integers
and unsigned `fetchmany()` arguments. The figures below describe the measured
workloads. Performance depends on the JDBC driver, server, data and network.

## PostgreSQL and psycopg2

Each client read the same five million rows into a Python list of tuples.
Each row held an integer, a double, a 32-character string and a timestamp.
With default connections, the adaptive reader with NumPy handled **1.03 million
rows per second**. That is 4.29× the previous throughput and 1.43× the
throughput of standalone psycopg2 on this workload.

| Reader | Median time | Peak client RSS |
| --- | ---: | ---: |
| Previous Arrow reader | 20.866 s | 4.17 GiB |
| Standalone psycopg2 | 6.951 s | 2.12 GiB |
| Adaptive Arrow without NumPy | 5.876 s | 4.58 GiB |
| Adaptive Arrow with NumPy | 4.861 s | 4.12 GiB |

Each reader ran in two fresh processes, in opposite order. Each process
read 200,000 rows and then the full table once to warm up. The table reports
the median of eight subsequent reads, four per process. Each read opened a
new connection. Timing includes execution, retrieval and close, and excludes
connection setup and cursor creation. Peak resident set size (RSS) includes
both warmups and the full list, plus the JVM in JDBC processes.

The JDBC client used almost twice as much memory as psycopg2 at default
settings. In a separate experiment, a [dedicated pgjdbc transaction](usage.md#postgresql-bulk-read-settings)
with binary transfer and a 32,768-row JDBC fetch hint took 3.056 s and peaked
at 1.84 GiB with NumPy. An 8,192-row hint took 3.482 s and peaked at 1.87 GiB.
Those runs used just the 200,000-row warmup. The library leaves pgjdbc
connection properties and transaction boundaries under application control.

## Six JDBC drivers

The table shows one million mixed rows with default connection settings.
The two time columns measure `fetchall()`. The streaming column compares
`fetch_arrow_batches()` on the same two builds. Ratios above 1× favor the
adaptive reader.

| Driver | Previous | Adaptive with NumPy | Tuple speedup | Streaming speedup |
| --- | ---: | ---: | ---: | ---: |
| HSQLDB | 2.091 s | 0.504 s | 4.14× | 1.15× |
| SQLite | 2.869 s | 0.949 s | 3.02× | 1.12× |
| PostgreSQL | 2.388 s | 0.663 s | 3.60× | 1.49× |
| MySQL | 3.480 s | 1.464 s | 2.38× | 1.24× |
| Apache Drill | 2.223 s | 0.506 s | 4.39× | 1.11× |
| Trino | 2.198 s | 2.222 s | 0.99× | 0.96× |

Each driver also returned 100,000 mixed, nullable and wide rows. Mixed
rows contain an ID, a double, a 32-character string and an integer bucket.
The nullable query sets every third double, fourth string and fifth bucket
to NULL. The wide query repeats the four fields five times. MySQL generated
rows during the query. The other engines scanned prepared tables. HSQLDB
and SQLite ran in process.

Both methods alternated on a single connection in each process. The second
process reversed method and build order. Each measurement includes query
execution and fetching. Columnar reads counted rows. A separate pass checked
every field, Python type, ID and Arrow buffer after timing. Each speedup uses
the ratio of the two median times for that workload. The summary gives
each workload equal weight. Tuple gains held in both orders for 23 of 24
cases, and streaming improved in 20 of 24 cases overall.

**Memory varied by workload.** With NumPy, the median of the 24 peak RSS
ratios was 4.7% higher than the previous reader. Six peaks were lower or
equal and 16 were within 10% of the previous peak or lower. Trino with
100,000 mixed rows had the largest increase at 27.8%. These peaks include
setup, warmups and both APIs in the same process. Arrow buffers, Python
values, driver buffering and JVM heap behavior all contribute. See
[bulk reads](usage.md#bulk-reads-across-jdbc-drivers) for memory controls.

## Reproducing the comparison

The [benchmark guide](https://github.com/HenryNebula/jaydebeapiarrow/blob/dev/benchmark/README.md)
describes the fixtures, iteration counts and commands for `benchmark/reader.py`.
Use separate processes for each checkout. Rebuild the extension JAR for each
one so that Java and Python agree on the reader API.

The test host ran Linux x86-64, CPython 3.14.2, JDK 21, JPype 1.7.0,
PyArrow 24.0.0, NumPy 2.4.4 and psycopg2 2.9.12. The six-driver comparison
used a 1,600 MiB JVM heap limit and four active processors. The five-million-row
comparison used the JVM defaults. The database versions were PostgreSQL 16.16,
MySQL 8.0.46, HSQLDB 2.7.2, SQLite JDBC 3.45.1.0, Drill 1.21.0 and Trino 461.
Other supported drivers were outside the live performance comparison.

# Benchmark Suite

## Adaptive Arrow reader

Use `reader.py` on Linux to reproduce the [adaptive reader comparison](../docs/benchmarks.md).
It reports individual timings, medians and peak client RSS. Start in the
repository root. Build the extension in **each** checkout and use the same
JDK, Python environment and JDBC driver versions. The baseline is `9b3ed76`.
Keep the script and working directory fixed when changing which checkout
provides the library.

```sh
bash test/build.sh
bash test/download_jdbc_drivers.sh
uv sync --group dev --extra fast
export READER_ROOT="$PWD"
export CLASSPATH='test/jars/*'
PYTHONPATH="$READER_ROOT" JAVA_TOOL_OPTIONS='-Xmx1600m -XX:ActiveProcessorCount=4' \
    uv run --no-sync python benchmark/reader.py hsqldb --shape mixed \
    --rows 100000 --warmups 5 --iterations 11
```

For the baseline, set `READER_ROOT` to its absolute checkout path. Repeat
each pair of runs in reverse build order, adding `--reverse` to start with
the Arrow API. Pool each method's measured seconds from both runs before
taking its median. Use the higher of the two RSS peaks. Each process also
checks all returned values and Arrow buffers outside the timed reads.

| Shape | Rows | Warmups | Iterations per method |
| --- | ---: | ---: | ---: |
| mixed | 100,000 | 5 | 11 |
| nullable | 100,000 | 5 | 9 |
| wide | 100,000 | 4 | 7 |
| mixed | 1,000,000 | 2 | 5 |

Choose `hsqldb`, `sqlite`, `postgres`, `mysql`, `drill` or `trino`.
External drivers use the integration tests' `JY_*` settings. Use disposable
databases with permission to create and drop the generated fixture tables.
Trino needs the memory catalog. Drill needs writable `dfs.tmp` and changes
a join option for the current session. MySQL uses a read-only CTE.

### Five million PostgreSQL tuples

The prepared shape uses `BENCH_DB_*` settings from the prerequisites below.
**Preparation replaces the benchmark_test table.** Use a dedicated test
database and prepare it once for all clients. Run each client in its own
process. Keep JVM defaults and unset the classpath so the PostgreSQL driver
loads from the explicit JAR path in `compare_performance.py`.

```sh
unset CLASSPATH
uv run --no-sync python benchmark/prepare_data.py --rows 5000000 --columns 4
PYTHONPATH="$READER_ROOT" uv run --no-sync python benchmark/reader.py postgres \
    --shape prepared --rows 5000000 --warmups 1 --iterations 4
uv run --no-sync python -I benchmark/reader.py psycopg2 \
    --shape prepared --rows 5000000 --warmups 1 --iterations 4
```

The prepared run adds a 200,000-row warmup before the full-table warmup.
It measures `fetchall()` on fresh connections and checks the JDBC result
against an independent ordered psycopg2 cursor after timing. Reverse the
client order in the second round. The standalone psycopg2 control runs
without importing the JDBC package or PyArrow.

## Original PostgreSQL suite

This directory contains performance benchmarks comparing different methods for fetching data from PostgreSQL through JDBC.

## Overview

The benchmark compares **4 methods** for fetching data:

1. **Psycopg2** - Native Python PostgreSQL adapter (baseline comparison)
2. **Original** - Original `jaydebeapi` implementation using JDBC
3. **Arrow (Drop-in)** - `jaydebeapiarrow` using `fetchall()` (drop-in replacement)
4. **Arrow (Native)** - `jaydebeapiarrow` using zero-copy Arrow batches for optimal performance

## Test Configurations

### Variable Rows Test (default)
Tests performance with increasing row counts:
- **Datasets**: 1M, 5M, 10M rows
- **Columns**: Fixed at 4 columns
- **Command**: `python benchmark/compare_performance.py --test-type rows`

### Variable Columns Test
Tests performance with increasing column counts:
- **Datasets**: 4, 20, 40 columns
- **Rows**: Fixed at 1M rows
- **Command**: `python benchmark/compare_performance.py --test-type columns`

## Prerequisites

### 1. PostgreSQL Database

You need a running PostgreSQL instance. Connection settings are configurable via environment variables:

```bash
# Environment variables (with defaults)
BENCH_DB_HOST=localhost
BENCH_DB_PORT=15432
BENCH_DB_NAME=test_db
BENCH_DB_USER=user
BENCH_DB_PASS=password
```

To set up the database:

```bash
# Create database and user
createdb test_db
psql -c "CREATE USER user WITH PASSWORD 'password';"
psql -c "GRANT ALL PRIVILEGES ON DATABASE test_db TO user;"
```

### 2. Python Dependencies

Install required packages:

```bash
# From project root
uv sync --group dev
```

Key dependencies:
- `jpype1` - JVM bridge for JDBC
- `pyarrow` - Apache Arrow support
- `pandas` - Data manipulation
- `psycopg2` - PostgreSQL adapter for baseline comparison
- `jaydebeapi` - Original JDBC wrapper
- `jaydebeapiarrow` - This package (Arrow-accelerated version)

## Running the Benchmarks

### Quick Start (Automated)

The easiest way to run all benchmarks:

```bash
bash benchmark/run_benchmark.sh
```

This script will:
1. Create a fresh virtual environment in `benchmark/.venv_bench`
2. Install all dependencies
3. Download the PostgreSQL JDBC driver
4. Run the variable rows benchmark

### Manual Execution

If you prefer to run benchmarks manually:

```bash
# 1. Download JDBC driver (if not already present)
bash test/download_jdbc_drivers.sh

# 2. Run variable rows benchmark (default)
python benchmark/compare_performance.py

# OR run variable columns benchmark
python benchmark/compare_performance.py --test-type columns
```

### Running Individual Benchmark Modes

You can run specific benchmark modes directly:

```bash
# Baseline Psycopg2
python benchmark/compare_performance.py --mode psycopg2

# Original JayDeBeApi
python benchmark/compare_performance.py --mode original

# Arrow Drop-in (fetchall)
python benchmark/compare_performance.py --mode arrow-tuple

# Arrow Native (zero-copy)
python benchmark/compare_performance.py --mode arrow-native
```

## Benchmark Output

The benchmark runs **3 iterations** per test and reports:

- **Time** - Average execution time across iterations
- **Rows** - Number of rows fetched
- **Speedup** - Performance improvement relative to original `jaydebeapi`

Example output:
```
Dataset      | Method               | Time (s)   | Speedup
----------------------------------------------------------------
1000000      | Psycopg2             | 2.3456     | 5.23x
1000000      | Original             | 12.2654    | 1.00x
1000000      | Arrow (Drop-in)      | 3.1234     | 3.93x
1000000      | Arrow (Native)       | 1.8765     | 6.54x
```

## Files

- **`run_benchmark.sh`** - Automated setup and execution script
- **`compare_performance.py`** - Main benchmark coordinator and worker
- **`prepare_data.py`** - Test data generation utility
- **`download_jdbc_drivers.sh`** - Downloads JDBC drivers (in `test/`)

## Configuration

Connection settings can be overridden via environment variables:

```bash
export BENCH_DB_HOST=localhost
export BENCH_DB_PORT=15432
export BENCH_DB_NAME=test_db
export BENCH_DB_USER=user
export BENCH_DB_PASS=password
```

Other settings (driver path, iterations) can be modified in `compare_performance.py`:

```python
JDBC_DRIVER_PATH = "test/jars/postgresql-42.7.2.jar"
JDBC_CLASS = "org.postgresql.Driver"
QUERY = "SELECT * FROM benchmark_test"
ITERATIONS = 3
```

## Notes

- The **Original** method has a 5-minute timeout per iteration; if exceeded, performance is extrapolated from partial data
- Test data is automatically generated before each benchmark run
- The `benchmark_test` table is dropped and recreated for each test configuration
- All times are reported in seconds

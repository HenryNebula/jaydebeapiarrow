"""Check JDBC row values and measure Arrow throughput in one fresh process per reader.

Run from the repository root on Linux. See benchmark/README.md for the two
workloads, setup permissions and the procedure for comparing checkouts.
"""

import argparse
import gc
import json
import os
import resource
import sys
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from statistics import median
from time import perf_counter

DRIVERS = {
    "hsqldb": ("org.hsqldb.jdbcDriver", "jdbc:hsqldb:mem:reader", None),
    "sqlite": ("org.sqlite.JDBC", "jdbc:sqlite::memory:", None),
    "mysql": ("com.mysql.cj.jdbc.Driver", "jdbc:mysql://{host}:{port}/{db}", 13306),
    "drill": ("org.apache.drill.jdbc.Driver", "jdbc:drill:drillbit={host}:{port}", 31010),
    "trino": ("io.trino.jdbc.TrinoDriver", "jdbc:trino://{host}:{port}/memory/default", 18080),
    "postgres": ("org.postgresql.Driver", "jdbc:postgresql://{host}:{port}/{db}", 15432),
}


def connect(driver):
    import jaydebeapiarrow as jdbc

    name, url, port = DRIVERS[driver]
    prefix = "JY_PG_" if driver == "postgres" else f"JY_{driver.upper()}_"

    def setting(key, default):
        return os.environ.get(prefix + key, default)

    url = url.format(
        host=setting("HOST", "localhost"),
        port=setting("PORT", port),
        db=setting("DB", "test_db"),
    )
    props = {}
    if driver == "hsqldb":
        props = {"user": "SA", "password": ""}
    elif driver in ("mysql", "postgres"):
        props = {"user": setting("USER", "user"), "password": setting("PASSWORD", "password")}
    elif driver == "trino":
        props = {"user": setting("USER", "test")}
    return jdbc.connect(name, setting("URL", url), props)


def data_sql(driver, rows):
    """Build all rows inside the database. The four fields vary with the row ID."""
    if driver == "sqlite":
        return f"""
            WITH RECURSIVE seq(n) AS (
                SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < {rows}
            )
            SELECT CAST(n AS INTEGER) AS id, CAST(n * 0.25 AS REAL) AS metric,
                   CAST(printf('%032d', n) AS TEXT) AS label, CAST(n % 1000 AS INTEGER) AS bucket
            FROM seq
        """
    if driver == "mysql":
        # Split into two dimensions to fit MySQL's default recursion limit.
        return f"""
            WITH RECURSIVE seq(i) AS (
                SELECT 0 UNION ALL SELECT i + 1 FROM seq WHERE i < 999
            ), gen AS (
                SELECT a.i * 1000 + b.i + 1 AS n
                FROM seq a CROSS JOIN seq b WHERE a.i < {(rows + 999) // 1000}
            )
            SELECT n AS id, n * 0.25e0 AS metric, LPAD(n, 32, '0') AS label,
                   MOD(n, 1000) AS bucket FROM gen WHERE n <= {rows}
        """
    if driver == "hsqldb":
        source = f"UNNEST(SEQUENCE_ARRAY(1, {rows}, 1)) AS gen(n)"
    elif driver == "postgres":
        source = f"generate_series(1, {rows}) AS gen(n)"
    elif driver == "trino":
        # Each Trino sequence is limited to 10,000 entries.
        source = f"""(
            SELECT a * 1000 + b + 1 AS n
            FROM UNNEST(sequence(0, {(rows - 1) // 1000})) AS x(a)
            CROSS JOIN UNNEST(sequence(0, 999)) AS y(b)
        ) gen"""
    elif driver == "drill":
        digits = ", ".join(f"({i})" for i in range(10))
        size = len(str(rows - 1))
        joins = " CROSS JOIN ".join(f"(VALUES {digits}) AS d{i}(v)" for i in range(size))
        number = " + ".join(f"d{i}.v * {10**i}" for i in range(size))
        source = f"(SELECT 1 + {number} AS n FROM {joins}) gen"
    else:
        raise ValueError(f"No generated query for {driver!r}")
    fp = "DOUBLE PRECISION" if driver == "postgres" else "DOUBLE"
    return f"""
        SELECT n AS id, CAST(n AS {fp}) / 4 AS metric,
               LPAD(CAST(n AS VARCHAR(32)), 32, '0') AS label, MOD(n, 1000) AS bucket
        FROM {source} WHERE n <= {rows}
    """


@contextmanager
def workload(conn, driver, rows, shape):
    data = data_sql(driver, rows)
    if driver == "mysql":
        # A single read-only statement also works without temporary-table privileges.
        yield project(data, shape)
        return
    table = "jdbc_read_" + uuid.uuid4().hex
    if driver == "drill":
        # Drill's prepared statements cannot resolve session-local tables.
        table = f"dfs.tmp.{table}"
    if driver == "hsqldb":
        create = f"CREATE MEMORY TABLE {table} AS ({data}) WITH DATA"
    else:
        kind = "TABLE" if driver in ("drill", "trino") else "TEMPORARY TABLE"
        create = f"CREATE {kind} {table} AS {data}"
    with conn.jconn.createStatement() as statement:
        if driver == "sqlite":
            # Temporary tables can spill to disk even on a :memory: connection.
            statement.execute("PRAGMA temp_store = MEMORY")
        elif driver == "drill":
            # Allow the digit cross joins during setup in this session only.
            statement.execute("ALTER SESSION SET `planner.enable_nljoin_for_scalar_only` = false")
        statement.execute(create)
        try:
            if driver == "sqlite" and shape == "nullable":
                # Xerial infers CASE expression types from the current row.
                # Store the same NULL pattern in typed fixture columns so the
                # original and updated readers see stable JDBC metadata.
                for field, period in (("metric", 3), ("label", 4), ("bucket", 5)):
                    statement.execute(f"UPDATE {table} SET {field} = NULL WHERE id % {period} = 0")
                shape = "mixed"
            yield project(f"SELECT id, metric, label, bucket FROM {table}", shape)
        finally:
            statement.execute(f"DROP TABLE {table}")


def project(query, shape):
    """Use identical input data for different amounts of boxing and null handling."""
    if shape == "mixed":
        return query
    if shape == "wide":
        fields = ", ".join(
            f"{name} AS {name}_{k}" for k in range(5)
            for name in ("id", "metric", "label", "bucket")
        )
    else:
        fields = """id, CASE WHEN MOD(id, 3) = 0 THEN NULL ELSE metric END AS nullable_metric,
                    CASE WHEN MOD(id, 4) = 0 THEN NULL ELSE label END AS nullable_label,
                    CASE WHEN MOD(id, 5) = 0 THEN NULL ELSE bucket END AS nullable_bucket"""
    return "SELECT " + fields + " FROM (" + query + ") src"


def validate(records, count, shape):
    """Check all fields and every ID once without assuming a particular scan order."""
    seen = bytearray(count + 1)
    for row in records:
        if len(row) != (20 if shape == "wide" else 4):
            raise ValueError(f"Unexpected column count {len(row)}")
        if shape == "wide" and (
            row != row[:4] * 5 or tuple(map(type, row)) != tuple(map(type, row[:4])) * 5
        ):
            raise ValueError(f"Wide projection differs at ID {row[0]!r}")
        i, metric, label, bucket = row[:4]
        if not (type(i) is int and 1 <= i <= count and not seen[i]):
            raise ValueError(f"Invalid or duplicate id {i!r}")
        nullable = shape == "nullable"
        wanted = (
            None if nullable and i % 3 == 0 else i / 4,
            None if nullable and i % 4 == 0 else f"{i:032d}",
            None if nullable and i % 5 == 0 else i % 1000,
        )
        actual = (metric, label, bucket)
        if actual != wanted or tuple(map(type, actual)) != tuple(map(type, wanted)):
            raise ValueError(f"Unexpected row {row!r}")
        seen[i] = 1
    if sum(seen) != count:
        raise ValueError(f"Expected {count} rows, got {sum(seen)}")


def matrix_read(conn, query, method, args, verify=False):
    gc.collect()
    with conn.cursor() as cursor:
        start = perf_counter()
        cursor.execute(query)
        if method == "fetchall":
            records = cursor.fetchall()
            count = len(records)
        elif verify:
            validate(arrow_rows(cursor.fetch_arrow_batches()), args.rows, args.shape)
            return
        else:
            count = sum(batch.num_rows for batch in cursor.fetch_arrow_batches())
        elapsed = perf_counter() - start
        if count != args.rows:
            raise ValueError(f"Expected {args.rows} rows, got {count}")
        if verify:
            validate(records, args.rows, args.shape)
        return elapsed


def arrow_rows(batches):
    for batch in batches:
        batch.validate(full=True)
        yield from zip(*(col.to_pylist() for col in batch.columns))


def matrix(args):
    samples = {"fetchall": [], "arrow": []}
    with connect(args.driver) as conn, workload(
        conn, args.driver, args.rows, args.shape
    ) as query:
        for i in range(args.warmups + args.iterations):
            reverse = args.reverse ^ bool(i % 2)
            for method in reversed(samples) if reverse else samples:
                elapsed = matrix_read(conn, query, method, args)
                if i >= args.warmups:
                    samples[method].append(elapsed)
        peak = peak_mib()
        for method in samples:
            matrix_read(conn, query, method, args, verify=True)
    return samples, peak


def pg_connect(driver):
    # Keep the standalone psycopg2 measurement free of the JVM and PyArrow.
    if driver == "psycopg2":
        import psycopg2

        return psycopg2.connect(
            host=os.environ.get("BENCH_DB_HOST", "localhost"),
            port=os.environ.get("BENCH_DB_PORT", "15432"),
            dbname=os.environ.get("BENCH_DB_NAME", "test_db"),
            user=os.environ.get("BENCH_DB_USER", "user"),
            password=os.environ.get("BENCH_DB_PASS", "password"),
        )
    from compare_performance import get_connection_arrow

    return get_connection_arrow()


def prepared_read(driver, count, *, limit=False):
    gc.collect()
    sql = "SELECT * FROM benchmark_test"
    if limit:
        sql += f" LIMIT {count}"
    with closing(pg_connect(driver)) as conn, conn.cursor() as cur:
        start = perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
    elapsed = perf_counter() - start
    if len(rows) != count:
        raise ValueError(f"Expected {count} rows, got {len(rows)}")
    return elapsed


def verify_postgres(count):
    sql = "SELECT * FROM benchmark_test ORDER BY id"
    with closing(pg_connect("postgres")) as conn, conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    with closing(pg_connect("psycopg2")) as ref, ref.cursor(name="expected") as expected:
        expected.execute(sql)
        for i in range(0, count, 65536):
            if rows[i:i + 65536] != expected.fetchmany(65536):
                raise ValueError(f"PostgreSQL rows differ in the block starting at {i}")
        if len(rows) != count or expected.fetchone() is not None:
            raise ValueError("PostgreSQL row counts differ")


def prepared(args):
    prepared_read(args.driver, min(200_000, args.rows), limit=True)
    for _ in range(args.warmups):
        prepared_read(args.driver, args.rows)
    samples = [prepared_read(args.driver, args.rows) for _ in range(args.iterations)]
    peak = peak_mib()
    if args.driver == "postgres":
        verify_postgres(args.rows)
    return {"fetchall": samples}, peak


def peak_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("driver", choices=[*DRIVERS, "psycopg2"])
    parser.add_argument("--shape", choices=["mixed", "wide", "nullable", "prepared"],
                        default="mixed", help="prepared reads the existing PostgreSQL fixture")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument("--iterations", type=int, default=11)
    parser.add_argument("--reverse", action="store_true", help="start with the Arrow API")
    args = parser.parse_args()
    if args.rows < 1 or args.iterations < 1 or args.warmups < 0:
        parser.error("use positive row and iteration counts and nonnegative warmups")
    if args.shape == "prepared":
        if args.driver not in ("postgres", "psycopg2") or args.reverse:
            parser.error("prepared supports postgres and psycopg2 with fetchall only")
    elif args.driver == "psycopg2" or args.rows > 1_000_000:
        parser.error("generated fixtures require a JDBC driver and at most 1,000,000 rows")

    result = vars(args).copy()
    if args.driver != "psycopg2":
        import jaydebeapiarrow

        root = Path(jaydebeapiarrow.__file__).resolve().parent.parent
        if os.getenv("READER_ROOT") and root != Path(os.environ["READER_ROOT"]).resolve():
            raise RuntimeError(f"Wrong reader imported from {root}")
        result["numpy"] = getattr(sys.modules.get("numpy"), "__version__", None)
    samples, peak = prepared(args) if args.shape == "prepared" else matrix(args)
    result["seconds"] = samples
    result["median_seconds"] = {name: median(t) for name, t in samples.items()}
    result["peak_mib"] = peak
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

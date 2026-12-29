"""Create, append to, and time travel a native Delta table with DuckDB 2.

Run in an isolated environment, without changing a global DuckDB install:

    uv venv --python 3.14 /tmp/duckdb-delta-example
    uv pip install --python /tmp/duckdb-delta-example/bin/python 'duckdb>=2.0.0,<3'
    /tmp/duckdb-delta-example/bin/python notebooks/duckdb_delta_example.py

Native Delta table creation requires DuckDB 2.0 or newer. All example data is
created under a temporary directory and removed when the script exits.
"""

from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb


def main() -> None:
    """Run the isolated Delta table example."""
    with TemporaryDirectory(prefix="duckdb-delta-example-") as directory:
        table_path = Path(directory) / "events"
        with duckdb.connect() as connection:
            connection.execute("INSTALL AND LOAD delta")
            connection.execute(f"ATTACH '{table_path.as_uri()}' AS events (TYPE delta)")
            connection.execute("CREATE TABLE events.events (id BIGINT, region VARCHAR) PARTITIONED BY (region)")
            connection.execute("INSERT INTO events VALUES (1, 'eu')")
            connection.execute("INSERT INTO events VALUES (2, 'us')")

            current = connection.execute("SELECT * FROM events ORDER BY id").fetchall()
            historical = connection.execute("SELECT * FROM events AT (VERSION => 1) ORDER BY id").fetchall()
            assert current == [(1, "eu"), (2, "us")]
            assert historical == [(1, "eu")]
            print(f"Current rows: {current}")
            print(f"Rows at Delta version 1: {historical}")


if __name__ == "__main__":
    main()


import os
import sys

import psycopg
from psycopg import sql


# 只允許清理這兩張正式日誌表
TABLES = ("logs", "audit_logs")

# 每一筆交易最多刪除 100 筆
BATCH_SIZE = int(os.getenv("DELETE_BATCH_SIZE", "100"))


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def delete_expired_rows(
    conn: psycopg.Connection,
    table: str,
) -> int:
    total_deleted = 0
    batch_number = 0

    # Identifier 用白名單的表名組合，避免 SQL 注入
    table_identifier = sql.Identifier("newapi_logs", table)

    query = sql.SQL("""
        WITH expired_ids AS (
            SELECT id
            FROM {}
            WHERE created_at IS NOT NULL
              AND created_at < FLOOR(
                  EXTRACT(
                      EPOCH FROM (
                          CURRENT_TIMESTAMP - INTERVAL '6 months'
                      )
                  )
              )::BIGINT
            ORDER BY created_at ASC, id ASC
            LIMIT %s
        )
        DELETE FROM {} AS target
        WHERE target.id IN (
            SELECT id FROM expired_ids
        )
        RETURNING target.id
    """).format(table_identifier, table_identifier)

    while True:
        try:
            with conn.cursor() as cur:
                cur.execute(query, (BATCH_SIZE,))
                deleted_count = len(cur.fetchall())

            # 每批獨立提交，避免長交易和大量記憶體累積
            conn.commit()

        except Exception:
            conn.rollback()
            raise

        if deleted_count == 0:
            break

        batch_number += 1
        total_deleted += deleted_count

        print(
            f"[{table}] batch={batch_number}, "
            f"deleted={deleted_count}, total={total_deleted}",
            flush=True,
        )

    print(
        f"[{table}] cleanup completed, total deleted={total_deleted}",
        flush=True,
    )

    return total_deleted


def main() -> None:
    if not 1 <= BATCH_SIZE <= 1000:
        raise ValueError("DELETE_BATCH_SIZE must be between 1 and 1000")

    conn = psycopg.connect(
        host=required_env("PGHOST"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "postgres"),
        user=required_env("PGUSER"),
        password=required_env("PGPASSWORD"),
        sslmode=os.getenv("PGSSLMODE", "require"),
        connect_timeout=20,
        application_name="newapi-log-retention",
    )

    try:
        print("Connected to TiDB PostgreSQL-compatible database.")

        for table in TABLES:
            delete_expired_rows(conn, table)

        print("All log-retention jobs completed successfully.")

    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FATAL: log retention failed: {exc}", file=sys.stderr)
        sys.exit(1)

"""Optional SQL adapter helpers for SQL sensors and SQL tasks."""

from __future__ import annotations

import importlib
import re
import sqlite3
import uuid
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

MAX_SQL_RESULT_ROWS = 100
_URL_CREDENTIALS_PATTERN = re.compile(r"(://[^:/@\s]+:)([^/@\s]+)(@)")
_DOLLAR_TAG_PATTERN = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")

SUPPORTED_SQL_SCHEMES = {
    "sqlite",
    "sqlite3",
    "sqlite+pysqlite",
    "postgres",
    "postgresql",
    "postgresql+psycopg",
    "postgresql+psycopg2",
    "mysql",
    "mysql+pymysql",
    "mysql+mysqlconnector",
    "mariadb",
    "mariadb+pymysql",
    "mssql",
    "mssql+pyodbc",
    "sqlserver",
    "odbc",
}


def mask_connection_secret(value: str | None) -> str | None:
    """Redact passwords from connection strings before surfacing them in logs."""
    if not value:
        return value
    parsed = urlparse(value)
    if not parsed.scheme or parsed.password is None:
        return value
    username = parsed.username or ""
    host = parsed.hostname or ""
    port = f":{parsed.port}" if parsed.port else ""
    auth = f"{username}:***@" if username else ""
    return parsed._replace(netloc=f"{auth}{host}{port}").geturl()


def sqlite_path_from_connection(connection: str) -> Path | None:
    """Resolve a sqlite:/// connection string into a filesystem path."""
    parsed = urlparse(connection)
    if parsed.scheme.lower() not in {"sqlite", "sqlite3", "sqlite+pysqlite"}:
        return None
    raw_path = unquote(parsed.path or "")
    if raw_path in {":memory:", "/:memory:"}:
        return Path(":memory:")
    if parsed.netloc and not raw_path.startswith("/"):
        raw_path = f"/{raw_path}"
    if raw_path.startswith("/") and len(raw_path) > 2 and raw_path[2] == ":":
        raw_path = raw_path[1:]
    if not raw_path:
        return None
    return Path(raw_path)


def normalize_sql_connection(connection: str | None, workspace: Path) -> str | None:
    """Resolve relative sqlite connection strings against the project workspace."""
    if not connection:
        return connection
    parsed = urlparse(connection)
    if parsed.scheme.lower() not in {"sqlite", "sqlite3", "sqlite+pysqlite"}:
        return connection
    raw_path = parsed.path or parsed.netloc
    if not raw_path:
        return connection
    if raw_path in {":memory:", "/:memory:"}:
        return f"{parsed.scheme}:///:memory:"
    if raw_path.startswith("/") and not raw_path.startswith("//"):
        raw_path = raw_path[1:]
    if raw_path.startswith("//"):
        raw_path = raw_path[1:]
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        candidate = (workspace / candidate).resolve()
    return f"{parsed.scheme}:///{candidate.as_posix()}"


def redact_connection_text(text: str, connection: str | None = None) -> str:
    """Scrub connection passwords and embedded URL credentials from text."""
    if not text:
        return text
    sanitized = text
    if connection:
        masked = mask_connection_secret(connection)
        if masked and masked != connection:
            sanitized = sanitized.replace(connection, masked)
    return _URL_CREDENTIALS_PATTERN.sub(r"\1***\3", sanitized)


def _has_executable_sql(statement: str) -> bool:
    """Return whether a statement fragment contains non-comment SQL tokens."""
    index = 0
    length = len(statement)
    while index < length:
        char = statement[index]
        if char.isspace():
            index += 1
            continue
        if char == "-" and index + 1 < length and statement[index + 1] == "-":
            newline = statement.find("\n", index + 2)
            if newline == -1:
                return False
            index = newline + 1
            continue
        if char == "/" and index + 1 < length and statement[index + 1] == "*":
            end = statement.find("*/", index + 2)
            if end == -1:
                return False
            index = end + 2
            continue
        return True
    return False


def _starts_create_trigger(statement_prefix: str) -> bool:
    """Return whether a leading fragment declares a CREATE TRIGGER statement."""
    cleaned = re.sub(r"--[^\n]*", " ", statement_prefix)
    cleaned = re.sub(r"/\*.*?\*/", " ", cleaned, flags=re.S)
    tokens = cleaned.upper().split()
    if len(tokens) >= 2 and tokens[0] == "CREATE" and tokens[1] == "TRIGGER":
        return True
    return len(tokens) >= 3 and tokens[0] == "CREATE" and tokens[1] in {"TEMP", "TEMPORARY"} and tokens[2] == "TRIGGER"


def split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into executable statements, respecting quotes and comments."""
    statements: list[str] = []
    start = 0
    index = 0
    length = len(sql_text)
    trigger_depth = 0
    in_trigger = False

    while index < length:
        char = sql_text[index]

        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            while index < length:
                if sql_text[index] == quote:
                    if index + 1 < length and sql_text[index + 1] == quote:
                        index += 2
                        continue
                    index += 1
                    break
                index += 1
            continue

        if char == "$":
            match = _DOLLAR_TAG_PATTERN.match(sql_text, index)
            if match:
                tag = match.group(0)
                end = sql_text.find(tag, match.end())
                index = length if end == -1 else end + len(tag)
                continue

        if char == "-" and index + 1 < length and sql_text[index + 1] == "-":
            newline = sql_text.find("\n", index + 2)
            index = length if newline == -1 else newline + 1
            continue

        if char == "/" and index + 1 < length and sql_text[index + 1] == "*":
            end = sql_text.find("*/", index + 2)
            index = length if end == -1 else end + 2
            continue

        if char.isalpha() or char == "_":
            word_start = index
            while index < length and (sql_text[index].isalnum() or sql_text[index] == "_"):
                index += 1
            word = sql_text[word_start:index].upper()
            if not in_trigger and word == "BEGIN" and _starts_create_trigger(sql_text[start:word_start]):
                in_trigger = True
                trigger_depth = 1
            elif in_trigger:
                if word in {"BEGIN", "CASE"}:
                    trigger_depth += 1
                elif word == "END":
                    trigger_depth = max(0, trigger_depth - 1)
                    if trigger_depth == 0:
                        in_trigger = False
            continue

        if char == ";" and not in_trigger:
            chunk = sql_text[start:index].strip()
            if chunk and _has_executable_sql(chunk):
                statements.append(chunk)
            start = index + 1

        index += 1

    trailing = sql_text[start:].strip()
    if trailing and _has_executable_sql(trailing):
        statements.append(trailing)
    return statements


def _json_safe_cell(value: object) -> object:
    """Normalize DB-API cell values into JSON-serializable primitives."""
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, bytes | bytearray | memoryview):
        raw = bytes(value)
        return raw.hex() if len(raw) <= 64 else f"{raw[:64].hex()}..."
    if isinstance(value, Decimal | datetime | date | time | uuid.UUID):
        return str(value)
    return str(value)


def connect_sql(
    connection: str | None = None,
    *,
    database: Path | None = None,
    context_label: str = "sql_sensor",
):
    """Open the lightest available DB-API connection for a SQL sensor or SQL task."""
    if connection:
        parsed = urlparse(connection)
        scheme = parsed.scheme.lower()
        if scheme in {"sqlite", "sqlite3", "sqlite+pysqlite"}:
            sqlite_path = sqlite_path_from_connection(connection)
            if sqlite_path is None:
                raise RuntimeError("Invalid sqlite connection string")
            if str(sqlite_path) == ":memory:":
                return sqlite3.connect(":memory:")
            sqlite_path.parent.mkdir(parents=True, exist_ok=True)
            return sqlite3.connect(sqlite_path)
        if scheme in {"postgres", "postgresql", "postgresql+psycopg"}:
            try:
                psycopg = importlib.import_module("psycopg")
            except ImportError:
                psycopg = importlib.import_module("psycopg2")
            return psycopg.connect(connection)
        if scheme == "postgresql+psycopg2":
            psycopg2 = importlib.import_module("psycopg2")
            return psycopg2.connect(connection)
        if scheme in {"mysql", "mysql+pymysql", "mariadb", "mariadb+pymysql"}:
            pymysql = importlib.import_module("pymysql")
            return pymysql.connect(
                host=parsed.hostname or "localhost",
                port=parsed.port or 3306,
                user=parsed.username,
                password=parsed.password,
                database=parsed.path.lstrip("/") or None,
            )
        if scheme == "mysql+mysqlconnector":
            mysql_connector = importlib.import_module("mysql.connector")
            return mysql_connector.connect(
                host=parsed.hostname or "localhost",
                port=parsed.port or 3306,
                user=parsed.username,
                password=parsed.password,
                database=parsed.path.lstrip("/") or None,
            )
        if scheme in {"mssql", "mssql+pyodbc", "sqlserver", "odbc"}:
            pyodbc = importlib.import_module("pyodbc")
            return pyodbc.connect(connection)
        if not scheme:
            # Overwhelmingly this is a bare file path used where a DSN belongs —
            # `connections: {app: local/app.db}` then `connection: "@app"`. The
            # old message named the empty scheme and left you guessing.
            raise RuntimeError(
                f"{context_label} connection '{mask_connection_secret(connection) or connection}' is not a "
                "connection string. Use 'database:' for a SQLite file path, or give a DSN such as "
                "sqlite:///path/to.db or postgresql://user:pass@host/db."
            )
        raise RuntimeError(f"Unsupported {context_label} connection scheme '{scheme}'")

    if database is None or not database.exists():
        return None
    return sqlite3.connect(database)


def execute_sql_script(
    connection_string: str | None,
    sql_text: str,
    *,
    database: Path | None = None,
    max_rows: int = MAX_SQL_RESULT_ROWS,
    is_cancelled: Callable[[], bool] | None = None,
    on_connection_open: Callable[[Any], None] | None = None,
) -> dict[str, object]:
    """Execute one or more SQL statements atomically and return a bounded summary."""
    statements = split_sql_statements(sql_text)
    if not statements:
        raise ValueError("SQL task does not contain any executable statements.")

    connection = connect_sql(connection_string, database=database, context_label="sql")
    if connection is None:
        raise RuntimeError("SQL task connection could not be opened.")
    if on_connection_open is not None:
        on_connection_open(connection)

    total_row_count = 0
    has_row_count = False
    columns: list[str] = []
    rows: list[list[object]] = []
    truncated = False
    executed = 0

    try:
        if hasattr(connection, "autocommit"):
            try:
                connection.autocommit = False
            except Exception:
                pass
        if isinstance(connection, sqlite3.Connection) and not connection.in_transaction:
            first_upper = statements[0].lstrip().upper()
            if not first_upper.startswith("BEGIN"):
                connection.execute("BEGIN")

        for statement in statements:
            if is_cancelled is not None and is_cancelled():
                raise InterruptedError("SQL task cancelled before statement execution.")
            cursor = connection.cursor()
            try:
                cursor.execute(statement)
                executed += 1
                affected = getattr(cursor, "rowcount", -1)
                if isinstance(affected, int) and affected >= 0:
                    total_row_count += affected
                    has_row_count = True
                description = getattr(cursor, "description", None)
                if description:
                    columns = [str(item[0]) for item in description]
                    fetched = cursor.fetchmany(max_rows + 1)
                    truncated = len(fetched) > max_rows
                    rows = [[_json_safe_cell(cell) for cell in row] for row in fetched[:max_rows]]
            finally:
                try:
                    cursor.close()
                except Exception:
                    pass

        if is_cancelled is not None and is_cancelled():
            raise InterruptedError("SQL task cancelled before commit.")
        connection.commit()
    except BaseException:
        try:
            connection.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            connection.close()
        except Exception:
            pass

    return {
        "statements_executed": executed,
        "row_count": total_row_count if has_row_count else len(rows),
        "columns": columns,
        "rows": rows,
        "truncated": truncated,
    }

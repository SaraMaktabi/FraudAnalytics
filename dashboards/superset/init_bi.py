"""Initialise la base et les rôles de publication BI de façon idempotente."""

from __future__ import annotations

import os
import re

try:
    import psycopg2
    from psycopg2 import sql
except ImportError:  # pragma: no cover - dépend du conteneur d'exécution
    import psycopg

    psycopg2 = psycopg
    from psycopg import sql


IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def env(name: str, *, secret: bool = False) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Variable obligatoire absente: {name}")
    return value


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Identifiant PostgreSQL invalide: {value}")
    return value


def connect_kwargs(database: str, user: str, password: str) -> dict[str, object]:
    return {
        "host": os.getenv("BI_DB_HOST", "postgres"),
        "port": int(os.getenv("BI_DB_PORT", "5432")),
        "dbname": database,
        "user": user,
        "password": password,
        "connect_timeout": 10,
    }


def main() -> None:
    database = identifier(os.getenv("BI_DB_NAME", "fraudanalytics_bi"))
    publisher = identifier(env("BI_PUBLISH_USER"))
    publisher_password = env("BI_PUBLISH_PASSWORD", secret=True)
    reader = identifier(env("BI_READ_USER"))
    reader_password = env("BI_READ_PASSWORD", secret=True)
    admin = env("POSTGRES_SUPERUSER")
    admin_password = env("POSTGRES_SUPERUSER_PASSWORD", secret=True)

    admin_connection = psycopg2.connect(**connect_kwargs("postgres", admin, admin_password))
    admin_connection.autocommit = True
    try:
        with admin_connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
            if cursor.fetchone() is None:
                cursor.execute(sql.SQL("CREATE DATABASE {}") .format(sql.Identifier(database)))

            for role, password in ((publisher, publisher_password), (reader, reader_password)):
                cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
                if cursor.fetchone() is None:
                    cursor.execute(
                        sql.SQL("CREATE ROLE {} LOGIN PASSWORD %s").format(sql.Identifier(role)),
                        (password,),
                    )
    finally:
        admin_connection.close()

    connection = psycopg2.connect(**connect_kwargs(database, admin, admin_password))
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}") .format(
                sql.Identifier(database), sql.Identifier(publisher)))
            cursor.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}") .format(
                sql.Identifier(database), sql.Identifier(reader)))
            cursor.execute("GRANT USAGE, CREATE ON SCHEMA public TO " + publisher)
            cursor.execute("GRANT USAGE ON SCHEMA public TO " + reader)
            cursor.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            cursor.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}") .format(
                sql.Identifier(reader)))
            cursor.execute(sql.SQL("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {}") .format(
                sql.Identifier(reader)))
            cursor.execute(sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                                  "GRANT SELECT ON TABLES TO {}") .format(
                sql.Identifier(publisher), sql.Identifier(reader)))
            cursor.execute(sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                                  "GRANT USAGE, SELECT ON SEQUENCES TO {}") .format(
                sql.Identifier(publisher), sql.Identifier(reader)))
        connection.commit()
    finally:
        connection.close()

    print(f"BI database ready: {database}; publisher and reader privileges configured")


if __name__ == "__main__":
    main()

"""Initialise la base de gouvernance sans transmettre l'admin aux jobs Spark."""

from __future__ import annotations

import os
from pathlib import Path


DATABASE = "fraudanalytics_governance"
PUBLISHER = "governance_publisher"
READER = "governance_reader"


def required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Variable obligatoire absente: {name}")
    return value


def connection_kwargs(database: str, user: str, password: str) -> dict:
    return {
        "host": os.getenv("GOV_DB_HOST", "postgres"),
        "port": int(os.getenv("GOV_DB_PORT", "5432")),
        "dbname": database,
        "user": user,
        "password": password,
        "connect_timeout": 10,
    }


def main() -> None:
    try:
        import psycopg2
        from psycopg2 import sql
    except ImportError:  # Même repli que l'initialisation BI locale.
        import psycopg as psycopg2
        from psycopg import sql

    admin = required("POSTGRES_SUPERUSER")
    admin_password = required("POSTGRES_SUPERUSER_PASSWORD")
    publisher_password = required("GOV_PUBLISH_PASSWORD")
    reader_password = required("GOV_READ_PASSWORD")
    if admin in (PUBLISHER, READER) or publisher_password == reader_password:
        raise ValueError("Rôles ou mots de passe techniques non distincts")

    connection = psycopg2.connect(**connection_kwargs("postgres", admin, admin_password))
    connection.autocommit = True  # CREATE DATABASE est interdit dans une transaction.
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,))
            if cursor.fetchone() is None:
                cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DATABASE)))
            cursor.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(DATABASE)))
            for role, password in ((PUBLISHER, publisher_password), (READER, reader_password)):
                cursor.execute(
                    "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolcanlogin "
                    "FROM pg_roles WHERE rolname = %s", (role,)
                )
                attributes = cursor.fetchone()
                if attributes is None:
                    cursor.execute(
                        sql.SQL("CREATE ROLE {} NOSUPERUSER NOCREATEDB NOCREATEROLE "
                                "NOREPLICATION LOGIN PASSWORD {}").format(
                            sql.Identifier(role), sql.Literal(password)
                        )
                    )
                elif any(attributes[:4]) or not attributes[4]:
                    raise RuntimeError(f"Attributs de rôle inattendus: {role}")
                cursor.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                        sql.Identifier(DATABASE), sql.Identifier(role)
                    )
                )
    finally:
        connection.close()

    connection = psycopg2.connect(**connection_kwargs(DATABASE, admin, admin_password))
    try:
        with connection.cursor() as cursor:
            cursor.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            cursor.execute("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC")
            cursor.execute("REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC")
            cursor.execute(
                sql.SQL("GRANT USAGE, CREATE ON SCHEMA public TO {}").format(sql.Identifier(PUBLISHER))
            )
            cursor.execute(
                sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(READER))
            )
            cursor.execute(
                sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                        "GRANT SELECT ON TABLES TO {}").format(
                    sql.Identifier(PUBLISHER), sql.Identifier(READER)
                )
            )
        connection.commit()
    finally:
        connection.close()

    connection = psycopg2.connect(**connection_kwargs(DATABASE, PUBLISHER, publisher_password))
    try:
        with connection.cursor() as cursor:
            cursor.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
        connection.commit()
    finally:
        connection.close()

    # Couvre aussi les tables antérieures à l'installation des privilèges par défaut.
    connection = psycopg2.connect(**connection_kwargs(DATABASE, admin, admin_password))
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(sql.Identifier(READER))
            )
        connection.commit()
    finally:
        connection.close()
    print("Governance catalog database, roles and schema ready")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Ne jamais laisser le pilote imprimer une requête DDL contenant un secret.
        raise SystemExit(
            f"Initialisation échouée: {type(exc).__name__}; "
            f"SQLSTATE={getattr(exc, 'sqlstate', getattr(exc, 'pgcode', None))}"
        ) from None

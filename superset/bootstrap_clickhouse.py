import os
from uuid import UUID
import json
from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.core import Database

    database_name = os.getenv(
        "SUPERSET_CLICKHOUSE_DATABASE_NAME",
        "ClickHouse Connect (Superset)",
    )

    database_uuid = os.getenv(
        "SUPERSET_CLICKHOUSE_DATABASE_UUID",
        "0a4c8d63-35c4-4558-810b-c686544505d1",
    )

    clickhouse_user = os.getenv("CLICKHOUSE_USER", "clickhouseaadmin")
    clickhouse_password = os.getenv("CLICKHOUSE_PASSWORD", "clickhouseaadmin123")
    clickhouse_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    clickhouse_port = os.getenv("CLICKHOUSE_PORT", "8123")
    clickhouse_database = os.getenv("CLICKHOUSE_DATABASE", "customer_churn")

    sqlalchemy_uri = (
        f"clickhousedb+connect://{clickhouse_user}:{clickhouse_password}"
        f"@{clickhouse_host}:{clickhouse_port}/{clickhouse_database}"
    )

    database = (
        db.session.query(Database)
        .filter(Database.uuid == UUID(database_uuid))
        .one_or_none()
    )

    if database is None:
        database = (
            db.session.query(Database)
            .filter(Database.database_name == database_name)
            .one_or_none()
        )

    if database is None:
        database = Database(
            database_name=database_name,
            uuid=UUID(database_uuid),
        )
        db.session.add(database)
        print(f"Created database connection: {database_name}")
    else:
        print(f"Updated existing database connection: {database.database_name}")

    database.database_name = database_name
    database.sqlalchemy_uri = sqlalchemy_uri
    database.allow_run_async = True
    database.allow_ctas = False
    database.allow_cvas = False
    database.allow_dml = False
    database.expose_in_sqllab = True
    
    database.extra = json.dumps({"allows_virtual_table_explore": True})
    # database.extra = {
    #     "allows_virtual_table_explore": True,
    # }

    db.session.commit()

    print("ClickHouse connection is ready")
    print(f"Database name in Superset: {database.database_name}")
    print(f"UUID: {database.uuid}")
    print(f"ClickHouse database: {clickhouse_database}")
-- GOV4.3.1. Apply only to the five reviewed application databases.
-- Execute as the PostgreSQL administrator. Never target postgres or templates.
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '3s';

GRANT CONNECT ON DATABASE airflow TO airflow_user;
GRANT CONNECT ON DATABASE mlflow TO mlflow_user;
GRANT CONNECT ON DATABASE superset TO superset_user;
GRANT CONNECT ON DATABASE banking_source TO cdc_user;
GRANT CONNECT ON DATABASE fraudanalytics_bi TO fraudanalytics_bi_publisher, fraudanalytics_bi_reader;

REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
REVOKE CONNECT ON DATABASE mlflow FROM PUBLIC;
REVOKE CONNECT ON DATABASE superset FROM PUBLIC;
REVOKE CONNECT ON DATABASE banking_source FROM PUBLIC;
REVOKE CONNECT ON DATABASE fraudanalytics_bi FROM PUBLIC;
COMMIT;

-- Permission rollback for the five databases (execute separately if required):
-- BEGIN;
-- GRANT CONNECT ON DATABASE airflow TO PUBLIC;
-- GRANT CONNECT ON DATABASE mlflow TO PUBLIC;
-- GRANT CONNECT ON DATABASE superset TO PUBLIC;
-- GRANT CONNECT ON DATABASE banking_source TO PUBLIC;
-- GRANT CONNECT ON DATABASE fraudanalytics_bi TO PUBLIC;
-- COMMIT;

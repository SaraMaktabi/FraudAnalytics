\getenv cdc_user CDC_DB_USER
\getenv cdc_password CDC_DB_PASSWORD
\getenv mlflow_user MLFLOW_DB_USER
\getenv mlflow_password MLFLOW_DB_PASSWORD
\getenv airflow_user AIRFLOW_DB_USER
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv superset_user SUPERSET_DB_USER
\getenv superset_password SUPERSET_DB_PASSWORD

SELECT format('CREATE USER %I WITH PASSWORD %L REPLICATION LOGIN', :'cdc_user', :'cdc_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'cdc_user') \gexec
SELECT format('CREATE USER %I WITH PASSWORD %L', :'mlflow_user', :'mlflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'mlflow_user') \gexec
SELECT format('CREATE USER %I WITH PASSWORD %L', :'airflow_user', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'airflow_user') \gexec
SELECT format('CREATE USER %I WITH PASSWORD %L', :'superset_user', :'superset_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'superset_user') \gexec
SELECT 'CREATE DATABASE fraudanalytics'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'fraudanalytics') \gexec
SELECT format('CREATE DATABASE mlflow OWNER %I', :'mlflow_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mlflow') \gexec
SELECT format('CREATE DATABASE airflow OWNER %I', :'airflow_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow') \gexec
SELECT format('CREATE DATABASE superset OWNER %I', :'superset_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'superset') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE fraudanalytics TO %I', :'cdc_user') \gexec
\connect fraudanalytics
SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'cdc_user') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA public TO %I', :'cdc_user') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO %I', :'cdc_user') \gexec

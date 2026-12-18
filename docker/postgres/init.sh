#!/bin/bash
# Initialisation PostgreSQL : une base par service, un utilisateur par service (moindre privilège).
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
  CREATE ROLE airflow       LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE ROLE superset      LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
  CREATE ROLE openmetadata_user LOGIN PASSWORD '${OM_DB_PASSWORD}';
  CREATE ROLE ${DWH_USER}   LOGIN PASSWORD '${DWH_PASSWORD}';
  CREATE ROLE dwh_reader    LOGIN PASSWORD '${DWH_READER_PASSWORD}';

  CREATE DATABASE airflow         OWNER airflow;
  CREATE DATABASE superset        OWNER superset;
  CREATE DATABASE openmetadata_db OWNER openmetadata_user;
  CREATE DATABASE dwh             OWNER ${DWH_USER};
  REVOKE ALL ON DATABASE dwh FROM PUBLIC;
  GRANT CONNECT ON DATABASE dwh TO dwh_reader;
SQL

# Entrepôt de service (dwh) : schémas gold (analytique), rt (temps réel), monitoring
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname dwh <<-SQL
  SET ROLE ${DWH_USER};
  CREATE SCHEMA IF NOT EXISTS gold;
  CREATE SCHEMA IF NOT EXISTS rt;
  CREATE SCHEMA IF NOT EXISTS monitoring;
  GRANT USAGE ON SCHEMA gold, rt, monitoring TO dwh_reader;
  ALTER DEFAULT PRIVILEGES IN SCHEMA gold       GRANT SELECT ON TABLES TO dwh_reader;
  ALTER DEFAULT PRIVILEGES IN SCHEMA rt         GRANT SELECT ON TABLES TO dwh_reader;
  ALTER DEFAULT PRIVILEGES IN SCHEMA monitoring GRANT SELECT ON TABLES TO dwh_reader;
  RESET ROLE;
  REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
echo "Initialisation PostgreSQL terminée."

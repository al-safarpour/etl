#!/bin/bash
# First-start initialisation of the demo and playground Oracle Free containers (gvenzl/oracle-free runs this once,
# after creating the pluggable database). Not used for real deployments.
# DEMO_PDB / DEMO_SAMPLE_SQL let the playground reuse it with its own PDB and data.
set -euo pipefail
SCRIPTS=/opt/cdc-scripts
PDB=${DEMO_PDB:-ORCLPDB1}
SAMPLE=${DEMO_SAMPLE_SQL:-$SCRIPTS/sample_data.sql}

mkdir -p /opt/oracle/oradata/recovery_area
sqlplus -s / as sysdba <<'SQL'
WHENEVER SQLERROR EXIT FAILURE
ALTER SYSTEM SET db_recovery_file_dest_size = 10G;
ALTER SYSTEM SET db_recovery_file_dest = '/opt/oracle/oradata/recovery_area' SCOPE=SPFILE;
SQL

sqlplus -s / as sysdba "@${SCRIPTS}/setup_logminer.sql"
sqlplus -s / as sysdba "@${SCRIPTS}/create_cdc_user.sql" "${DEMO_CDC_PASSWORD:-DbzCdc_2026}"
sqlplus -s / as sysdba <<SQL
WHENEVER SQLERROR EXIT FAILURE
ALTER SESSION SET CONTAINER = ${PDB};
@${SAMPLE}
SQL
echo "CDC demo initialisation complete"

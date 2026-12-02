#!/usr/bin/env bash
set -euo pipefail

ORACLE_HOST="localhost"
ORACLE_PORT="1523"
ORACLE_SERVICE="MYPDB"
ORACLE_USER="sys"
ORACLE_PASSWORD="MySys_2026"

CDC_USER="C##DBZUSER"
CDC_PASSWORD="DbzCdc_2026"

if command -v sqlplus >/dev/null; then SQLPLUS=(sqlplus -s -L /nolog)
else SQLPLUS=(docker run --rm -i --network host --entrypoint sqlplus mirror-docker.runflare.com/gvenzl/oracle-free:23.26.3-slim -s -L /nolog); fi

say()  { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }
fail() { printf '\033[1;31m%s\033[0m\n' "$*" >&2; exit 1; }

ROOT=""
run() {
  { echo "WHENEVER SQLERROR EXIT FAILURE"
    echo "CONNECT $ORACLE_USER/\"$ORACLE_PASSWORD\"@//$ORACLE_HOST:$ORACLE_PORT/$ORACLE_SERVICE AS SYSDBA"
    if [ -n "$ROOT" ]; then echo "ALTER SESSION SET CONTAINER = CDB\$ROOT;"; fi
    cat; } | "${SQLPLUS[@]}"
}
value() {
  local out
  out=$(printf 'SET HEADING OFF FEEDBACK OFF PAGESIZE 0 VERIFY OFF\n%s\nEXIT\n' "$1" | run) \
    || fail "SQL failed: $1"$'\n'"$out"
  echo "$out" | awk 'NF { last = $0 } END { gsub(/[[:space:]]/, "", last); print last }'
}

say "Connecting to $ORACLE_HOST:$ORACLE_PORT/$ORACLE_SERVICE as $ORACLE_USER (SYSDBA)"
CONTAINER=$(value "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL;")
CDB=$(value "SELECT CDB FROM V\$DATABASE;")
if [ "$CDB" = YES ]; then
  ROOT=yes
  CONTAINER_ALL="CONTAINER=ALL"
  echo "connected: CDB, container $CONTAINER"
else
  CONTAINER_ALL=""
  echo "connected: non-CDB database"
fi

say "1. Supplemental logging for all tables"
SUPP=$(value "SELECT SUPPLEMENTAL_LOG_DATA_MIN || ',' || SUPPLEMENTAL_LOG_DATA_ALL FROM V\$DATABASE;")
if [ "$SUPP" = "YES,YES" ] || [ "$SUPP" = "IMPLICIT,YES" ]; then
  echo "already enabled"
else
  run <<'SQL' >/dev/null
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
SQL
  echo "enabled"
fi

say "2. CDC user $CDC_USER"
USERS_VIEW=$([ "$CDB" = YES ] && echo "CDB_USERS WHERE CON_ID = 1 AND" || echo "DBA_USERS WHERE")
USER_EXISTS=$(value "SELECT COUNT(*) FROM $USERS_VIEW USERNAME = '$CDC_USER';")
if [ "$USER_EXISTS" = 0 ]; then
  echo "CREATE USER $CDC_USER IDENTIFIED BY \"$CDC_PASSWORD\" DEFAULT TABLESPACE USERS QUOTA UNLIMITED ON USERS $CONTAINER_ALL;" | run >/dev/null
  echo "created"
else
  echo "ALTER USER $CDC_USER IDENTIFIED BY \"$CDC_PASSWORD\" DEFAULT TABLESPACE USERS QUOTA UNLIMITED ON USERS $CONTAINER_ALL;" | run >/dev/null
  echo "exists (password set)"
fi
{
  for privilege in "CREATE SESSION" "SET CONTAINER" "FLASHBACK ANY TABLE" "SELECT ANY TABLE" SELECT_CATALOG_ROLE \
                   EXECUTE_CATALOG_ROLE "SELECT ANY TRANSACTION" LOGMINING "CREATE TABLE" "LOCK ANY TABLE" "CREATE SEQUENCE"; do
    [ "$privilege" = "SET CONTAINER" ] && [ "$CDB" != YES ] && continue
    echo "GRANT $privilege TO $CDC_USER $CONTAINER_ALL;"
  done
  echo "GRANT EXECUTE ON DBMS_LOGMNR TO $CDC_USER $CONTAINER_ALL;"
  echo "GRANT EXECUTE ON DBMS_LOGMNR_D TO $CDC_USER $CONTAINER_ALL;"
  for view in DATABASE LOG LOG_HISTORY LOGMNR_LOGS LOGMNR_CONTENTS LOGMNR_PARAMETERS LOGFILE ARCHIVED_LOG \
              ARCHIVE_DEST_STATUS TRANSACTION MYSTAT STATNAME; do
    echo "GRANT SELECT ON V_\$$view TO $CDC_USER $CONTAINER_ALL;"
  done
} | run >/dev/null
echo "privileges granted"

say "3. ARCHIVELOG mode"
LOG_MODE=$(value "SELECT LOG_MODE FROM V\$DATABASE;")
if [ "$LOG_MODE" = ARCHIVELOG ]; then
  echo "already enabled"
else
  DEST=$(value "SELECT VALUE FROM V\$PARAMETER WHERE NAME = 'db_recovery_file_dest';")
  if [ -z "$DEST" ]; then
    DEST=$(value "SELECT SUBSTR(NAME, 1, INSTR(NAME, '/', -1) - 1) FROM V\$DATAFILE WHERE FILE# = 1;")
    run <<SQL >/dev/null
ALTER SYSTEM SET db_recovery_file_dest_size = 10G SCOPE=BOTH;
ALTER SYSTEM SET db_recovery_file_dest = '$DEST' SCOPE=BOTH;
SQL
  fi
  RESTART_SQL="SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
$([ "$CDB" = YES ] && printf 'ALTER PLUGGABLE DATABASE ALL OPEN;\nALTER PLUGGABLE DATABASE ALL SAVE STATE;')"
  printf '\033[1;33mPlease restart the database to enable ARCHIVELOG. Run this manually on the database server\n'
  printf '(sqlplus / as sysdba, e.g. docker exec -it my-oracle sqlplus / as sysdba), then run this script again:\033[0m\n\n%s\n' "$RESTART_SQL"
  exit 2
fi

printf '\n\033[1;32mCDC was enabled successfully on %s:%s/%s for all tables.\033[0m\n' "$ORACLE_HOST" "$ORACLE_PORT" "$ORACLE_SERVICE"
printf '\033[0;32mRegister it with the API using username "%s" and password "%s".\033[0m\n' "$CDC_USER" "$CDC_PASSWORD"

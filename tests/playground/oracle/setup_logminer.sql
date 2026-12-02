-- Prepare an Oracle database for Debezium LogMiner capture.
-- ADMINISTRATIVE, one-time, run as SYSDBA on the CDB root (or the non-CDB database).
-- Restarting the instance is required to enable ARCHIVELOG mode: schedule an outage.
-- The application never runs this; registering a source only validates the result.
--
-- Before running, make sure db_recovery_file_dest points to a directory with enough space
-- for archived redo logs, e.g.:
--   ALTER SYSTEM SET db_recovery_file_dest_size = 10G;
--   ALTER SYSTEM SET db_recovery_file_dest = '/opt/oracle/oradata/recovery_area' SCOPE=SPFILE;
-- Keep archived logs at least as long as the longest expected connector outage; Debezium cannot
-- resume from an SCN whose logs were deleted (a resync is then required).

WHENEVER SQLERROR EXIT FAILURE

SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;

-- Re-open all PDBs and keep them open across restarts (no-op on non-CDB databases fails, so ignore errors).
WHENEVER SQLERROR CONTINUE
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;
WHENEVER SQLERROR EXIT FAILURE

-- Minimal database-level supplemental logging is required by LogMiner.
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Every captured table also needs full before images, either per table (preferred, least redo):
--   ALTER TABLE <schema>.<table> ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
-- or for the whole database (simplest when "all tables" pipelines pick up new tables automatically):
--   ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE;

#!/usr/bin/env bash
# Create SHOP.ORDERS in the demo Oracle (tests/demo/docker-compose.yml, PDB ORCLPDB1). Safe to re-run.
# The playground Oracle (tests/playground/docker-compose.yml) creates the same schema by itself on first start.
set -euo pipefail
cd "$(dirname "$0")/../.."
{ echo "ALTER SESSION SET CONTAINER = ORCLPDB1;"; cat tests/playground/oracle/shop.sql; } \
  | docker compose -f tests/demo/docker-compose.yml exec -T oracle sqlplus -s / as sysdba

#!/usr/bin/env bash
# =============================================================================
# Doris one-time initialisation: create database and load schema.
# The BE image registers itself with FE automatically; this script just waits
# for FE + BE to be fully operational, then creates the DB and tables.
# =============================================================================
set -euo pipefail

HOST="${SALES_DB_HOST:-doris-fe}"
PORT="${SALES_DB_PORT:-9030}"
DB="${SALES_DB_NAME:-sales_db}"
USER="${SALES_DB_USER:-root}"
PASS="${SALES_DB_PASSWORD:-}"

MYSQL="mysql -h ${HOST} -P ${PORT} -u ${USER} ${PASS:+-p${PASS}} --connect-timeout=5 --silent"

echo "[init] Waiting for Doris FE on ${HOST}:${PORT}..."
until ${MYSQL} -e "SELECT 1" > /dev/null 2>&1; do
    echo "[init]   FE not ready yet, retrying in 5 s..."
    sleep 5
done
echo "[init] Doris FE is up."

echo "[init] Waiting for at least 1 BE to be alive..."
until ${MYSQL} -e "SHOW BACKENDS" 2>/dev/null | grep -q "true"; do
    echo "[init]   no alive BE yet, retrying in 5 s..."
    sleep 5
done
echo "[init] BE is alive."

echo "[init] Creating database ${DB}..."
${MYSQL} -e "CREATE DATABASE IF NOT EXISTS ${DB};"

echo "[init] Running schema (init_tables.sql)..."
${MYSQL} "${DB}" < /sql/init_tables.sql

echo "[init] Doris initialisation complete."

#!/bin/bash
# Runs once, when the MySQL data volume is first created.
# The read API gets a SELECT-only account; only the ingest worker can write or run migrations.
set -euo pipefail
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CREATE USER IF NOT EXISTS '${MYSQL_RO_USER}'@'%' IDENTIFIED BY '${MYSQL_RO_PASSWORD}';
GRANT SELECT ON \`${MYSQL_DATABASE}\`.* TO '${MYSQL_RO_USER}'@'%';
SQL

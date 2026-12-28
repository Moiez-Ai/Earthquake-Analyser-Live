#!/bin/sh
# cron starts its jobs with an almost empty environment, so the container's
# variables (passwords, hostnames...) are saved to a file first and every
# cron line loads that file before running the script.
export -p > /app/env.sh

API_EVERY="${API_CHECK_MINUTES:-5}"
INBOX_EVERY="${INBOX_CHECK_MINUTES:-1}"

# Job 1: both APIs plus the inbox.  Job 2: only the inbox, more often.
# Output goes to /proc/1/fd/1 so it shows up in "docker compose logs ingestor".
cat > /etc/cron.d/ingestor <<EOF
*/${API_EVERY} * * * * root . /app/env.sh; /usr/local/bin/python /app/ingest.py all >> /proc/1/fd/1 2>&1
*/${INBOX_EVERY} * * * * root . /app/env.sh; /usr/local/bin/python /app/ingest.py inbox >> /proc/1/fd/1 2>&1
EOF
chmod 0644 /etc/cron.d/ingestor

# one run right away so you do not have to wait for the first cron tick
echo "first run at startup"
/usr/local/bin/python /app/ingest.py all || echo "first run failed, cron will try again"

echo "cron started: APIs every ${API_EVERY} min, inbox every ${INBOX_EVERY} min"
exec cron -f

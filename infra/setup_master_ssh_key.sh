#!/bin/bash
# AF-1: lets Airflow log in to master with an SSH key (no password anywhere).
# Run inside master. Safe to run again.
set -e
mkdir -p /root/.ssh && chmod 700 /root/.ssh
KEY=/root/.ssh/airflow_key
[ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C airflow -f "$KEY"
touch /root/.ssh/authorized_keys
grep -qF "$(cat $KEY.pub)" /root/.ssh/authorized_keys || cat "$KEY.pub" >> /root/.ssh/authorized_keys
chmod 600 /root/.ssh/authorized_keys
echo "key ready: $KEY (public part added to /root/.ssh/authorized_keys)"

#!/bin/bash
# ENV-4 (part 2): let YARN run the streaming job AND a Hive/Tez query at the same time.
# CapacityScheduler keeps only 10% of the cluster for ApplicationMasters by default
# (about 1 GB here), so a running Spark streaming job blocked every Tez query (ACCEPTED forever).
# Run inside master. Safe to run again.
F=$(find / -name capacity-scheduler.xml -path '*etc/hadoop*' 2>/dev/null | head -1)
if [ -z "$F" ]; then echo "capacity-scheduler.xml not found"; exit 1; fi
[ -f "$F.bak" ] || cp "$F" "$F.bak"
N=yarn.scheduler.capacity.maximum-am-resource-percent
if grep -q "<name>$N</name>" "$F"; then
  sed -i "/<name>$N<\/name>/{n;s#<value>[^<]*</value>#<value>0.5</value>#}" "$F"
else
  sed -i "s#</configuration>#  <property>\n    <name>$N</name>\n    <value>0.5</value>\n  </property>\n</configuration>#" "$F"
fi
echo "== $F"
grep -A1 "<name>$N</name>" "$F"
yarn rmadmin -refreshQueues && echo "queues refreshed"

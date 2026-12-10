#!/bin/bash
# ENV-4: lower YARN memory so the 5 workers fit on a 16 GB laptop.
# Run inside master and every slave. Safe to run again.
#   NodeManager memory : 2048 MB per worker (5 x 2048 = 10 GB for YARN)
#   NodeManager vcores : 2
#   Scheduler min/max  : 512 / 2048 MB  (Spark executor 1g + overhead fits in 1536 MB)

F=$(find / -name yarn-site.xml -path '*etc/hadoop*' 2>/dev/null | head -1)
if [ -z "$F" ]; then echo "$(hostname): yarn-site.xml not found"; exit 1; fi
[ -f "$F.bak" ] || cp "$F" "$F.bak"     # keep the original once

set_prop() {   # set_prop <name> <value>
  local name=$1 value=$2
  if grep -q "<name>$name</name>" "$F"; then
    # value is on the line right after <name>
    sed -i "/<name>$name<\/name>/{n;s#<value>[^<]*</value>#<value>$value</value>#}" "$F"
  else
    sed -i "s#</configuration>#    <property>\n        <name>$name</name>\n        <value>$value</value>\n    </property>\n</configuration>#" "$F"
  fi
}

set_prop yarn.nodemanager.resource.memory-mb   2048
set_prop yarn.nodemanager.resource.cpu-vcores  2
set_prop yarn.scheduler.minimum-allocation-mb  512
set_prop yarn.scheduler.maximum-allocation-mb  2048

echo "== $(hostname): $F"
grep -A1 -E '<name>yarn\.(nodemanager\.resource|scheduler\.(minimum|maximum))' "$F" \
  | grep -oE '<(name|value)>[^<]*' | sed 's/<name>/  /; s/<value>/    = /'

#!/bin/bash
r=/home/gp3/codex-bench-65bc123/results/course-final-4cpu-20261205
while python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["status"]=="running" else 1)' "$r/results.json"; do sleep 10; done
cp /home/gp3/recovery_crosscheck.sh "$r/evidence/"
bash /home/gp3/recovery_crosscheck.sh /home/gp3/v5-batch32k-build "$r/resource-crosscheck" > "$r/resource-crosscheck-driver.log" 2>&1
bash /home/gp3/audit-after-course.sh

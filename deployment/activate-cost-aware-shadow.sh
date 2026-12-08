#!/usr/bin/env bash
# Run only after reviewed tests and offline verification pass.
set -euo pipefail
cd /opt/qtr/scalper-shadow
expected="${1:?Pass the tested commit SHA}"
test "$(id -u)" = 0
test "$(git -c safe.directory=/opt/qtr/scalper-shadow rev-parse HEAD)" = "$expected"
test -z "$(git -c safe.directory=/opt/qtr/scalper-shadow status --porcelain)"
unit=qtr-scanner-scalper-shadow.service
target=/etc/systemd/system/$unit.d/80-cost-aware-shadow.conf
test ! -e "$target"
systemd-analyze verify "$unit"
install -o root -g root -m 0644 deployment/80-cost-aware-shadow.conf "$target"
systemctl daemon-reload
# Validate the merged configuration, including later overrides, before restart.
if ! /usr/bin/python3 - <<'PY'
import shlex
import subprocess
raw = subprocess.check_output(
    ["systemctl", "show", "qtr-scanner-scalper-shadow.service", "-p", "Environment", "--value"],
    text=True,
)
env = dict(item.split("=", 1) for item in shlex.split(raw))
for suffix, expected in {
    "ENABLED": "true", "SHADOW_MODE": "true", "LIVE_ENABLED": "false",
    "COST_AWARE_ENABLED": "true",
    "COST_AWARE_JOURNAL_PATH": "/opt/qtr/scalper-shadow/data/qtr_micro_scalper_cost_aware_execution_shadow.jsonl",
}.items():
    assert env.get("QTR_SCALPER_V2_" + suffix) == expected, suffix
print("Merged config PASS: shadow-only, live=false, telemetry=true")
PY
then
    rm -- "$target"
    systemctl daemon-reload
    exit 1
fi
started=$(date --iso-8601=seconds)
systemctl restart "$unit"
systemctl show "$unit" -p ActiveState -p SubState -p MainPID -p NRestarts -p ExecMainStatus
capture=$(mktemp /tmp/qtr-cost-aware-activation-journal.XXXXXX)
chmod 0640 "$capture"
for attempt in $(seq 1 12); do
    journalctl -u "$unit" --since "$started" --no-pager -o cat |
        grep -E 'Cost-Aware|Cost-aware|active=.*quotes=|worker failed|Наблюдение заблокировано|Не удалось запустить' > "$capture" || true
    if grep -q 'active=.*quotes=' "$capture"; then break; fi
    sleep 10
done
chown qtr:qtr "$capture"
cat "$capture"
printf 'Filtered activation journal: %s\n' "$capture"
systemctl show "$unit" -p ActiveState -p SubState -p MainPID -p NRestarts -p ExecMainStatus
echo "Agent must verify readiness, journal files and first telemetry."

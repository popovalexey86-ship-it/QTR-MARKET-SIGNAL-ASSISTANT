# Cost-Aware shadow runtime wiring

Baseline: 3d97679bc8fc6134f6cdc2e8348ad116fbdda967.
Service: qtr-scanner-scalper-shadow.service, CLI factory in service.py.

The new QTR_SCALPER_V2_COST_AWARE_ENABLED flag defaults to false. Enabling it
requires an enabled shadow service and a false LIVE_ENABLED flag; malformed
booleans are rejected before journal recovery or observer construction.
QTR_SCALPER_V2_COST_AWARE_JOURNAL_PATH selects the independent JSONL and sidecars.
Fee assumptions and all bounded runtime defaults remain unchanged research scenarios.

Existing accepted-book, lifecycle and shutdown hooks own the observer. No scoring,
entry, exit, risk, holding, collector subscription or order-placement logic changes.
Cost-aware worker errors remain isolated. CLI refreshes expose active/quotes/queue/
drops/errors and warning text even when the market is quiet.

deployment/80-cost-aware-shadow.conf is the proposed systemd drop-in.
deployment/activate-cost-aware-shadow.sh installs it only on an exact clean tested
commit and verifies the merged enabled/shadow/live flags before restarting.
It requires interactive administrator authentication; no passwords are stored.
No activation is claimed by this document. Inspect systemd and journal after use.

Offline validation: 99 focused/service tests passed; Ruff check and format passed;
strict mypy passed on 101 source files; compileall and git diff --check passed.
Dry construction used the existing service flags with temporary paths for all
journals and the setup input, socket connection calls blocked, and no service.start().
Independent journal initialized with zero errors and drops. Real market coverage
and first forward terminal rows require successful service activation.

Full repository validation: 1288 passed in 24.53s on an isolated source copy.
The copy includes the historical Git object required by the old-reader test.
The first isolated run had 1287 pass and one environment failure because that
Git object was absent; restoring test history resolved it without source changes.
Activation helper passes bash -n; existing unit passes systemd-analyze verify.
The helper saves only filtered Cost-Aware startup lines for the unprivileged agent.

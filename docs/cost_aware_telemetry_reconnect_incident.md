# Cost-Aware telemetry reconnect incident, 2026-12-09

## Evidence and limits

Production `/opt/qtr/scalper-shadow` was inspected without modification.
HEAD remained `9012f97d9f20484b71c4d876b0051dd8ae43ae44`, clean.
Unit `qtr-scanner-scalper-shadow.service` remained active/running, PID 1516671,
NRestarts=0, process start 2026-12-08 17:24:06 UTC.
Allowlisted process flags confirmed enabled, shadow mode, live=false and
Cost-Aware enabled with the expected absolute production journal path.

The operator snapshot reports code SHA
`d1e6aeeebe97cd4a06f881308d35f377190a109e`, captured when its publisher was
constructed. This is stronger evidence than the current checkout SHA, but is
not a per-module attestation of everything loaded in process memory. The retry
defect was reproduced on both reported runtime SHA and current production HEAD.

At 03:26 UTC, producer JSONL remained 15282 bytes, six distinct terminal IDs,
three PRICED and three UNPRICED_MISSING_ENTRY, research net -0.3411531642790875R.
Last physical write was 2026-12-08 17:58:06.503809 UTC. SHA256:
`e8d388a43998729aed5507ebbff41ed026725af107a8d102b1c41cd7b0969def`.
An offset-bounded scan of the canonical shadow journal found 85 distinct
terminal IDs since runtime start; 79 absent from Cost-Aware (33 CLOSED,
46 EXPIRED). All 79 had a WAITING_ENTRY record after runtime start.
This missing-forward-data interval must not be reconstructed or backfilled.

Read-only immutable SQLite inspection (no WAL present) returned quick_check=ok,
six terminal IDs matching JSONL and checkpoint offset 15282. No producer
writer was constructed during diagnostics. The process held no Cost-Aware
journal, SQLite or lock FD at inspection. It had ten FDs, four threads and
RSS about 414 MiB, with about 6 GiB host memory available and 6 GiB disk free.
No current FD, memory or disk exhaustion was observed; historical faults cannot
be excluded from these current resource readings. Thread wait channels alone
do not identify Python worker objects or prove their full state.

User-supplied sudo journal excerpts for the same PID show, around 18:12 UTC,
`active=0 quotes=0 queue=0 drops=0 errors=865`, followed by
`Cost-aware observer: RuntimeError: Cost-aware observer closed`.
Further excerpts through 18:19 UTC show the same closed-observer error and
increasing Cost-Aware errors while the main service reports running.
The snapshot records reconnect_attempts=1. The initiating reconnect exception
was not present in the supplied excerpts and remains UNKNOWN.
The separate pipeline_errors counter is not treated as a causal diagnosis.
Current Cost-Aware queue/capacity/gap counters are unavailable without fresh
privileged journal evidence; the operator snapshot queue is a different queue.

## Proven software failure and repair

The supervisor retries the same pipeline after calling stop(). Pipeline.stop()
closes the Cost-Aware worker and its single-writer journal, but pipeline.start()
previously never resumed it. All later observer hooks reject events as closed.
An isolated, offline stop/start/terminal test failed with that exact exception
on both d1e6aee and 9012f97. A real-supervisor retry is also covered by regression.
The incident evidence supports this lifecycle mechanism; it does not identify
what originally caused the pipeline retry or provide a live Python stack.

The telemetry-only repair adds an observer start lifecycle hook. It resumes only
a cleanly stopped worker after confirming the old thread is dead. Failed workers
require explicit recovery and a still-running old worker refuses a new writer.
Existing lifecycle identities and durable terminal deduplication are retained.
All active trades crossing downtime are marked incomplete, and quote/provenance
buffers are cleared before resumption. No row is fabricated for the gap.
Normal fresh post-reconnect plans can again produce forward PRICED terminals.
Bounds and failure isolation are unchanged. Pipeline startup catches telemetry
resume errors without changing Champion startup or trading decisions.

## Validation and release boundary

Regression coverage includes WAITING_ENTRY and OPEN across downtime, repeated
retry, SQLite dedup after clearing the recent-memory cache, fresh forward pricing,
real supervisor retry, final worker shutdown, second-writer refusal, failed-worker
refusal and three isolated startup error classes.

Validation: 1352 full-suite tests passed in 25.97 seconds, including eight new
regression cases. Ruff check passed, changed Python files passed format check,
strict mypy passed on 103 source files, compileall and git diff --check passed.
Tests ran from this isolated checkout with its src first on PYTHONPATH. No tests
ran in production, no production sample writes and no public-market collectors
were used by the new regression tests.

Deployment is not performed by this commit. Before any separately authorized
cutover, record the candidate SHA and validation, recheck clean production HEAD,
unit PID/restarts and flags, journal/index/config consistency, disk/memory and
single-writer ownership. Resolve the runtime-versus-checkout version discrepancy
by deploying one explicit verified revision through the established guarded path.
After one controlled cutover, validate a genuinely new forward lifecycle, journal
append, counter progress, dedup and resource bounds. Do not repair the missing
historical interval, enable Demo/Live, or claim forward recovery from offline tests.

Champion, H1, fees, risk, holding, order paths and attribution are unchanged.
Attribution HEAD `4df731ce0dfad6d500757e6fb9e293a628d613f4` remains isolated.

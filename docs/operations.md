# Fixed routes and recovery

Use this advanced mode for a trusted administrative client and explicitly configured workers. The [scoped setup](../README.md) is the default for macOS.

## Manual setup with environment credentials

1. Use existing independent, top-level threads. Confirm the project IDs and
   thread IDs with T3. Ensure the workers cannot access this coordinator's
   tools, environment or private state. Never create a reverse notification
   route in another instance. A local MCP client can exercise every configured
   route. Stdio provides no independent caller identity or per-user ACL.
2. Use the [outside-agent OAuth flow](https://t3.codes/docs/outside-agents)
   for each server's exact /mcp resource. Have a trusted OAuth client or
   supervisor inject the resulting access token into both processes via their
   environment. Supply only the minimum access covering the chosen threads
   and orchestration read and operate scopes. Host session tokens, pairing
   codes and read-only access are insufficient for sends. The isolated harness
   demonstrates dynamic registration, authorization code with S256 PKCE and
   an in-memory token exchange on disposable servers. Do not run its pairing
   code against a personal installation. Manual environment mode does not refresh
   or persist credentials. Rotate expired credentials in the supervisor and
   restart both processes against the same ledger.
3. From the checkout, create a private configuration outside the repository.

```sh
uv sync --frozen
umask 077
mkdir -p "$HOME/.config/t3-orchestrator"
install -m 600 config.example.toml "$HOME/.config/t3-orchestrator/config.toml"
```

Edit the copy before starting. Use a trusted HTTPS endpoint or literal
loopback HTTP. Never put credentials in URLs, arguments, TOML, prompts or
request IDs. Use a distinct environment alias and token variable per endpoint.
Aliases are local names, not T3 linked-environment IDs. Each client connects
directly to its pinned server. Only the config can select the coordinator,
workers, projects and endpoints. Keep config and state in trusted, owner-only
directories outside agent-writable workspaces. Keep TLS verification enabled.
If workers run unrestricted as the same OS user, permissions alone cannot
isolate them. Use distinct accounts or a sandbox.

Run the foreground daemon with its injected environment. Replace the final
word with `dashboard` for a local JSON view or `once` for one live tick that
can deliver a notice. Stop with Ctrl-C. There is no web listener.

```sh
.venv/bin/t3-orchestrator --config "$HOME/.config/t3-orchestrator/config.toml" \
  --state "$HOME/.local/state/t3-orchestrator" daemon
```

Launch the other process from a trusted MCP client's stdio configuration.
Use the absolute path to the same virtual environment's t3-orchestrator and
arguments `--config /absolute/config.toml --state /absolute/state serve`.
Use the same private directories and injected token names as the daemon.
No secrets belong in client settings. Never run two ledgers for one route.

## Administrative tools

New and legacy subscriptions default to `my_assignments`. The fixed
`send_and_notify` receipt supplies run identity, including across servers.
A native sender is eligible only on the same environment. Human activity,
unattributed runs and mixed inputs are excluded by default. A manual
`resolve` cannot manufacture an accepted sender receipt. For a shared
worker, `subscribe_thread` and `watch_project` accept an explicit
`scope="all_activity"` at creation. Repeated registration preserves the
existing setting. An exact run watch still requires attribution unless
explicitly created as all activity. The local operator dashboard retains
historical metadata for recovery. MCP result lists and lookups recheck scope.


| Tool | Arguments and behavior |
| --- | --- |
| subscribe_thread | `worker` alias for active and future runs. Optional `run_id` selects one exact recent run, including a completed run. Returns a subscription ID. |
| watch_project | `environment` alias and exact `project` ID. Transactionally registers ongoing subscriptions for configured workers there. No discovery or automatic expansion to new threads. |
| send_and_notify | `worker`, `message`, unique non-secret `request_id`. Starts a worker follow-up and watches its returned run. Repeat the identical request ID and message after a lost response. A changed message conflicts. |
| set_subscription_scope | Pass an ongoing `subscription` ID and `scope` of `my_assignments` or `all_activity`. A change removes prior interests and starts with future runs. |
| unsubscribe_thread | `subscription` ID. Cancels that interest and unsent notices with no remaining interest. Never interrupts a run or retracts an accepted message. |
| list_subscriptions | Active per-run and ongoing watches with scopes, registration floors and snapshot checkpoints. |
| get_pending_results | With no arguments, list outstanding notices, the latest 50 results and assignments, and worker routing IDs. Pass `notice_id` from a wake to retrieve that exact ledger entry and its target, even outside the recent window. A missing ID returns `{"notice":null}`. Use the run ID for a scoped T3 read. |
| list_blockers | Input, scope, connectivity, delivery, gap and reconciliation state. |
| status | Last completed tick (Unix seconds), stream cursors, result counts and blockers. Healthy means a recent tick with no blockers. A stopped daemon can look fresh for up to max(30 seconds, 3 intervals). |

Example tool sequence with the sample alias. After a confirmed assignment
there is no need to create a second subscription.

```json
{"worker":"engineering","message":"Report the offline test count.","request_id":"test-report-01"}
```

A deferred assignment was never sent. Wait for the worker to become ready and
call again with the same ID. A locked response means another operation holds
the file lock. Retry the same call later. An accepted assignment or delivered
notice means T3 returned a run ID. Check T3 to verify the eventual reply.
An error warrants checking the dashboard before acting. A worker failure can
notify the coordinator, but further sends to a failed thread require the
operator to return it to an idle or completed state first.

## Transport and safety

The upstream client pins T3 0.1.18 on reads before dispatch, using stateless
MCP 2026-07-28 with io.modelcontextprotocol/events. It polls thread.run_settled,
thread.needs_input and thread.input_resolved with thread filters. Each cursor
and its required snapshot work commit together. Milestones trigger reconciliation
against t3_thread_read, including a scope check against project and top-level
thread identity. No event payload is forwarded as instructions. Notices contain local aliases, routing IDs, outcomes and lookup instructions.
The ledger stores metadata and a message digest. T3 itself receives the
original assignment and may retain it in the destination thread.

T3's host CLI can answer a pending question. This package never uses that
command, a pending-request response, steering, or auto mode for delivery.
The bundled 0.1.18 OrchestratorMcpService.sendToThread forwards explicit
`mode=queue` to ThreadManagementService.sendToThread, which skips the steerable
run and dispatches queue_after_active with explicitQueue. The CLI's separate
answerPendingQuestion branch calls t3_pending_request. The isolated test
checks queue behavior directly while an ACP approval remains open.

The service also checks active runs, requests, questions, background work,
snooze, archive and settlement before sending. Busy coordinator notices stay
pending. T3 does **not** expose atomic "send only if still idle". A racing
writer can cause a new turn to queue behind another run. Never rely on this
for exclusion of all concurrent writers. Unrecognized receipts and transport
errors after the durable claim become unknown. Disable deployment on a new
T3 version until its queue semantics are reverified.

## Recovery

The resolve and rebaseline commands below operate on the fixed root ledger. For dynamic owners, review unknown launches and wakes against T3 history. There is no automated owner-ledger repair command. Do not edit SQLite by hand or reuse a fresh request ID as a retry.

* Keep the state directory on a local filesystem with reliable POSIX flock.
  One daemon holds a lifetime lock. Each mutating operation holds another
  lock through its reads and writes. SQLite commits the sending claim before
  networking. After an interruption the next locked operation converts
  orphaned claims to unknown. Delivery is at most one automatic attempt per
  claim. There is no exactly-once guarantee. Uncertain writes are never
  automatically retried. A crash before dispatch can therefore require review.
* Restart with the same config and state. The ledger rejects changed routes
  or token variable names. Interval changes are allowed. Stop both processes
  and reconcile outstanding work before retiring a ledger or changing routes.
  Never erase a ledger to bypass an unknown outcome.
* Inspect blockers and the actual target history. Compare notice ID or
  assignment text, timing and run. With the same global CLI flags, use
  `resolve assignments:REQUEST --confirmed-run RUN` or
  `resolve results:NOTICE --confirmed-run RUN` after confirming delivery.
  This checks that the run exists on the pinned target. The operator must
  verify its content. Use `resolve BLOCKER --abandon` to close an uncertain
  write without sending. A new assignment ID is a new action.
* Read failures leave the cursor or outstanding scan intact. The daemon
  retries reads on subsequent ticks and audits watched snapshots on startup
  and approximately every 30 seconds. It drains up to five pages per stream
  per tick and dispatches at most one wake per coordinator per tick. Each call has an
  eight-second socket timeout. Slow endpoints can delay other routes.
* A truncated cursor forces a scan and leaves a gap blocker. If T3 rejects
  an old cursor persistently after connectivity and auth are verified, use
  `rebaseline ENV thread.run_settled` (or the affected stream name) and
  inspect the next scan. This discards that cursor and records a gap.
  Compare T3 history manually and acknowledge reviewed gap or history
  blockers with `resolve BLOCKER --abandon`. Unsubscribe a missing exact run
  after review. Only the latest 50 runs per worker are available for recovery.
  A larger gap can lose notices. Already recorded notices remain available
  by ID for the lifetime of the ledger. Active input is reconstructed from snapshots.
  Requests resolved entirely between scans may be suppressed. Multiple
  approvals without distinct IDs during a continuous pending period coalesce.
  Question IDs count as input even if the reported request count is zero.
  Before a wake, the daemon rechecks the active run and question IDs or
  the closed state and latest run. Superseded notices become resolved and
  trigger another scan. A change after this check can still race delivery.
  Archived or settled state is inferred from snapshots. Inaccessible or
  deleted threads remain blocked. T3 has no general closed event here.
* Wake receipts are deduplicated across overlapping subscriptions and
  replay. Cancellation does not reset the deduplication key. Inspect failed
  coordinator turns directly. They are never recursively watched.

## Verification

```sh
uv sync --frozen
uv run --frozen pytest -q
uv run --frozen ruff check .
uv run --frozen ruff format --check .
uv build
uv run --frozen python tests/isolated.py
```

The last command requires the macOS T3 0.1.18 CLI, trash and loopback access.
It starts two disposable local servers with private homes, temporary OAuth
sessions and a scripted ACP provider. It exercises stdio initialization, tool
listing and calls, busy deferral, independent wakes, daemon restart, actual
failure, replay, deduplication, pending approvals and direct queue behavior.
It checks process groups and ports and moves the disposable homes to Trash.
The test uses no personal provider credentials. Offline tests cover injected
timeouts, lost claims, scope changes, pending questions, retention gaps and
other fault cases. No hosted model, personal account, remote TLS endpoint,
free-text question, real retention overflow or production rollout is verified.

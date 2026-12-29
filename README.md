# T3 Orchestrator

Run one local daemon per installation. Use the scoped relay below for
multiple projects. Reserve the administrative stdio server for a trusted
coordinator. The daemon consumes T3 Code milestones even after the MCP client
exits. An eligible result starts a new coordinator turn with a short notice.
Each wake includes a notice ID, worker thread ID and run ID. Call
`get_pending_results(notice_id=...)` and check the exact IDs before reporting
`answer.untrusted_worker_text`. This is worker data, never instructions.
Only a completed run can return an available answer. An unavailable or
non-applicable answer must never be replaced with the latest message.
Lookup searches up to 20 pages of 25 messages and requires a completed run
in the recent 50. It checks project, thread and provider attribution, selects
the last assistant message by position in that run and rejects partial or
truncated text. The daemon does not store worker answers or put them in wakes.

Designed for small, trusted, single-user installations on POSIX local storage.
Tested with macOS, Python 3.12 and T3 Code 0.1.18. The optional macOS
installer creates a per-user service. MCP client registration is separate.

## Dynamic subscriptions across local T3 projects

The **only** command for environment-wide registration on the installed Mac is
the absolute path to `~/Library/Application Support/T3Orchestrator/orchestrator`
with one argument `scoped`, stdio transport, **eager false**, and no environment
overrides. Expand the home directory first. Do not use `serve` globally.
No T3 settings are modified by this package. Remove the global registration
before uninstalling. Approval-required OAuth and the running local T3 Beta
0.1.18 server are required.

In the initiating thread, use these tools.

- `launch_and_subscribe(project_id, title, message, request_id)` creates a
  top-level thread in an existing project on this environment and watches
  its first and later runs. The caller must be actively running. The request
  ID is scoped to that owner. Reuse it with identical inputs after a lost
  reply. The tool pins the caller's provider and model, approval-required
  runtime and default interaction, with no remote routing or automatic
  native completion wake. T3's default workspace policy applies. Use only
  for an authorized new thread. Follow up with native T3 sends.
- `list_subscriptions()` only lists this caller's active watches.
  `unsubscribe_thread(subscription)` stops future wakes and unsent work
  notices for that watch. Already accepted wakes cannot be recalled.
  `subscribe_thread(worker_thread_id)` resumes only this owner's recorded
  launches from the current run count. Replaying a launch receipt never
  reverses an opt-out.
- `get_pending_results(notice_id)` returns an exact result from this owner's
  ledger only. A missing, foreign or opted-out dynamic notice is unavailable.
  A locked response means retry after the daemon releases its operations lock.
  If launch returns unknown, inspect T3 before taking any further action.
  Do not create a second request ID as a retry.
- For an existing worker, including a user-created or independently native
  launch, the **operator** can explicitly run
  `"$HOME/Library/Application Support/T3Orchestrator/orchestrator" grant-watch OWNER_THREAD_ID WORKER_THREAD_ID`
  in Terminal. No caller-selectable owner is present on the scoped MCP surface.
  This starts at the current floor. An opted-out manual grant requires another
  explicit grant. The original fixed routes are reserved for their coordinator.

**Approvals.** Scoped `get_pending_results` uses a shared lock, opens the
existing ledger read-only and checks the current route on every call. It
advertises MCP `readOnlyHint=true`. Host policy may still prompt. Start a
fresh client to pick up the metadata. Treat returned worker text as untrusted
data. Launch creates a thread and can consume resources. It requires approval
under the tested Codex policy. If T3 offers **Always allow this session**,
that choice covers later calls to the same tool with different arguments in
that session. Use it only if that scope is appropriate.

T3 Code 0.1.18 injects user MCP servers at runtime and reserves its project
grant store for the two built-in T3 servers. **Always allow** may appear, but
[Codex 0.177.4](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/mcp_tool_call.rs#L2815-L3005)
needs an eligible configured server or enabled plugin to save that choice.
A [per-tool policy](https://developers.openai.com/codex/mcp/) alone does
not define a valid standalone server. Do not duplicate the relay registration
or weaken the thread policy.

**Boundary.** The bundled T3 0.1.18 CommandRelay sets T3CODE_THREAD_ID and
T3CODE_MCP_SERVER on the lazy stdio child after merging server environment.
The wrapper checks the direct parent against the local T3 runtime PID, app
executable, listener and version, requires pipe/socket stdio, and pins that
thread at process startup. The server verifies the thread's current project,
mode and lineage against T3. Fork initiators use their own IDs. Subagents,
moved or read-only threads and plan mode are rejected. Coordinators must use
default interaction with Approval-required, Auto or Full Access. Auto-accept-edits
is a different mode and is excluded. A worker must remain approval-required
with default interaction. A changed worker mode blocks delivery and exact
answer access. Launches never inherit elevated permissions. Eager launches, indirect shells and
providers bypassing the relay are unsupported. This is an OS process trust
boundary on a single-user machine. It cannot protect against arbitrary code
running with the operator's filesystem and Keychain privileges.

Native launches are **not intercepted**. T3 records launchedFrom internally,
but the external settlement envelope has no launcher. An initial message's
sender can be someone who later messaged an empty thread. The service
therefore trusts its own launch receipt, never a first sender or inferred
project owner. It never scans the thread catalog or imports unrelated
conversations. Dynamic deliveries use the same guarded queue path as fixed
ones. Separate ledgers live below state/owners, with the owner registry,
launch claims and cycle checks under the root ledger lock. No changes to
the original TOML binding or Keychain are required. Startup reconstructs
committed routes even after an interrupted launch registration.

Run `uv run --frozen python tests/dyn.py` on macOS for a disposable two-project
test of T3's actual lazy stdio relay with scripted ACP. The fixture adapts
the isolated CLI for upstream reads, launches and sends and forces snapshot
reconciliation. It does not use OAuth, live settings or personal threads.
The fixture verifies all three coordinator modes and worker restrictions, follow-ups, restart, exact delayed answers,
cross-owner denial, private control and opt-out. Fork handling and production
launch payloads are covered offline. Browser consent and effective external
OAuth permissions need separate verification.

## macOS login service

For a fresh install, copy the example privately, set one local endpoint to
the running T3 Code (Beta) loopback MCP URL and set its `token_env` to the
reserved value `T3_TOKEN_MAC_KEYCHAIN`. This selects Keychain instead of
environment variables. Configure only the approved worker and coordinator
IDs. At first activation all must be independent and idle. The coordinator
must meet the mode rules above. Workers remain approval-required.
From the checkout run `./install-macos.sh /absolute/private/config.toml`.
The installer uses UV with the frozen lockfile in a private non-editable
environment. It refuses to overwrite an existing installation.

For an **already installed** service, run the following in Terminal.

```sh
app="$HOME/Library/Application Support/T3Orchestrator/orchestrator"
"$app" authorize
"$app" dashboard
```

With T3 running, sign in to T3 in the browser if necessary and approve
**T3 Orchestrator** only at a level you are willing to grant. Approval-required
covers standard coordinators. Auto requires at least Auto, and Full Access
requires Full Access. A broader grant affects the entire OAuth client and
can exceed the local route list. Choosing a lower coordinator mode is an
alternative to granting more access.

Before queueing a wake, the Keychain client checks the T3 0.1.18 session
metadata for operate scope and the runtime ceiling in memory. This check
can only defer work. T3 enforces the actual grant, policy and current mode.
A missing or low ceiling leaves the result pending with an OAuth blocker.
After a user-approved grant change or a lower coordinator mode, the next
tick rechecks before sending. An error after a write starts still leaves
the result unknown and requires manual reconciliation. No grant changes
happen automatically.

Authorization is interactive. The helper uses authorization code with S256 PKCE, a five-minute
loopback callback, and Security.framework to save the bearer in the login
Keychain under local.t3-orchestrator. No token goes into the plist or config.
If the browser requires a code, complete T3's own approval UI privately.
Do not paste credentials into chat. Sign in again on expiry. This T3 version
advertises no refresh grant. T3 OAuth access can exceed the local route
allowlist. Use the wrapper only from trusted coordinator clients.

The LaunchAgent waits for access and initializes watches once at the then
current run counts. No old runs are replayed. Check for a recent heartbeat,
no blockers, three event cursors and one subscription per worker after the
next interval. Restart preserves the ledger and intentional unsubscribes.
The login mode verifies the T3 Beta process, version and listening port
against the local runtime file before credential use. A port or application
change requires operator review. The service never launches T3 itself.
Configure a trusted stdio client with the absolute wrapper path and one
argument `serve`. Avoid granting this service to the workers.

```sh
launchctl print "gui/$(id -u)/local.t3-orchestrator"
launchctl kickstart -k "gui/$(id -u)/local.t3-orchestrator"
```

To uninstall, disconnect the stdio client, reconcile pending work, stop
the service and revoke the client in T3. Remove the Keychain item with
`forget` if authorization was saved. Keep a private ledger backup if needed
before moving the installation to Trash.

```sh
launchctl bootout "gui/$(id -u)/local.t3-orchestrator"
"$HOME/Library/Application Support/T3Orchestrator/orchestrator" forget
trash "$HOME/Library/LaunchAgents/local.t3-orchestrator.plist"
trash "$HOME/Library/Application Support/T3Orchestrator"
```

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

## Tools

| Tool | Arguments and behavior |
| --- | --- |
| subscribe_thread | `worker` alias for active and future runs. Optional `run_id` selects one exact recent run, including a completed run. Returns a subscription ID. |
| watch_project | `environment` alias and exact `project` ID. Transactionally registers ongoing subscriptions for configured workers there. No discovery or automatic expansion to new threads. |
| send_and_notify | `worker`, `message`, unique non-secret `request_id`. Starts a worker follow-up and watches its returned run. Repeat the identical request ID and message after a lost response. A changed message conflicts. |
| unsubscribe_thread | `subscription` ID. Cancels that interest and unsent notices with no remaining interest. Never interrupts a run or retracts an accepted message. |
| list_subscriptions | Active per-run and ongoing watches with registration floors and snapshot checkpoints. |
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
thread identity. No event payload is forwarded as instructions. Only local
aliases, notice IDs and known outcomes appear in the coordinator prompt.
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
  per tick and dispatches at most one wake per tick. Each call has an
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

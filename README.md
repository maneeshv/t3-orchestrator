# T3 Orchestrator

Get a new turn in the T3 Code thread that assigned work when an assigned run finishes, fails or needs input. The subscription survives the first answer, later follow-ups and MCP client restarts.

An independent community project for **T3 Code 0.1.18** on **macOS**. Experimental, single-user and local by default. No affiliation with T3 Code.

## Why keep a subscription?

Suppose your coordinator asks a worker in another project to count failing tests. It reports 12. Your coordinator sends two more tasks to that worker, first to fix the parser and rerun the suite, then to check the remaining failures. Your coordinator gets three distinct notices, even if it was busy during those follow-ups. Each notice points to one exact run. A late lookup of the first answer still returns 12 if that run remains available.

A login service polls T3 MCP Events and tracks runs in SQLite. It queues a short notice when the coordinator is available. The coordinator retrieves the answer using the notice ID. Worker text stays out of wake messages and the local ledger. Treat returned text as untrusted data.

**Native launches are not intercepted.** Start with `launch_and_subscribe` for automatic follow-up notifications. Existing workers require an explicit [operator grant](docs/relay.md).

## Install on a Mac

Use a trusted account with [uv](https://docs.astral.sh/uv/), Git and T3 Code (Beta) 0.1.18 running from Applications. The installer verifies the local server and pins its loopback port. It uses Python 3.12, installs a per-user LaunchAgent and refuses to overwrite an existing installation. No starting worker, project ID or coordinator ID is required.

```sh
git clone https://github.com/maneeshv/t3-orchestrator.git
cd t3-orchestrator
./install-macos.sh
app="$HOME/Library/Application Support/T3Orchestrator/orchestrator"
"$app" authorize
"$app" dashboard
printf '%s\n' "$app"
```

In the browser, verify the local T3 server and approve **T3 Orchestrator** only at the access level you intend. Complete any sign-in privately. The helper stores the token in your login Keychain. Let the next daemon tick finish before checking the dashboard. An empty `dynamic_routes` list is expected until your first launch.

### Register once in T3

From an authorized T3 session, ask T3 to call `t3_mcp_server_update` with the following arguments. Replace the command with the **absolute path printed above**. Check for an existing entry first. This registers the lazy stdio relay across projects in the current environment.

```json
{
  "name": "t3-orchestrator",
  "server": {
    "command": "/absolute/path/to/T3Orchestrator/orchestrator",
    "args": ["scoped"],
    "enabled": true,
    "eager": false
  }
}
```

Keep environment overrides empty. Never register the administrative `serve` command globally. Start a fresh coordinator session and ask it to call `list_subscriptions`. An empty list is a successful first check.

### Try a follow-up

Ask the coordinator to use `launch_and_subscribe` with an existing T3 project ID.

```json
{
  "project_id": "replace-with-project-id",
  "title": "Arithmetic check",
  "message": "What is 6 times 7?",
  "request_id": "arithmetic-01"
}
```

After the first notice, ask the **coordinator** to use native `t3_thread_send` with `mode="queue"` for two more questions in that worker. For example, try 6 × 8 and 4 × 4. Each run should wake the coordinator once it is idle. Ask it to call `get_pending_results(notice_id=...)` for each notice and verify the thread and run IDs. Use `unsubscribe_thread` to stop watching. This does not stop the worker. Real launches and wakes can incur provider charges.

## Choose what gets reported

**My assignments only** (`my_assignments`) is the default for new and existing watches. It includes the original launch and follow-ups sent from the same coordinator. A prompt you type directly in the worker and a message from another thread stay out of notifications and result lookup. This filter applies to this service. It cannot prevent a model from repeating earlier context in a later answer, or limit independent access through T3.

To share **all activity** on one worker, ask the initiating thread to call `list_subscriptions`. Check the target and current `scope`, then call `set_subscription_scope` with the watch ID.

```json
{"subscription":"replace-with-watch-id","scope":"all_activity"}
```

This includes future human and other agents' runs, including their answers. Only opt in for a worker you intend to share. Switch back with `"scope":"my_assignments"`. Changes start at the current run count and retire that watch's previous lookups and unsent notices. A repeated choice is a no-op. A separate overlapping watch can still grant access. [Attribution rules and limits](docs/relay.md)

## Roles and access

| Role | Supported mode | Minimum OAuth access for wakes |
| --- | --- | --- |
| Coordinator | Approval-required | Approval-required |
| Coordinator | Auto | Auto |
| Coordinator | Full Access | Full Access |
| Worker | Approval-required only | Determined by the coordinator |

All roles require default interaction. Plan and Auto-accept-edits are excluded. Workers never inherit elevated runtime modes. A broader OAuth grant can cover more threads than your subscriptions. Prefer the lowest suitable mode. T3 and the provider retain their approval policies.

Live tests on T3 0.1.18 returned **42, 48, 16** in Full Access and **54, 60, 20** in Auto without approval prompts. Those observations do not guarantee prompt-free operation. Approval-required can prompt on launch. [Relay details and tool permissions](docs/relay.md)

## Operations and limits

- **Missing tools** — Check the absolute command, `scoped` argument and lazy registration. Restart the client. The relay verifies its T3 parent process and caller identity. Direct shell calls to `scoped` fail by design.
- **No wake** — Run `"$app" dashboard`. Check heartbeat, blockers and routes. Busy coordinators and outstanding questions defer delivery. An expired or insufficient grant may require `"$app" authorize`. Check the pinned T3 version and port before reauthorizing.
- **Unknown outcome** — Inspect T3 history before acting. Keep the original request ID and inputs. Never retry an uncertain write with a new ID. There is no exactly-once guarantee. T3 can queue a turn if another writer races the idle check.
- **Missing answer** — Exact lookup requires a completed run among the latest 50 and searches at most 500 messages. Truncated or unverifiable results are unavailable. Never substitute a newer answer.
- **Trust** — The local account, T3 relay and coordinator are trusted. This does not isolate hostile processes running as the same OS user. Review the [security model](SECURITY.md) before enabling it.

### Upgrade or remove

For installations created by this installer, disconnect the relay and wait for pending work to settle. Keep a private backup of the stopped installation and review changes before updating. From the checkout, in the same shell, run the following steps individually. Stop on any error.

```sh
root="$HOME/Library/Application Support/T3Orchestrator"
job="gui/$(id -u)/local.t3-orchestrator"
plist="$HOME/Library/LaunchAgents/local.t3-orchestrator.plist"
launchctl bootout "$job"
# Back up the stopped installation here before upgrading.
git pull --ff-only
UV_PROJECT_ENVIRONMENT="$root/venv" uv sync --frozen --no-dev --no-editable --python 3.12
launchctl bootstrap "gui/$(id -u)" "$plist"
"$root/orchestrator" dashboard
```

Reconnect the relay after the heartbeat advances. Refresh existing MCP clients so old processes cannot keep using the previous lookup policy. The scope migration defaults legacy watches to `my_assignments`. Do not run earlier binaries against the migrated database. For a custom or versioned installation, check which environment the wrapper invokes first. Preserve the configuration, Keychain entry and state together. A changed endpoint or route binding requires manual review.

To uninstall, remove the MCP entry using `t3_mcp_server_update` with `{"name":"t3-orchestrator","server":null}`, stop the job with the `bootout` command above, revoke the OAuth client in T3 and run `"$root/orchestrator" forget`. After reconciling work and saving any needed state, move the plist and installation directory to Trash.

[Fixed routes, multiple servers and recovery](docs/operations.md) · [Contributing and tests](CONTRIBUTING.md) · [MIT license](LICENSE)

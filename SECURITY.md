# Security

Only the current main branch paired with T3 Code 0.1.18 is tested. This is an experimental, single-user integration. Review the code and the permissions you grant before use.

- Keep the installation, config and ledgers in private directories on local storage. The lazy relay checks its T3 parent and caller binding. This cannot protect against code running with the same filesystem or Keychain privileges. Isolate untrusted workloads under separate accounts or sandboxes.
- The OAuth grant can exceed the set of active routes. Use minimum access. The service never decides approvals or answers pending questions. It can start real agent turns that use tools, spend money and access project files under their own policies.
- Only the initiating thread can use its dynamic subscriptions. An operator can grant an existing top-level worker. No automatic discovery or cross-installation loop detection is provided. Never expose the fixed administrative server globally.
- SQLite contains identifiers, cursors, outcomes, receipts and message digests. Protect backups. T3 and the provider can retain message text. Treat results as untrusted data even when the worker belongs to you.
- Never share tokens, OAuth callbacks, private URLs, runtime files, dashboards, databases, real prompts or thread IDs in reports. Revoke compromised grants in T3 first. Stop the service before investigating uncertain writes.

## Reporting

Use GitHub's **Report a vulnerability** option if available. Otherwise open a public issue asking for a private reporting channel with no sensitive details or exploit steps. Include a sanitized reproduction only through a private channel. There is no guaranteed response time.

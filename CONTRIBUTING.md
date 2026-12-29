# Contributing

Use Python 3.12 and uv. Run these checks from the repository root.

```sh
uv sync --locked --python 3.12
uv run --offline --frozen ruff check .
uv run --offline --frozen ruff format --check .
uv run --offline --frozen pytest -q
uv build
```

The default tests use synthetic state and require no T3 account, Keychain or provider. CI runs on Linux. For integration changes, macOS with the T3 0.1.18 CLI, loopback access and `trash` can run two additional harnesses.

```sh
uv run --frozen python tests/dyn.py
uv run --frozen python tests/isolated.py
```

The first exercises the actual lazy stdio relay with scripted ACP and a CLI adapter. The second exercises disposable OAuth clients, external events and queued sends on two temporary servers. Both use temporary private homes. Never point them at your personal T3 data.

Use absolute imports, conventional commits and focused tests. Include negative cases for scope or delivery changes. Describe what ran and distinguish live, isolated and simulated evidence. Keep credentials, identifying paths and generated artifacts out of commits. Contributions are under the [MIT license](LICENSE). See [security reporting](SECURITY.md) for sensitive issues.

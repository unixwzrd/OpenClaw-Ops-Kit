# LLM-Ops-Kit

![LLM-Ops-Kit](docs/images/LLM-OPS-Kit-banner.png)

[![Release](https://img.shields.io/github/v/release/unixwzrd/LLM-Ops-Kit?include_prereleases&label=release)](https://github.com/unixwzrd/LLM-Ops-Kit/releases)
[![CI](https://github.com/unixwzrd/LLM-Ops-Kit/actions/workflows/ci.yml/badge.svg)](https://github.com/unixwzrd/LLM-Ops-Kit/actions/workflows/ci.yml)
[![Platform](https://img.shields.io/badge/platform-macOS-555555)](#supported-beta-platform)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE.md)

LLM-Ops-Kit is a macOS-first control plane for models, agents, proxies, bridges, tunnels, and supporting AI services across one computer or a trusted LAN. It coordinates native processes and service managers without replacing them with containers or a cluster scheduler.

`llmops` is the only public command. Components are independently manageable; stacks are dependency groups for coordinated operation. The CLI and Textual console use the same planner, executor, adapters, and configuration model.

Installed commands converge locally to the version and release repository approved by the reconciled `llm-ops-kit` product manifest before dispatch when `auto_update` is enabled. The verified updater changes only the immutable toolkit runtime and re-executes the requested command; it does not restart managed components.

## Supported Beta Platform

- macOS 15 or newer on Apple Silicon or Intel
- GNU Bash available as `bash` in `PATH`
- SSH for remote hosts
- launchd for supervised services

The installer owns its UV-managed Python runtime. It does not require Git, system Python, Conda, or an operator-managed virtual environment. Linux and systemd are experimental and are not supported by this beta.

## Install

The current published beta is **[0.9.0b56](https://github.com/unixwzrd/LLM-Ops-Kit/releases/tag/0.9.0b56)**. It adds restricted operator routing, dependency-aware cross-stack operations, safe working-directory handling, reliable proxy shutdown, and accurate live-runtime detection. The earlier logging, privacy and llama.cpp compatibility improvements remain included. From a new scratch directory, download and verify that beta's installer explicitly; GitHub's `/releases/latest` redirect excludes prereleases and can select an older release:

```bash
curl -fsSLO https://github.com/unixwzrd/LLM-Ops-Kit/releases/download/0.9.0b56/install-llmops &&
curl -fsSLO https://github.com/unixwzrd/LLM-Ops-Kit/releases/download/0.9.0b56/install-llmops.sha256 &&
shasum -a 256 -c install-llmops.sha256 &&
bash install-llmops --repository unixwzrd/LLM-Ops-Kit --version 0.9.0b56
```

Then create and validate a local configuration:

```bash
~/.local/bin/llmops init --preset single-host
~/.local/bin/llmops doctor --probe
~/.local/bin/llmops --version
```

The release badge at the top of this page shows the current published version. `llmops --version` reports the installed toolkit version. To install a specific release, add `--version <tag>` to the installer command.

The verified release archive contains the application wheel, locked offline dependency wheelhouse, runtime resources, manifest, and checksums. The installer creates an immutable release under `~/.local/llm-ops/releases/`, maintains `current` and `previous`, and exposes `~/.local/bin/llmops`. Use `--minimal` for a CLI-only installation.

## For Agents

Point your agent at this README and the [agent operator guide](docs/AGENT_OPERATIONS.md). It covers verified installation, configuration previews, status and lifecycle operations through the same `llmops` interface, regardless of which agent is operating it.

For a reusable integration, load the portable [LLM Ops skill](skills/llmops/SKILL.md) in Hermes, OpenClaw, or another Agent Skills-compatible host. Start with a read-only inventory. Installing the skill grants no permissions; service changes use your existing controller, and a restart of the requesting agent must be handed off to a controller that stays up while it restarts.

> Read the agent operator guide and use the LLM Ops skill. Tell me which host and account your shell runs on, what LLM Ops Kit can observe there, and what you would need to install or configure. Do not install, configure, or restart anything yet.

## See What Your Agent Is Whispering to the Model

The model proxy can inspect explicitly routed external HTTP/SSE calls as well as local models. Read actual instructions, full conversation and tool definitions, follow tool calls/results, and inspect provider-reported usage in a prose-first Jinja report. Separate body/SSE and NDJSON captures remain available. Reload diagnostic templates with SIGHUP while in-flight exchanges keep their original rendering.

Use separate listeners and private logs. Credential headers are redacted, but prompt bodies can contain secrets. The proxy does not rewrite requests, promise token savings, capture WebSockets or automatically intercept unconfigured clients. Start with the [proxy runbook](docs/PROXY_TAP_RUNBOOK.md) and [Qwen 3.8 tool-history template](docs/QWEN_3_8_TEMPLATE.md); optimized-template compatibility with 3.5 is not asserted.

## Operate

```bash
llmops status
llmops status <component-or-tag>
llmops component plan restart <component>
llmops component restart <component>
llmops stack status
llmops host list
llmops topology show --component <component>
llmops tui
```

Starting a component starts missing dependencies. Restarting affects only the requested component unless `--cascade` is supplied. Stopping a component with active dependents requires `--force` or `--cascade`.

For modelctl and standalone process profiles with `stop`, `status`, and `start` actions, restart runs stop, verifies the service is down, then starts it and checks readiness. Standalone stop actions must be idempotent: clear their own stale bookkeeping even if the process already exited, and never signal a PID just because it is in a file. Prefer the supervised SSH tunnel template for new tunnels. `--force` allows an otherwise blocked dependency interruption; it does not ignore a failed shutdown check or take a lock away from a running operation.

If a lifecycle command is already active, the busy message shows its action, current targets, authority PID and elapsed time when known. No new action runs. Retry after the earlier command finishes or use the reported PID to check on it from the authority. An old lock file by itself never blocks a command.

Status reports lifecycle, health-independent uptime, operator condition, observability, owning host, component and toolkit versions, catalog and configuration identity, authority, drift, and last synchronization where available. `authority-only` means the catalog knows the component but the current account has no authorized observation route; it does not mean the component is stopped.

## Configure And Update

Canonical desired state lives under `~/.config/llm-ops/`. Trusted control hosts consume complete secret-free topology revisions so they can plan and operate the full system; component-only hosts consume role-filtered revisions. Each host selects its revision through an atomic `current-config` link.

```bash
llmops template list
llmops component fields <component>
llmops component configure <component> --set profile.<field>=<value> --plan
llmops component add <id> --template <template> --profile <profile> --stack <stack> --host <host> --plan
llmops config reconcile --all-hosts --plan --json
llmops config reconcile --all-hosts --apply --yes
llmops update --all-hosts --plan --version <version>
llmops update --all-hosts --apply --version <version>
llmops rollback
```

Independent remote edits are reported as drift and are never merged automatically. Runtime updates stage and verify the same artifact on every selected host and roll back hosts changed by the invocation if a later host fails.

Versioned JSON Schema service templates drive CLI validation and Textual forms. A trusted peer forwards schema mutations and the TUI to the designated desired-state authority rather than editing a deployed snapshot.

The Textual editor groups schema fields and treats accepted edits as persistent desired state. **Save** writes without disruption; **Save & Restart** writes and restarts only affected components that are currently intended to run; **Cancel** makes no change. Both save actions show the equivalent CLI command and complete impact plan before confirmation.

## Documentation

- [Quickstart](docs/QUICKSTART.md)
- [Operator checklist](docs/OPERATOR_CHECKLIST.md)
- [Textual console](docs/TUI.md)
- [Status semantics](docs/STATUS.md)
- [Topology views](docs/TOPOLOGY.md)
- [Adapters](docs/ADAPTERS.md)
- [Configuration](docs/CONFIGURATION.md)
- [Service template authoring](docs/TEMPLATE_AUTHORING.md)
- [RTK integration](docs/RTK.md)
- [Migration](docs/MIGRATION.md)
- [Remote operation](docs/DEPLOYMENT_OVERVIEW.md)
- [Upgrade and rollback](docs/UPGRADE_AND_ROLLBACK.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)

## License

See [LICENSE.md](LICENSE.md).

# Changelog

## Unreleased

- Run idempotent process cleanup on explicit stops even when the service is already down. For modelctl and standalone profiles with stop, status, and start actions, verify shutdown before starting again on restart.
- Show progress for single-component mutations and report the action, active targets, authority PID, and elapsed time when another operation owns the lifecycle lock.

## 0.9.0b64 - 2026-11-27

- Retire SSH update and configuration transfer files when an operation finishes. Each attempt uses a private stage; cleanup cannot remove a stage still in use and reports the retained path if a peer disconnects. Installed releases, configuration revisions, and operator-supplied offline archives are unaffected.
- Apply local configuration snapshots from a temporary archive without leaving duplicate transfer files in the cache.
- Publish the previously deployed b58–b63 history alongside this beta so fresh installations can reproduce the proxy, lifecycle, TTS, and authority-sync changes from source.

## 0.9.0b63 - 2026-11-25

- Support owner-enrolled cluster runtime synchronization on ordinary status and lifecycle commands. Leave explicit config overrides and plans outside the authority's synchronization hook.

## 0.9.0b62 - 2026-11-25

- Add opt-in rolling retention for TTS diagnostics. Keep the newest complete audio/text pairs under count and byte limits, including across restarts; the default batch mode still preserves all captures.

## 0.9.0b61 - 2026-11-25

- Render component restart previews with the same stop, shutdown verification, and start fallback as execution. A missing native restart no longer makes a valid preview fail.

## 0.9.0b60 - 2026-11-25

- Restart a process component without a native restart by running its stop action even when already stopped, verifying shutdown, then starting and checking readiness under one operation lock. Failed or unverified stops suppress starting, including with `--force`.
- Add disabled-by-default TTS bridge response capture for reproducible desktop-versus-bridge audio diagnostics. Store exact audio bytes and hashes in an operator-selected private directory with hard count and disk bounds.

## 0.9.0b59 - 2026-11-24

- Remove reverse-DNS lookup from model-proxy listener binding so an unavailable local resolver cannot stall startup. Keep upstream URL identity, TLS verification, authentication and forwarding unchanged.
- Make synthetic listener tests wait for readiness and include blocked-startup stack diagnostics; cover startup with reverse DNS explicitly unavailable.

## 0.9.0b58 - 2026-11-24

- Extend the model proxy to fixed HTTPS provider routes and external HTTP/SSE services while retaining request/response payloads. Add readable/body/NDJSON views and per-exchange atomic SIGHUP template reloads with last-good-template retention.
- Package a prose-first Jinja report, display-only multiline/JSON filters, private offline previews, typed external proxy settings and a readable-exchange log channel. Redact credential/cookie headers, suppress content in metadata mode, and refuse credential-bearing URL redirects.
- Add an optional qualified Hermes HTTPX binding that retains canonical provider URLs; document OAuth, transport and privacy boundaries.
- Publish the optimized closed-turn tool/media-history template under the Qwen 3.8 name, retaining the older file without asserting 3.5 compatibility.
- Scope toolkit runtime drift to its configured installation root, avoiding false stale-runtime warnings for managed products' own release IDs.

## Unreleased

## 0.9.0b57 - 2026-11-19

- Document agent-assisted installation, setup, and operation and include a portable `llmops` skill. Make config and lifecycle review explicit before applying changes.
- Improve release hygiene: exclude local caches and build artifacts from version control, and pin CI setup dependencies. Refresh the locked Python dependencies.
- Add validated TTS voice-map sampling defaults and per-voice overrides. Explicit request parameters take precedence per field; omitted values still use the upstream model's defaults. No model or voice assets change.

## 0.9.0b56 - 2026-11-10

- Reconcile the qualified operator-routing, cross-stack lifecycle, safe-working-directory and shutdown fixes onto `main`. Keep local `AGENTS.md` instructions ignored and out of the tracked source.
- Identify the live executable's immutable runtime before retained template assets or the command used to query it, preventing false stale-runtime reports while retaining detection of genuinely older processes.
- Move CI to the supported `macos-15` runner after GitHub retired `macos-14`; retain the complete locked release-precheck suite.

- Stop the model proxy without a signal-handler deadlock: request `HTTPServer.shutdown()` from a separate thread so SIGTERM/SIGINT can return the serving loop normally and release its listener. Add real-process shutdown/listener regression checks.
- Add optional `control.service_operator` routing for cluster status, plans and lifecycle commands through an operator-supplied restricted SSH dispatcher. Pin the dispatcher host identity, use a dedicated requester key, disable forwarding, and preserve raw JSON/human progress output. Configuration, installation, logs and explicit local/configuration overrides do not use this route. Bound runtime PID probes by the component's status timeout so an unavailable peer cannot hang aggregate status indefinitely.
- Run profile-resolution helpers and the Python TTS module with safe-path mode (`-P`) so an unrelated cloud/network working directory is not scanned for imports. Treat failed shell profile resolution as unknown lifecycle unless the driver emitted a valid running/stopped result; a Python import timeout is not a stopped model. Preserve source `PYTHONPATH` support and relative profile-path resolution.
- Plan dependencies across stack boundaries. Starting an agent stack ensures its shared prerequisites are ready; stopping/restarting it selects only its own components. Add explicit `stack plan/start/stop/restart/status --all` operations with one globally ordered, deduplicated plan. Guard shared stop/restart against active or unobservable consumers outside the plan, with an explicit `--force` override. Preserve newly started shared prerequisites if an agent-specific startup fails.
- Report transport, timeout, missing-command and helper execution failures as unknown lifecycle instead of stopped; refuse lifecycle changes based on unknown observations. Use the same cross-stack planner for CLI and TUI operations.

## 0.9.0b55 - 2026-11-02

- Keep service output tail-able: open model, TTS bridge and proxy diagnostic streams in append mode so independent MARKTIME writes and copy/truncate maintenance cannot leave a producer writing behind EOF. Run Python TTS/bridge output unbuffered. On bridge rename rotation, reopen only stdout/stderr descriptors already pointing at that log onto the new active file in append mode; retain unrelated streams and existing proxy metadata-only policy. Existing running processes require a controlled reload to adopt the changed descriptors; no model or engine dependency upgrade is involved.

- Add configurable model-proxy `logging.mode: metadata` / `--log-mode metadata`. Persist only allowlisted counters, timestamps, status, sizes, numeric usage/timings and disconnect/error-presence flags; suppress headers, previews, raw bodies, rendered prompts and reasoning logs without changing upstream request/stream bytes. Full diagnostic mode remains the compatibility default. Existing diagnostic files are not deleted or retroactively sanitized.

- List disabled configured components in `llmops status` by default, retaining `--all` as a compatible explicit alias and adding `--enabled-only` for filtered listings. Preserve the same visibility across local and mixed-version peer observations without changing lifecycle selection or enabling services.

- Detect the installed llama.cpp loading interface and translate existing memory-map, memory-lock and direct-I/O settings to `--load-mode` when available, retaining legacy switches for older builds. Reject an unrepresentable direct-I/O plus memory-lock combination rather than silently changing its meaning. Capture server stdout/stderr in the model log so argument-parser and loader failures are included in startup diagnostics.
- Compare observed runtime directory IDs with the selected immutable runtime ID, not its package version, so explicitly named local installations are not incorrectly reported as stale. Package versions remain separate; processes on a different runtime ID still report drift.

## 0.9.0b54 - 2026-10-14

- Routed deployed stack and component lifecycle mutations through the designated authority host and service user, so trusted controllers share its lifecycle lock rather than competing across host-local locks. Same-host aliases no longer bypass routing when the invoking OS user differs. Authority-routed TUI sessions verify their actual user/host context; ordinary human CLI progress remains streamed through SSH, while JSON remains bounded structured output. Explicit isolated configuration overrides retain their local test behavior.

## 0.9.0b53 - 2026-10-14

- Superseded the unpublished b52 candidate. Legacy four-argument state writes now resolve the canonical state root from `LLMOPS_STATE_HOME`, XDG state, or the HOME default instead of deriving it from `install.json`; installer safety mode repair removes group/world write access without broadening private directory permissions. Runtime wrapper writes now atomically replace legacy symlinks instead of following them into immutable release scripts. Retention keeps selector-protected releases explicit even when legacy content is tainted and retains ordinary unmanaged files such as `.DS_Store` without blocking clean owned candidates.

## 0.9.0b52 - 2026-10-14

- Unpublished and superseded by b53. Added fail-closed `llmops maintenance releases` planning and reviewed-digest apply modes for installer-owned immutable releases, serialized with update, rollback, and lifecycle operations. Current and previous always remain protected; candidates require verified installed manifests and ownership, stable filesystem identities, and no process, open-file, active-configuration, recorded-runtime, or LaunchAgent references. Legacy unmanaged directories are retained without blocking independently verified candidates.

## 0.9.0b51 - 2026-10-14

- Start each consumer as soon as its own planned dependencies are ready, rather than waiting for unrelated members of a startup wave. Limit concurrent lifecycle commands to eight, retain shutdown waves and the restart stop/start barrier, and drain in-flight starts before rolling back a failed invocation.
- Bound HTTP, TCP, and RTK health-probe subprocesses by the configured status/readiness timeout, including SSH transport, so a stalled probe cannot wait indefinitely.

## 0.9.0b50 - 2026-10-14

- Reconciled the SSH tunnel template with its launchd-only runtime driver: profiles now require a validated launchd label, may omit a plist for an already-loaded job, and no longer advertise inert action callbacks.
- Recorded the b49 provenance mismatch without retagging it: the `.60` build came from `7dde0b1`, while published tag `0.9.0b49` points to `dbf5604`; the `.67` source tree is equivalent to merge commit `2a3abfd`.

## 0.9.0b49 - 2026-09-08

- Started and stopped independent stack components concurrently in dependency-safe waves, retaining readiness gates, deterministic result ordering, bounded startup rollback, and best-effort shutdown failure collection; direct CLI stack operations now stream flushed per-component progress instead of appearing idle during long starts or stops.
- Prevented manifest auto-update output from contaminating explicit-version remote deployment verification before the authority manifest is advanced.

## 0.9.0b48 - 2026-09-08

- Made structured llama.cpp model and projector paths override retained legacy environment values consistently, and aborted readiness waits when a launched component exits instead of waiting through the full health timeout.
- Forwarded model-proxy streaming responses as soon as upstream data is available instead of buffering up to the configured chunk size, preventing slow SSE generations from triggering downstream stale-stream retries.

## 0.9.0b47 - 2026-09-07

- Allowed explicit `component start`, `stop`, and `restart` operations for externally owned components while continuing to exclude them from stack-wide lifecycle operations.

## 0.9.0b46 - 2026-09-07

- Added an optional schema-backed `mmproj_path` to llama.cpp chat profiles, including TUI editing, legacy `MMPROJ` migration, remote preflight checks, and fail-closed modelctl startup validation.
- Resolved Bash through `PATH` across installers, updates, probes, acceptance tests, and operator documentation instead of assuming Intel Homebrew's `/usr/local/bin/bash`; upgraded CI actions to their Node.js 24 runtimes.
- Made managed stack shutdown attempt every component in exact reverse dependency order even when one stop fails, while retaining aggregated failure reporting.
- Verified successful stop commands against observed lifecycle and refused to report completion when a managed component remains running or becomes unreachable.
- Persisted each successful stop as shutdown progresses so partial failures do not leave successfully stopped components recorded as desired-running.
- Treated malformed process status output with an empty `pid=` value as stopped instead of reporting a nonexistent process as running and degraded.
- Made toolkit update and rollback catalog-wide by default, with manifest-selected version and repository policy, explicit `--local-only` internal operations, and no production repository constants in installed application or test code.
- Added manifest-approved local self-update on every installed `llmops` invocation, with verified release installation, recursion protection, re-execution into the selected runtime, and fail-open diagnostics when the approved artifact is unavailable.
- Added health-independent component uptime to CLI and TUI status, with machine-readable elapsed seconds, observed start time, and provenance so degraded-but-running processes retain their restart age.
- Added remote-safe MLX-Audio reference aliases, strict capability-aware expressive controls, redacted bridge diagnostics, registry health metadata, and a revision-pinned TTS evaluation workflow.
- Added template-driven `component logs --list`, bounded reads, JSON output, and interrupt-safe follow mode with component-host and execution-user resolution.
- Replaced the TUI log preview with a full-screen, scrollable viewer providing declared channel selection, line limits, refresh, bounded polling follow, remote path identity, equivalent CLI, and Escape-safe cleanup.
- Made managed launchd start and restart symmetric: an unloaded job bootstraps its configured plist before kickstart, bootstrap failures stop the operation, and stop remains idempotent.
- Replaced the TUI's one-page Add Component modal with a schema-driven four-step placement, settings, connections, and review flow that creates disabled components and displays inferred dependencies before mutation.
- Added grouped full-screen component editing with hidden advanced fields, per-field validation, reset/revert controls, shared-profile impact warnings, and persistent Save versus explicit Save & Restart actions.
- Added reviewed local-template import to the TUI Service Catalog using the same authority hash, transaction, validation, plan, and equivalent CLI contract as `llmops template import`.
- Added labels, help, units, grouping, advanced disclosure, and structured argument editing metadata to the initial llama.cpp/modelctl, model-proxy, TTS bridge, standalone, launchd, SSH tunnel, and external HTTP templates.
- Rendered ordinary product history as a Rich table while preserving JSON, headered TSV, and newest-per-product output.
- Corrected standalone topology validation so optional restart commands are validated when present but are not required when start, stop, and status are valid.
- Forced installer environment creation to use the application-owned UV-managed CPython even when the invoking shell has Conda or another virtual environment activated.
- Corrected aggregate status on same-machine cross-user control invocations by using remote status whenever the snapshot host's execution user differs from the invoking user. This keeps desired lifecycle state aligned with the component owner's state file.
- Added a validated, authority-owned append-only product installation ledger with trusted-controller reconciliation, role-filtered omission, product detail/history inspection, artifact identity, validation evidence, and rollback provenance.
- Added header-bearing TSV output and newest-per-product selection to `llmops product history` through `-t`/`--tsv` and `-n`/`--newest`.

### Beta release readiness

- Routed nominally local component operations through the configured SSH control endpoint when the component execution user differs from the invoking OS account, preventing cross-user CLI and TUI actions from accidentally running the caller's local wrappers.
- Split rendered proxy diagnostics into immediately flushed, request-ID-correlated request and response frames so long-running model calls appear in the log before completion.
- Resolved `~/` log paths against the component execution user's remote home, allowing host-qualified log inspection for launchd, agent, process, model, proxy, and bridge components.
- Classified a client disconnect that occurs while awaiting upstream response headers as a canceled exchange instead of a proxy-generated HTTP 500, and made rendered diagnostics label the abandoned upstream response without exposing a misleading broken-pipe model response.
- Standardized human-readable model-proxy raw and rendered frame timestamps as `YYYY-MM-DD HH:MM:SS.mmm UTC`, matching model mark-time logs while retaining ISO-8601 timestamps in machine-readable NDJSON.
- Reworked schema-generated Textual component forms into labeled groups with canonical field paths and explicit persistent **Save**, **Save & Restart**, and **Cancel** actions; restart-aware saves use detached operations and leave intentionally stopped components stopped.
- Prevented unchanged Textual forms from materializing schema defaults, added expected-authority-hash protection to form submissions, and corrected typed parsing for JSON Schema fields whose type is a union such as integer-or-string.
- Restricted model-proxy chat-template rendering to actual chat-completion requests, recording body-bearing model-discovery calls as diagnostic skips instead of false `No messages provided` template errors.
- Added correlated, human-readable model response blocks to the rendered-prompt log, reconstructing streamed reasoning, visible content, split tool calls, finish reasons, usage, and timings while the raw log and proxy transport remain byte-for-byte unchanged.
- Made rendered diagnostics append one atomic request-ID-correlated exchange with the exact template output, reconstructed model response, explicit SSE/HTTP completion boundary, labeled upstream reasoning, and opt-in `-t`/`--show-reasoning` source-reasoning visibility without changing proxy traffic.
- Kept the schema-backed reasoning switch compatible with the Bash 3.2 interpreter selected by a direct macOS wrapper invocation.
- Removed the misleading rendered-log skip preamble from eligible chat exchanges while retaining explicit skip records for non-chat diagnostics.
- Added a reconciled product-release manifest with explicit component bindings, real managed-product versions, latest-release metadata, update disposition, and `llmops product list/show` inspection.
- Included role-filtered product manifests in immutable configuration snapshots so every observing runtime reports the same release identity without receiving unrelated component bindings.
- Added a manifest-selected observed-runtime version strategy for toolkit-owned processes, keeping a running older proxy or bridge release visible until deliberate restart.
- Unified the default CLI and TUI status columns through one shared presentation contract while keeping toolkit/runtime identity separate from managed-product versions.
- Excluded externally owned tool and service components from stack lifecycle plans while retaining them in stack status; direct lifecycle mutations remain read-only.
- Changed the media-history template to remove every textual image tool call/result pair, including the most recent truncated result, while preserving native structured vision requests and their Qwen vision placeholders.
- Added canonical configuration schema version 2 with versioned JSON Schema 2020-12 service templates, constrained UI metadata, one-time v1 migration, and no runtime v1 compatibility reads.
- Added built-in templates for llama.cpp, generic non-llama modelctl workloads, model-proxy, tts-bridge, standalone processes, user and external launchd, SSH tunnels, generic agents, external HTTP services, RTK, and experimental user systemd.
- Made schema-v2 migration normalize real proof-of-concept `env` profiles, string service ports, native-MTP llama settings, non-llama TTS modelctl profiles, external agents, and launchd-owned tunnels without deleting source fields.
- Allowed reconciliation to replace a selected version-one snapshot during the bounded schema-v2 cutover while retaining strict version-two-only runtime reads and target-side validation before selection.
- Prevented local-target reconciliation probes from inheriting authority-tree path overrides and comparing the mutable authority hash to the selected role-filtered snapshot.
- Kept Textual desired-state reloads bound to the explicitly selected configuration root and added headless acceptance that creates a complete disabled component/profile through generated forms without manual JSON.
- Added schema-aware template, profile, and component inspection, typed multi-field `--set` and `--unset`, transactional profile creation/editing/cloning, component add/clone/retire/restore, stale-authority-hash refusal, and endpoint-derived dependencies.
- Added a Textual Service Catalog, generated profile forms, full component Details, stack membership/dependency inspection, dynamic host/profile/endpoint choices, and llama.cpp speculation conflict handling.
- Added one designated desired-state authority to the observer catalog. Schema mutations invoked on another trusted host are forwarded to the authority, and `llmops tui` launched on a trusted peer runs on the authority through SSH.
- Added RTK as a non-service tool template with version, telemetry, verification, gain, and Hermes dry-run actions. Live evidence confirms telemetry disabled and leaves hook installation behind an explicit canary approval gate.
- Replaced inherited Textual accent states with one explicit blue-gray high-contrast palette across Settings, forms, select overlays, buttons, cursors, and scrollbars.
- Styled condition, lifecycle, health, component version, and drift independently in CLI and TUI status so healthy processes remain visibly healthy while stale-runtime and other attention conditions stay visible.
- Prevented delayed main-table highlight events from updating a detail widget behind an active configuration or catalog modal, and suppressed the routine SSH closure banner for authority-routed TUI sessions.
- Made topology filters apply immediately, replaced Apply with Reset, restored semantic host/component colors, exposed Settings in the primary action bar, and made the visible Quit button exit directly.
- Moved the TUI's clickable lifecycle action bar above the component table so primary controls remain immediately accessible.
- Made a newer controller reselect a complete target retained as an older peer's `previous` release, allowing coordinated return after rollback without relying on the old peer's update implementation.
- Prevented failed duplicate-release installation from deleting the pre-existing immutable release directory through its cleanup trap.
- Made selected-host rollback honor `--host` and `--all-hosts`, skip peers already at the target release, and reselect a complete target already present as `previous` instead of reinstalling or deleting it during failure recovery.
- Persisted the immutable runtime that launched each model process and made runtime provenance prefer that start marker over a newer selected wrapper.
- Pruned historical assistant tool calls that explicitly decode or save prior base64 media even when the copied bytes are referenced through a temporary file rather than embedded in the call itself.
- Corrected configuration reconciliation and TUI configuration editing to consume the mutable authority tree rather than regenerating desired snapshots from the active deployed revision.
- Replaced the custom latest-image template with a structurally detected media-history template that removes textual image tool results and assistant-side base64 copies while leaving native structured multimodal content intact. The stock Qwen template remains unchanged.
- Added `llmops config effective`, host-qualified component log channels, component runtime/version inspection, configurable lifecycle timeouts, and persisted detached operation records.
- Added desired-versus-observed runtime reporting and stale-runtime detection based on live process commands and immutable release identities.
- Made long-running TUI lifecycle and toolkit update actions continue through detached short-lived workers so exiting the TUI neither cancels nor waits for active work.
- Added operation progress states, mouse-accessible actions, Escape-safe modals, populated topology filters, lower-intensity accessible colors, and explicit log host/channel display.
- Replaced the ambiguous status field with independent lifecycle, health, condition, and observability fields, plus distinct toolkit and observed component versions.
- Added the configured component execution identity as `execution_user` in JSON and `RUN_AS` in CLI and TUI status, distinguishing service ownership from the operator invoking LLM-Ops-Kit.
- Persisted operator-requested lifecycle state so an intentional stop reports `lifecycle=stopped`, `desired_lifecycle=stopped`, and `condition=down` instead of a false error; unexpectedly stopped components remain errors.
- Corrected model-proxy observation so a live proxy with an unavailable upstream is reported as running and degraded rather than stopped.
- Centralized component mutation preparation so CLI and Textual operations enforce the same active-dependent stop policy.
- Added immediate keyboard-driven detail updates, selection preservation, high-contrast status styling, contextual help, local automatic-refresh settings, and shared organization/site labels to the Textual console.
- Added bounded host-grouped topology projections with table, JSON, Mermaid, and DOT CLI output and a filterable collapsible Textual view.
- Added optional adapter update and relocation capability contracts without enabling unsafe generic mutation behavior.
- Packaged the control library in a conventional `src/llmops_kit` layout with one authoritative version, console entry point, locked dependencies, built-in resources, and optional Textual dependency metadata.
- Added a checksummed release wheelhouse containing the project, Jinja2, Textual, and transitive dependencies for offline installation.
- Made the release builder consume commit metadata exported into `RELEASE.json`, allowing the public artifact to be built directly from `git archive` without reconstructing a Git checkout.
- Reworked installation around one UV-managed Python runtime and one application environment per immutable release; installed commands no longer depend on system Python, Conda activation, virtual environments, or shell startup files.
- Added normal and `--minimal` installation, repair, local and coordinated host update, installer-level rollback, default uninstall, and purge behavior.
- Added a versioned adapter registry, built-in adapter manifests, adapter discovery through Python entry points, `llmops adapter` commands, and conformance tests.
- Added the on-demand `llmops tui` operations console with status, lifecycle plans, logs, deterministic validation, guided existing-component configuration, explicit confirmation, and equivalent CLI commands.
- Added runtime version, catalog/configuration hashes, authority, drift, and synchronization metadata to status records.
- Made the CLI and Textual TUI use one catalog-aware status collector so intentionally peer-unobservable components consistently report `authority-only` rather than `unreachable`.
- Made maintainer precheck load the release-candidate source tree explicitly, preventing an older installed package from satisfying or breaking source regressions.
- Made trusted control-host snapshots carry the complete secret-free topology while component-only hosts remain role-filtered, allowing dependency-aware lifecycle operations from either trusted host.
- Made aggregate peer status constrain each remote observation to that peer's owned components, preventing duplicate observations when trusted hosts share the complete topology.
- Made model-proxy prefer the application-owned Python interpreter when no service-specific interpreter is configured, including clean-archive render operation.
- Added `llmops --version` for direct installed-runtime verification.
- Made every installed runtime wrapper select the same managed `current-config` revision as the public `llmops` command, including cross-host model lifecycle operations.
- Made every SSH transport use the inventory `control_host` when present, preventing peer operations from resolving a remote host's local service address such as `localhost` on the wrong machine.
- Added transactionally verified role-filtered configuration revisions, `llmops config hash`, and `llmops config reconcile`; manual target drift blocks replacement and is never merged automatically.
- Added coordinated remote update preflight, artifact staging, older-peer use, missing-peer bootstrap, sequential apply, post-update version/configuration verification, and rollback of hosts changed by a failed invocation.
- Added dual-architecture macOS wheelhouses for Apple Silicon and Intel, plus custom-prefix install metadata so guided initialization and probes use the actual application layout.
- Added an explicit macOS platform gate so experimental Linux runs stop before selecting or downloading an incompatible Apple runtime.
- Restricted release extraction to data-safe tar members for repository-free distribution and remote updates.
- Removed UV's generated wheelhouse ignore file from runtime archives.
- Made the installed launcher select the active immutable configuration revision by default while preserving an explicit configuration override.
- Added a bounded first-beta rollback path that restores a prior immutable script runtime and can return to the application-owned beta release.
- Made configuration reconciliation preserve drift details returned with nonzero status, refuse unreachable/error targets, retain immutable revisions, and record the previous configuration link before atomic replacement.
- Retired the proof-of-concept source-checkout deployment and stage/drift implementation in favor of repository-free updates and independent desired-state reconciliation.
- Added operator, TUI, adapter, remote-operation, installation, upgrade, rollback, and recovery documentation.
- Added a publication-ready engineering evidence report with architecture invariants, acceptance evidence, and Mermaid diagrams for topology, coordinated updates, immutable rollback, reverse dependency shutdown, and configuration reconciliation.

### Product direction

- Defined LLM-Ops-Kit as an extensible, lightweight AI subsystem control plane rather than a container scheduler, model engine, or agent.
- Specified clean module boundaries for configuration, schemas, topology, planning, execution, adapters, transports, deployment, observability, and operator interfaces.
- Defined a versioned adapter manifest and capability model so launchd, systemd, standalone processes, SSH, model engines, agents, memory systems, optimization tools, and observability providers can be added without modifying the control core.
- Established `llmops` as the canonical public command representation while requiring CLI, Textual TUI, optional WebUI, and future agent skills to consume the same operation model and display equivalent commands.
- Added a one-week beta roadmap centered on a UV-owned runtime, Textual control panel, existing llama.cpp stack, model-proxy observability, and two-user macOS acceptance.
- Audited the existing Secrets-Kit bootstrap and release workflow for reuse. Adopted its UV discovery/bootstrap, versioned runtime, wheel, state, repair/upgrade, artifact, and multi-host acceptance patterns while explicitly excluding product-specific initialization and embedded Python shell blocks.
- Defined staged reuse of MLXForge's static FastAPI WebUI patterns and visual/widget contracts without introducing a repository dependency or prematurely extracting a shared package.
- Recorded completion of the 48-hour runtime soak and regenerated two source-date operational reports from 48 hourly archived records without hiding the migration and cold-cycle exceptions.
- Kept systemd/Linux, MLXForge, Mnemosyne, RTK, Headroom, optional WebUI, and external TTS providers behind explicit staged acceptance gates.

## Operator V1 Release Candidate

### Configuration and migration

- Replaced proof-of-concept shell configuration with canonical JSON profiles, inventories, services, and dependency-aware stacks.
- Added transactional guided initialization with selective reuse and normalization of existing model profiles.
- Added classified one-way migration for legacy model, service, agent, and inventory inputs without retaining runtime compatibility reads.
- Added read-only host probing for SSH, executables, Python, model paths, launchd, ports, architecture, and memory.

### Lifecycle and multi-host operation

- Added independent component lifecycle operations and dependency-aware stack composition with non-mutating plans, readiness checks, idempotence, cascade behavior, and partial-start rollback.
- Added the proof-of-concept immutable multi-host deployment that established the role-filtered configuration and topology contracts later replaced by beta update and reconciliation commands.
- Added aggregate `llmops status`, trusted peer host operations over SSH, absolute remote command paths, and explicit `authority-only` status for components intentionally observable only from the desired-state authority.
- Added component help descriptions and agent-neutral profiles without privileged Hermes or OpenClaw behavior.

### Installation and updates

- Added a runtime-only `.tar.xz` release artifact with a per-file manifest and external SHA-256 checksum.
- Added a separately checksummed bootstrap installer for repository-free installation.
- Added `llmops update` check, plan, JSON, verified local apply, and offline artifact workflows.
- Added clean-archive fresh-install, upgrade, repair, rollback, uninstall, purge, migration, privacy, documentation, and macOS release checks.
- Excluded tests, migration fixtures, private topology, and maintainer-only release tooling from installed runtime payloads.
- Made maintainer prechecks use the environment-selected `python`, report its resolved path and version, reject interpreters outside an active Conda or virtualenv prefix, and honor `PYTHON_BIN` as an explicit override.

### Models, proxy, and logging

- Centralized model log rotation using copy-and-truncate so active log paths and inodes remain stable for monitoring tools.
- Kept model-proxy strictly passive: diagnostic prompt rendering never changes the request forwarded upstream.
- Added Hugging Face-compatible `raise_exception` support to model-proxy chat-template rendering, with regressions against the shipped Qwen template.
- Added an optional Qwen template derived from the unchanged stock template that prunes textual image tool responses while preserving native structured multimodal inputs.
- Added focused regressions for historical tool exchanges, duplicate embedded payloads, and structured image and video content.

### Cleanup and documentation

- Removed repository synchronization, post-commit synchronization, ignored runtime wrappers, embedded Python in shell scripts, private machine defaults, and obsolete internal procedures.
- Replaced generated ignore rules with a project-specific `.gitignore` and removed repository-local staging and temporary artifacts.
- Rewrote operator documentation for the final `llmops` command surface, clean installation, migration, configuration, proxy diagnostics, upgrades, rollback, and uninstall.

## Pre-release History

Earlier commits document the exploratory model runners, proxy tap, TTS bridge, and deployment experiments that led to operator v1. Those proof-of-concept interfaces are not supported by this release.

#!/usr/bin/env python
"""Dependency-aware component planning and lifecycle execution."""

from __future__ import annotations

import fcntl
import json
import logging
import os
import stat
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass, replace
from itertools import groupby
from pathlib import Path
from typing import Any, Callable, Iterator, Optional, TextIO

try:
    from llmops_drivers import CommandResult, ComponentRunner, DriverError, build_component_command, restart_actions
    from llmops_lifecycle_state import LifecycleStateError, LifecycleStateStore
    from llmops_topology import (
        Component,
        Stack,
        Topology,
        TopologyError,
        dependency_closure,
        dependent_closure,
        load_profile,
        topological_order,
    )
except ModuleNotFoundError:  # pragma: no cover
    from .llmops_drivers import CommandResult, ComponentRunner, DriverError, build_component_command, restart_actions
    from .llmops_lifecycle_state import LifecycleStateError, LifecycleStateStore
    from .llmops_topology import (
        Component,
        Stack,
        Topology,
        TopologyError,
        dependency_closure,
        dependent_closure,
        load_profile,
        topological_order,
    )


class ExecutionError(RuntimeError):
    """Raised when a planned lifecycle operation fails."""


class LifecycleBusyError(ExecutionError):
    """A live kernel lock prevented this request from changing anything."""

    def __init__(self, owner: dict[str, Any]) -> None:
        self.lifecycle_owner = owner
        action = owner.get("action")
        targets = owner.get("targets") or []
        detail = f": {action}" if action else ""
        if targets:
            detail += " " + ", ".join(targets)
        if owner:
            detail += f" ({owner['phase']}, PID {owner['pid']}, {owner['elapsed_seconds']}s elapsed)"
        super().__init__(
            f"another lifecycle operation is running{detail}. "
            "Nothing was changed. Retry when that operation finishes; --force does not bypass a live lock."
        )


class RestartError(ExecutionError):
    """Carry the failed phase without requiring callers to expose driver output."""

    def __init__(self, component_id: str, phase: str, detail: str) -> None:
        self.component_id = component_id
        self.restart_phase = phase
        super().__init__(f"{component_id}: restart failed during {phase}: {detail}")


_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Operation:
    """One ordered component lifecycle operation."""

    component: Component
    action: str
    rollback_on_failure: bool = True

    def as_dict(self) -> dict[str, str]:
        """Return a stable JSON-compatible operation."""

        return {
            "component": self.component.qualified_id,
            "host": self.component.host,
            "driver": self.component.driver,
            "action": self.action,
        }


OperationOutcome = tuple[Operation, Optional[CommandResult], bool, Optional[Exception]]


@dataclass(frozen=True)
class MutationPlan:
    """A component plan plus currently active dependent impact."""

    operations: tuple[Operation, ...]
    active_dependents: tuple[Component, ...] = ()

    @property
    def requires_force(self) -> bool:
        """Return whether a target-only stop would disrupt dependents."""

        return bool(self.active_dependents)


def component_plan(
    topology: Topology,
    component: Component,
    action: str,
    *,
    cascade: bool = False,
    no_deps: bool = False,
) -> list[Operation]:
    """Build an ordered plan for one component action."""

    if not component.enabled:
        raise TopologyError(f"{component.qualified_id}: component is disabled")
    stack = topology
    if action == "start":
        selected = {component.qualified_id} if no_deps else dependency_closure(stack, component)
        ordered = topological_order(stack, subset=selected)
        for item in ordered:
            if not item.enabled:
                raise TopologyError(f"{item.qualified_id}: required component is disabled")
        return [Operation(item, "start", rollback_on_failure=item.stack == component.stack) for item in ordered]
    if action == "stop":
        selected = dependent_closure(stack, component) if cascade else {component.qualified_id}
        return [
            Operation(item, "stop")
            for item in reversed(topological_order(stack, subset=selected))
            if item.enabled
        ]
    if action == "restart":
        if not cascade:
            return [Operation(component, "restart")]
        selected = dependent_closure(stack, component)
        ordered = [item for item in topological_order(stack, subset=selected) if item.enabled]
        dependents = [item for item in ordered if item.qualified_id != component.qualified_id]
        return (
            [Operation(item, "stop") for item in reversed(dependents)]
            + [Operation(component, "restart")]
            + [Operation(item, "start") for item in dependents]
        )
    if action in {"status", "logs"}:
        return [Operation(component, action)]
    raise TopologyError(f"unsupported component action: {action}")


def stack_plan(stack: Stack, action: str, *, topology: Optional[Topology] = None) -> list[Operation]:
    """Start prerequisites globally; stop/restart only the selected stack."""

    graph = topology or stack
    owned = {item.qualified_id for item in stack.components.values() if item.enabled}
    ordered = [item for item in topological_order(graph, subset=owned) if item.enabled]
    lifecycle_components = [item for item in ordered if item.ownership == "managed"]
    selected = set(owned)
    if action in {"start", "restart"}:
        for item in ordered:
            selected.update(dependency_closure(graph, item))
    starts = []
    for item in topological_order(graph, subset=selected):
        if not item.enabled and item.qualified_id not in owned:
            raise TopologyError(f"{item.qualified_id}: required component is disabled")
        if item.enabled and item.ownership == "managed":
            starts.append(Operation(item, "start", rollback_on_failure=item.qualified_id in owned))
    if action == "start":
        return starts
    if action == "stop":
        return [Operation(item, "stop") for item in reversed(lifecycle_components)]
    if action == "restart":
        return [Operation(item, "stop") for item in reversed(lifecycle_components)] + starts
    if action == "status":
        return [Operation(item, "status") for item in ordered]
    raise TopologyError(f"unsupported stack action: {action}")


def operation_batches(operations: list[Operation]) -> list[list[Operation]]:
    """Group lifecycle operations into dependency-safe concurrent waves."""

    batches: list[list[Operation]] = []
    offset = 0
    while offset < len(operations):
        action = operations[offset].action
        end = offset
        while end < len(operations) and operations[end].action == action:
            end += 1
        group = list(operations[offset:end])
        if action not in {"start", "stop"}:
            batches.extend([[operation] for operation in group])
            offset = end
            continue

        pending = group
        while pending:
            pending_ids = {operation.component.qualified_id for operation in pending}
            if action == "start":
                ready = [
                    operation
                    for operation in pending
                    if not pending_ids.intersection(operation.component.depends_on)
                ]
            else:
                pending_dependencies = {
                    dependency
                    for operation in pending
                    for dependency in operation.component.depends_on
                }
                ready = [
                    operation
                    for operation in pending
                    if operation.component.qualified_id not in pending_dependencies
                ]
            if not ready:
                raise ExecutionError("lifecycle plan contains an unresolved dependency cycle")
            batches.append(ready)
            ready_ids = {id(operation) for operation in ready}
            pending = [operation for operation in pending if id(operation) not in ready_ids]
        offset = end
    return batches


_LOCK_ACTIONS = {"start", "stop", "restart", "maintenance", "lifecycle"}
_LOCK_PHASES = {"preflight", "starting", "stopping", "restarting", "maintenance"}
_LOCK_TARGET_LIMIT = 8


def _read_lock_owner(handle: TextIO) -> dict[str, Any]:
    """Read bounded diagnostics only; flock, not this record, determines ownership."""
    try:
        handle.seek(0)
        record = json.loads(handle.read(4096))
        if not isinstance(record, dict):
            return {}
        action, phase = record.get("action"), record.get("phase")
        pid, started = record.get("pid"), record.get("started")
        targets = record.get("targets")
        now = time.monotonic()
        if (
            not isinstance(action, str) or action not in _LOCK_ACTIONS
            or not isinstance(phase, str) or phase not in _LOCK_PHASES
            or type(pid) is not int or pid <= 0
            or type(started) not in (int, float) or not 0 < started <= now
            or not isinstance(targets, list) or len(targets) > _LOCK_TARGET_LIMIT
            or not all(isinstance(item, str) and len(item) <= 241 and item.count(":") == 1
                       and all(part and part.replace("-", "").replace("_", "").replace(".", "").isalnum()
                               for part in item.split(":")) for item in targets)
        ):
            return {}
        os.kill(pid, 0)
        return {
            "action": action, "phase": phase, "pid": pid,
            "elapsed_seconds": int(now - started), "targets": targets,
        }
    except (OSError, ValueError, OverflowError):
        return {}


@contextmanager
def operation_lock(path: Path, *, action: str = "maintenance") -> Iterator[Callable[[str, list[str]], None]]:
    """Serialize mutations and publish the active wave without storing raw argv."""

    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    except OSError as exc:
        raise ExecutionError("could not open the lifecycle lock; check state-directory access") from exc
    with os.fdopen(fd, "r+", encoding="utf-8") as handle:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
            raise ExecutionError("lifecycle lock is not a private, operator-owned file; ask the operator to inspect it")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LifecycleBusyError(_read_lock_owner(handle)) from exc
        started = time.monotonic()

        def publish(phase: str, targets: list[str]) -> None:
            try:
                handle.seek(0)
                handle.write(json.dumps({
                    "action": action, "phase": phase, "pid": os.getpid(), "started": started,
                    "targets": targets[:_LOCK_TARGET_LIMIT],
                }))
                handle.truncate()
                handle.flush()
            except OSError:
                # A diagnostic write is not a reason to skip service cleanup.
                pass

        try:
            publish("maintenance" if action == "maintenance" else "preflight", [])
            yield publish
        finally:
            try:
                handle.seek(0)
                handle.truncate()
            except OSError:
                pass
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class Executor:
    """Execute component plans with idempotence and bounded rollback."""

    def __init__(
        self,
        topology: Topology,
        runner: Optional[ComponentRunner] = None,
        progress: Optional[Callable[[str, Operation], None]] = None,
        sync_runtime: bool = False,
    ) -> None:
        self.topology = topology
        self.runner = runner or ComponentRunner(topology)
        self.progress = progress
        self.sync_runtime = sync_runtime

    def _report(self, event: str, operation: Operation) -> None:
        """Keep an optional progress consumer from interrupting lifecycle safety."""

        if self.progress is not None:
            try:
                self.progress(event, operation)
            except Exception as exc:
                self.progress = None
                _LOGGER.warning(
                    "Lifecycle progress disabled after callback failure (%s)",
                    type(exc).__name__,
                )

    def active_dependents(self, component: Component) -> list[Component]:
        """Return running downstream dependents, excluding the target."""

        stack = self.topology
        selected = dependent_closure(stack, component) - {component.qualified_id}
        ordered = topological_order(stack, subset=selected)
        return [item for item in ordered if self.runner.is_running(item)]

    def prepare_component(
        self,
        component: Component,
        action: str,
        *,
        cascade: bool = False,
        no_deps: bool = False,
    ) -> MutationPlan:
        """Build a component plan and calculate its current operational impact."""

        dependents: tuple[Component, ...] = ()
        if action == "stop" and not cascade:
            dependents = tuple(self.active_dependents(component))
        operations = component_plan(
            self.topology,
            component,
            action,
            cascade=cascade,
            no_deps=no_deps,
        )
        return MutationPlan(tuple(operations), dependents)

    def execute_component(
        self,
        component: Component,
        action: str,
        *,
        cascade: bool = False,
        no_deps: bool = False,
        force: bool = False,
    ) -> list[CommandResult]:
        """Safely prepare and execute a component lifecycle mutation."""

        if force and action == "stop" and not cascade:
            prepared = MutationPlan(tuple(component_plan(self.topology, component, action)))
        else:
            prepared = self.prepare_component(
                component,
                action,
                cascade=cascade,
                no_deps=no_deps,
            )
        if prepared.requires_force and not force:
            names = ", ".join(item.qualified_id for item in prepared.active_dependents)
            raise ExecutionError(
                f"{component.qualified_id}: active dependents: {names}; use --force or --cascade"
            )
        return self.execute(list(prepared.operations), force=force)

    def execute(self, operations: list[Operation], *, force: bool = False) -> list[CommandResult]:
        """Start dependency-ready components without unrelated readiness barriers."""

        results: list[CommandResult] = []
        started: list[Component] = []
        stop_failures: list[str] = []
        best_effort_stop = bool(operations) and all(
            operation.action == "stop" for operation in operations
        )
        lock_path = self.topology.paths.run_dir / "orchestrator.lock"
        state_store = LifecycleStateStore(self.topology.paths.lifecycle_state_file)
        actions = {op.action for op in operations}
        label = next(iter(actions)) if len(actions) == 1 and actions <= _LOCK_ACTIONS else "lifecycle"
        if actions == {"stop", "start"}:
            label = "restart"
        with operation_lock(lock_path, action=label) as publish:
            # Preflight before a cascade can stop any of the target's dependents.
            for operation in operations:
                if operation.action == "restart":
                    try:
                        steps = restart_actions(self.topology, operation.component)
                        if steps == ("stop", "start"):
                            for step in ("stop", "status", "start"):
                                build_component_command(self.topology, operation.component, step)
                    except (DriverError, TopologyError) as exc:
                        raise RestartError(operation.component.qualified_id, "configuration", str(exc)) from exc
            if not force:
                disruptive = {op.component.qualified_id for op in operations if op.action in {"stop", "restart"}}
                observed: dict[str, str] = {}
                for operation in operations:
                    if operation.action not in {"stop", "restart"}:
                        continue
                    # Cross-stack consumers are not owned by this operation.
                    downstream = dependent_closure(self.topology, operation.component) - disruptive
                    outside = []
                    for reference in sorted(downstream):
                        item = self.topology.resolve_component(reference)
                        if not item.enabled or item.stack == operation.component.stack:
                            continue
                        if reference not in observed:
                            observed[reference] = ComponentRunner.lifecycle_from_result(item, self.runner.status(item))
                        if observed[reference] == "unknown":
                            raise ExecutionError(f"{operation.component.qualified_id}: dependent state unknown: {reference}; verify access before stopping shared services, or use --force")
                        if observed[reference] == "running":
                            outside.append(item)
                    if outside:
                        names = ", ".join(item.qualified_id for item in outside)
                        raise ExecutionError(f"{operation.component.qualified_id}: active dependents outside this plan: {names}; stop their stacks first or use --force")
            try:
                desired = state_store.load()
                batches: list[list[Operation]] = []
                for action, items in groupby(operations, key=lambda item: item.action):
                    group = list(items)
                    validated = operation_batches(group)
                    batches.extend([group] if action == "start" else validated)
                for batch in batches:
                    outcomes = self._execute_batch(batch, publish=publish)
                    batch_failure: Optional[Exception] = None
                    for operation, result, newly_started, failure in outcomes:
                        component = operation.component
                        if result is not None:
                            results.append(result)
                        if newly_started and operation.rollback_on_failure:
                            started.append(component)
                        if failure is not None:
                            if operation.action == "stop" and best_effort_stop:
                                stop_failures.append(str(failure))
                                continue
                            if batch_failure is None:
                                batch_failure = failure
                            continue
                        if operation.action in {"start", "restart"}:
                            desired[component.qualified_id] = "running"
                        elif operation.action == "stop":
                            desired[component.qualified_id] = "stopped"
                            state_store.save(desired)
                    if batch_failure is not None:
                        raise batch_failure
                if stop_failures:
                    raise ExecutionError("; ".join(stop_failures))
                if any(operation.action in {"start", "stop", "restart"} for operation in operations):
                    state_store.save(desired)
            except (DriverError, ExecutionError, LifecycleStateError):
                for component in reversed(started):
                    self.runner.run(component, "stop")
                raise
        return results

    def _execute_batch(
        self, operations: list[Operation], *, publish: Callable[[str, list[str]], None]
    ) -> list[OperationOutcome]:
        """Drain in-flight work on failure and retain plan-order rollback evidence."""

        starting = operations[0].action == "start"
        pending = dict(enumerate(operations))
        unready = {operation.component.qualified_id for operation in operations}
        if starting and len(unready) != len(operations):
            raise ExecutionError("startup plan repeats a component")
        outcomes: dict[int, OperationOutcome] = {}
        failed = False
        workers = min(8, len(operations))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures: dict[Future[OperationOutcome], int] = {}
            while pending or futures:
                if not failed:
                    ready = [
                        index
                        for index, operation in pending.items()
                        if not starting or not unready.intersection(operation.component.depends_on)
                    ]
                    admitting = ready[:workers - len(futures)]
                    active = list(futures.values()) + admitting
                    if active:
                        phase = {"start": "starting", "stop": "stopping", "restart": "restarting"}.get(
                            operations[0].action, "preflight"
                        )
                        publish(phase, [operations[index].component.qualified_id for index in active])
                    for index in admitting:
                        operation = pending.pop(index)
                        event = {
                            "start": "starting",
                            "stop": "stopping",
                            "restart": "restarting",
                        }.get(operation.action, "running")
                        self._report(event, operation)
                        futures[pool.submit(self._execute_operation, operation)] = index
                if not futures:
                    if failed:
                        break
                    raise ExecutionError("lifecycle plan contains an unresolved dependency cycle")
                completed, _ = wait(futures, return_when=FIRST_COMPLETED)
                # Inspect all completed failures before admitting any more work.
                for future in sorted(completed, key=lambda item: futures[item]):
                    index = futures.pop(future)
                    outcome = future.result()
                    outcomes[index] = outcome
                    operation, result, _, failure = outcome
                    if failure is not None:
                        failed = starting
                        event = "failed"
                    else:
                        unready.discard(operation.component.qualified_id)
                        if operation.action == "start":
                            event = "ready" if result is not None else "already running"
                        elif operation.action == "stop":
                            event = "stopped" if result is not None else "already stopped"
                        elif operation.action == "restart":
                            event = "ready"
                        else:
                            event = "complete"
                    self._report(event, operation)
        return [outcomes[index] for index in sorted(outcomes)]

    def _execute_operation(
        self,
        operation: Operation,
    ) -> OperationOutcome:
        """Execute one operation, including its readiness or shutdown gate."""

        component = operation.component
        action = operation.action
        result: Optional[CommandResult] = None
        newly_started = False
        try:
            if action == "start":
                if self.runner.is_running(component):
                    self.runner.wait_healthy(component)
                    return operation, None, False, None
                if self.sync_runtime and __package__:
                    from .llmops_autosync import sync_before_start
                    sync_before_start(component.qualified_id)
                result = self.runner.run(component, "start")
                if not result.ok:
                    return operation, result, False, ExecutionError(
                        f"{component.qualified_id}: start failed: {result.stderr or result.stdout}"
                    )
                newly_started = True
                self.runner.wait_healthy(component)
                return operation, result, True, None
            if action == "restart":
                phase = "configuration"
                try:
                    for step in restart_actions(self.topology, component):
                        phase = step
                        if step != "restart":
                            self._report("stopping" if step == "stop" else "starting", operation)
                        if step == "start" and self.sync_runtime and __package__:
                            from .llmops_autosync import sync_before_start
                            sync_before_start(component.qualified_id)
                        # Even an already-stopped service can have stale driver-owned state.
                        result = self.runner.run(component, step)
                        if not result.ok:
                            raise DriverError(result.stderr or result.stdout or f"exit status {result.returncode}")
                        if step == "stop":
                            phase = "stop verification"
                            self.runner.wait_stopped(component)
                    phase = "readiness"
                    self.runner.wait_healthy(component)
                except Exception as exc:
                    return operation, result, False, RestartError(component.qualified_id, phase, str(exc))
                return operation, replace(result, action="restart"), False, None
            if action == "stop":
                if not self.runner.is_running(component):
                    # Do not reach the older port-based proxy stop helper when it is
                    # already down: that helper can signal an unrelated port listener.
                    if component.driver not in {"modelctl", "process", "command", "agent", "tts-bridge"}:
                        return operation, None, False, None
                    if component.driver in {"process", "command", "agent"}:
                        # Read-only profiles such as RTK have no stop hook. A configured stop
                        # hook, on the other hand, must be safe and idempotent when already down.
                        profile = load_profile(self.topology.paths, component)
                        actions = profile.get("actions")
                        if profile.get("template_id") == "rtk" or (
                            isinstance(actions, dict) and "stop" not in actions
                        ):
                            return operation, None, False, None
                result = self.runner.run(component, "stop")
                if not result.ok:
                    return operation, result, False, ExecutionError(
                        f"{component.qualified_id}: stop failed: {result.stderr or result.stdout}"
                    )
                self.runner.wait_stopped(component)
                return operation, result, False, None
            return operation, self.runner.run(component, action), False, None
        except Exception as exc:
            failure = (
                exc
                if isinstance(exc, (DriverError, ExecutionError, LifecycleStateError))
                else ExecutionError(f"{component.qualified_id}: {action} failed: {exc}")
            )
            return operation, result, newly_started, failure

    def inspect(self, operations: list[Operation]) -> list[CommandResult]:
        """Execute read-only status or log operations without taking the lifecycle lock."""

        results: list[CommandResult] = []
        for operation in operations:
            if operation.action not in {"status", "logs"}:
                raise ExecutionError(f"read-only inspection cannot run {operation.action}")
            results.append(self.runner.run(operation.component, operation.action))
        return results

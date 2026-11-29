# file: backend/application/executionScope.py ; version: 1
"""
Exact admission scope for opted-in ApplicationRuns (application-execution
checkpoint CP-3).

The executor sets one ExecutionScope (applicationRunId, jobId) around each
Job it admits. On an opted-in run, runJob requires such a scope for that run
and that Job, with no top-level Job already admitted in it; top-level
invokeCapability requires being inside an admitted Job. Capability calls made
from inside the Job (ctx.capabilities.call, LLM pipeline helpers) carry the
same context and are recognized by it, not by thread identity or a flag.
"""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

__all__ = ["ExecutionAdmissionRefused", "ExecutionScope", "currentExecutionScope", "executionScope"]


class ExecutionAdmissionRefused(RuntimeError):
    """A Job or top-level invocation was refused outside the executor's admission (CP-3)."""


@dataclass(slots=True)
class ExecutionScope:
    """One executor admission: the run, the Job, and what happened to it."""

    applicationRunId: str
    jobId: str
    admitted: bool = False
    started: bool = False


_scope: ContextVar[ExecutionScope | None] = ContextVar("tertalis.application.executionScope", default=None)


def currentExecutionScope() -> ExecutionScope | None:
    """Returns the admission scope of the current execution context, if any."""
    return _scope.get()


@contextmanager
def executionScope(scope: ExecutionScope) -> Iterator[ExecutionScope]:
    """Makes scope current for the enclosed execution; always cleared on exit."""
    if not isinstance(scope, ExecutionScope):
        raise TypeError("scope must be an ExecutionScope.")
    token = _scope.set(scope)
    try:
        yield scope
    finally:
        _scope.reset(token)

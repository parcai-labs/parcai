"""Unsolved rewind demos. No runtime, no network, no secrets.

A chosen rewind moves the agent's memory back and leaves the later provider
writes in place. A crash drops the agent's memory and leaves every write in
place. The five writes are the MVP adapter operations. The runtime half of
these scenarios waits on the LIFO unwind.
"""

from __future__ import annotations

WRITES = (
    ("aws", "run_instances"),
    ("stripe", "create_charge"),
    ("github", "create_branch"),
    ("jira", "create_issue"),
    ("slack", "post_message"),
)


class ExternalWorld:
    """Provider state that does not move when the agent rewinds or dies."""

    def __init__(self) -> None:
        self.resources: list[tuple[str, str, int]] = []

    def apply(self, provider: str, operation: str) -> tuple[str, str, int]:
        created = (provider, operation, len(self.resources) + 1)
        self.resources.append(created)
        return created


def chosen_rewind(world: ExternalWorld) -> tuple[list[tuple[str, str, int]], list[tuple[str, str, int]]]:
    """Do every write, then rewind the agent's memory to the first step."""
    memory: list[tuple[str, str, int]] = []
    for provider, operation in WRITES:
        memory.append(world.apply(provider, operation))
    memory = memory[:1]
    return memory, list(world.resources)


def terminal_dropoff(world: ExternalWorld) -> tuple[list[tuple[str, str, int]], list[tuple[str, str, int]]]:
    """Do every write, then lose the agent's memory. Nothing cleans the world up."""
    memory: list[tuple[str, str, int]] = []
    for provider, operation in WRITES:
        memory.append(world.apply(provider, operation))
    memory.clear()
    return memory, list(world.resources)

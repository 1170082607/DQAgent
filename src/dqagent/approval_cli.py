"""Neutral foreground approval provider for bounded governed actions."""

from __future__ import annotations

from collections.abc import Callable
from typing import TextIO, cast

from dqagent.execution import RunContext
from dqagent.tool_governance import (
    ApprovalDecision,
    ApprovalRequestView,
)

__all__ = ["ForegroundApprovalProvider"]


class ForegroundApprovalProvider:
    """Interactive exact-action approval using only a sanitized request view."""

    def __init__(
        self,
        *,
        input_fn: Callable[[str], str] | None = None,
        output: TextIO | None = None,
        provider_identity: str = "foreground-console-approval-v1",
    ) -> None:
        if input_fn is not None and not callable(input_fn):
            raise TypeError("foreground approval input must be callable")
        if output is not None and not callable(getattr(output, "write", None)):
            raise TypeError("foreground approval output must provide write")
        self._input = input_fn or input
        self._output = output
        self._identity = self._bounded_text(provider_identity)

    @property
    def identity(self) -> str:
        return self._identity

    @property
    def supports_deadline(self) -> bool:
        # A blocking console read cannot be force-interrupted by RunContext.
        return False

    def request_approval(
        self,
        request: ApprovalRequestView,
        context: RunContext,
    ) -> ApprovalDecision:
        if not isinstance(request, ApprovalRequestView):
            raise TypeError("foreground approval requires an ApprovalRequest")
        context.check_active()
        self._write(self.format_request(request))
        answer = self._input("approve exact action [y/N]: ")
        context.check_active()
        if answer.strip().casefold() in {"y", "yes"}:
            return cast(
                ApprovalDecision,
                request.approve(provider_identity=self.identity),
            )
        return cast(
            ApprovalDecision,
            request.reject(
                reason="approval_rejected_by_user",
                provider_identity=self.identity,
            ),
        )

    def decide(
        self,
        request: ApprovalRequestView,
        context: RunContext,
    ) -> ApprovalDecision:
        return self.request_approval(request, context)

    @classmethod
    def format_request(cls, request: ApprovalRequestView) -> str:
        """Render the bounded, already-sanitized exact approval summary."""

        def line_safe(value: object) -> str:
            return str(value).replace("\r", "\\r").replace("\n", "\\n")

        capabilities = ",".join(line_safe(item) for item in request.required_capabilities) or "none"
        available = ",".join(line_safe(item) for item in request.available_capabilities) or "none"
        scope_kind = line_safe(request.scope_kind)
        scope_id = line_safe(request.scope_id)
        scope_label = (
            f"scope_id: {scope_id}"
            if scope_kind != "workspace"
            else f"workspace_id: {scope_id}"
        )
        return (
            "\nApproval required for one exact governed action\n"
            f"action: {line_safe(request.action_display)}\n"
            f"scope_kind: {scope_kind}\n"
            f"{scope_label}\n"
            f"action_kind: {line_safe(request.action_kind)}\n"
            f"effect_kind: {line_safe(request.effect_kind)}\n"
            f"action_digest: {request.action_digest}\n"
            f"policy: {line_safe(request.policy_identity)} / {line_safe(request.policy_reason)}\n"
            f"required_capabilities: {line_safe(capabilities)}\n"
            f"available_capabilities: {line_safe(available)}\n"
            f"backend: {line_safe(request.backend_identity)}\n"
            f"precondition_count: {len(request.preconditions.items)}\n"
        )

    @staticmethod
    def _bounded_text(value: object) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("approval provider identity must be non-empty text")
        if len(value) > 128 or "\x00" in value:
            raise ValueError("approval provider identity exceeds its bound or contains NUL")
        return value

    def _write(self, value: str) -> None:
        if self._output is None:
            print(value, end="")
            return
        self._output.write(value)
        self._output.flush()

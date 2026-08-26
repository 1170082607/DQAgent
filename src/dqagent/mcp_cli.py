"""Foreground ``dqagent-mcp`` command-line composition."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TextIO

from dotenv import dotenv_values

from dqagent.approval_cli import ForegroundApprovalProvider
from dqagent.config import ModelProvider, Settings
from dqagent.errors import DQAgentError
from dqagent.mcp import MCPServerConfig, load_mcp_server_config
from dqagent.mcp_application import (
    MCPFailureEvidence,
    MCPRunRequest,
    MCPRunResult,
    create_mcp_agent_application,
)
from dqagent.providers import create_llm_client
from dqagent.runtime import RetryPolicy
from dqagent.subprocesses import normalize_secret_values
from dqagent.tool_governance import NonInteractiveApprovalProvider

__all__ = ["build_parser", "main"]

_LLM_ENVIRONMENT_NAMES = frozenset(
    {
        "DQAGENT_PROVIDER",
        "DQAGENT_MODEL",
        "DQAGENT_BASE_URL",
        "DQAGENT_TIMEOUT_SECONDS",
        "DQAGENT_RUN_TIMEOUT_SECONDS",
        "DQAGENT_MAX_MODEL_ATTEMPTS",
        "OPENAI_API_KEY",
        "OPENAI_BASE_URL",
        "LLAMA_CPP_API_KEY",
        "LLAMA_CPP_BASE_URL",
    }
)
_MAX_OUTPUT_CHARACTERS = 16_384
_MAX_FAILURE_CHARACTERS = 512


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dqagent-mcp",
        description="Run one foreground, governed MCP-agent request.",
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("-m", "--message", required=True)
    parser.add_argument(
        "--provider",
        choices=[provider.value for provider in ModelProvider],
        help="Override DQAGENT_PROVIDER.",
    )
    parser.add_argument("--model", help="Override DQAGENT_MODEL.")
    parser.add_argument("--base-url", help="Override the selected provider base URL.")
    parser.add_argument("--timeout", type=float, help="Override DQAGENT_TIMEOUT_SECONDS.")
    parser.add_argument(
        "--run-timeout",
        type=float,
        help="Override DQAGENT_RUN_TIMEOUT_SECONDS.",
    )
    parser.add_argument(
        "--max-model-attempts",
        type=int,
        help="Override DQAGENT_MAX_MODEL_ATTEMPTS.",
    )
    parser.add_argument(
        "--non-interactive",
        action="store_true",
        help="Fail closed when an MCP tool requires foreground approval.",
    )
    return parser


def _scoped_environment(
    config: MCPServerConfig,
    *,
    environ: Mapping[str, str] | None = None,
    dotenv_path: str | Path | None = None,
) -> dict[str, str]:
    source = dict(os.environ if environ is None else environ)
    try:
        dotenv = dotenv_values(dotenv_path)
    except OSError:
        dotenv = {}
    selected_names = _LLM_ENVIRONMENT_NAMES | frozenset(config.environment_names)
    for name in selected_names:
        if name in source:
            continue
        value = dotenv.get(name)
        if isinstance(value, str):
            source[name] = value
    return source


def _settings_from_args(
    args: argparse.Namespace,
    environ: Mapping[str, str],
) -> Settings:
    selected = dict(environ)
    if args.provider:
        selected["DQAGENT_PROVIDER"] = args.provider
    if args.model:
        selected["DQAGENT_MODEL"] = args.model
    if args.base_url:
        selected["DQAGENT_BASE_URL"] = args.base_url
    if args.timeout is not None:
        selected["DQAGENT_TIMEOUT_SECONDS"] = str(args.timeout)
    if args.run_timeout is not None:
        selected["DQAGENT_RUN_TIMEOUT_SECONDS"] = str(args.run_timeout)
    if args.max_model_attempts is not None:
        selected["DQAGENT_MAX_MODEL_ATTEMPTS"] = str(args.max_model_attempts)
    return Settings.from_env(selected)


def _server_environment(
    config: MCPServerConfig,
    environ: Mapping[str, str],
) -> dict[str, str]:
    return {
        name: environ[name]
        for name in config.environment_names
        if name in environ
    }


def _secret_values(
    config: MCPServerConfig,
    settings: Settings,
    environ: Mapping[str, str],
) -> tuple[str, ...]:
    values = [
        environ[name]
        for name in config.environment_names
        if name in environ
    ]
    if settings.api_key != "local":
        values.append(settings.api_key)
    return normalize_secret_values(values, max_items=64)


def _sanitize_text(
    value: object,
    *,
    secret_values: Sequence[str] = (),
    maximum: int,
) -> str:
    if not isinstance(value, str):
        return "[unavailable]"
    rendered = value
    for secret in secret_values:
        rendered = rendered.replace(secret, "[redacted]")
    safe: list[str] = []
    for character in rendered:
        if ord(character) < 32 and character not in "\t\r\n":
            safe.append("?")
        else:
            safe.append(character)
    return "".join(safe)[:maximum]


def _render_result(
    result: MCPRunResult,
    *,
    secret_values: Sequence[str],
    output: TextIO,
) -> None:
    answer = _sanitize_text(
        result.output.content,
        secret_values=secret_values,
        maximum=_MAX_OUTPUT_CHARACTERS,
    )
    output.write(f"{answer}\n")
    output.write("summary:\n")
    output.write(f"run_id: {result.run_id}\n")
    output.write(f"catalog_generation: {result.catalog.generation_digest}\n")
    output.write(f"catalog_admitted_count: {result.catalog.admitted_count}\n")
    output.write(f"catalog_omitted_count: {result.catalog.omitted_count}\n")
    output.write(f"catalog_page_count: {result.catalog.page_count}\n")
    output.write(f"action_record_count: {len(result.action_records)}\n")
    output.write(f"unknown_effect: {result.unknown_effect}\n")
    output.write(f"evidence_complete: {result.evidence_complete}\n")
    output.write(f"cleanup_complete: {result.cleanup_complete}\n")
    output.write(f"observation_limitation_count: {len(result.observation_limitations)}\n")
    output.write("rollback_claimed: false\n")


def _render_failure(
    error: DQAgentError,
    *,
    output: TextIO,
) -> None:
    output.write(f"error_type: {type(error).__name__}\n")
    output.write(f"error_category: {error.category.value}\n")
    if error.run_id:
        output.write(f"run_id: {_sanitize_text(error.run_id, maximum=128)}\n")
    reason = getattr(error, "reason_code", None)
    if isinstance(reason, str) and reason:
        output.write(f"reason: {_sanitize_text(reason, maximum=_MAX_FAILURE_CHARACTERS)}\n")

    evidence = getattr(error, "mcp_failure_evidence", None)
    if not isinstance(evidence, MCPFailureEvidence):
        evidence = getattr(error, "failure_evidence", None)
    if isinstance(evidence, MCPFailureEvidence):
        output.write("failure_evidence: bounded\n")
        output.write(f"catalog_observed: {evidence.catalog is not None}\n")
        output.write(f"action_record_count: {len(evidence.action_records)}\n")
        output.write(f"request_may_have_been_sent: {evidence.request_may_have_been_sent}\n")
        output.write(
            "cleanup_complete: "
            f"{evidence.cleanup.cleanup_succeeded if evidence.cleanup is not None else False}\n"
        )
        output.write(
            f"observation_limitation_count: {len(evidence.observation_limitations)}\n"
        )
        output.write("rollback_claimed: false\n")


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = load_mcp_server_config(args.config)
        environ = _scoped_environment(config)
        settings = _settings_from_args(args, environ)
        server_environment = _server_environment(config, environ)
        secrets = _secret_values(config, settings, environ)
        non_interactive = args.non_interactive or not sys.stdin.isatty()
        approval_provider = (
            NonInteractiveApprovalProvider()
            if non_interactive
            else ForegroundApprovalProvider(output=sys.stderr)
        )
        application = create_mcp_agent_application(
            config,
            create_llm_client(settings),
            approval_provider=approval_provider,
            environment=server_environment,
            secret_values=secrets,
            default_timeout_seconds=settings.run_timeout_seconds,
            retry_policy=RetryPolicy(max_attempts=settings.max_model_attempts),
        )
        result = application.run(MCPRunRequest(args.message))
        _render_result(result, secret_values=secrets, output=sys.stdout)
        return 0 if result.clean_success else 1
    except DQAgentError as error:
        _render_failure(error, output=sys.stderr)
        return 1
    except (OSError, TypeError, ValueError) as error:
        print(f"error_type: {type(error).__name__}", file=sys.stderr)
        print("error_category: configuration", file=sys.stderr)
        print(
            f"reason: {_sanitize_text(type(error).__name__, maximum=_MAX_FAILURE_CHARACTERS)}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

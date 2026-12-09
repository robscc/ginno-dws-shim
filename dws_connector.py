"""Ginno's managed connector entry points for a DingTalk account."""

from __future__ import annotations

import argparse
import asyncio
import os
import pwd
import sys
from pathlib import Path

from dws_client import MAX_FRAME_BYTES, Account, Binding, DwsClient, DwsError, decode, stable_id
from dws_contacts import ContactDirectory
from dws_shim import (
    _STOP_ERRORS,
    error_code,
    hello_result,
    now_ms,
    read_request,
    run_with_ledger,
    serve_shim,
    validate_binding,
)
from dws_store import private_file, wire

_FIELDS = {
    "profile",
    "account_label",
    "dws_path",
    "dws_config_dir",
    "peer_open_id",
    "conversation_id",
    "peer_label",
}
_HISTORY_WINDOW_MS = 5 * 60 * 1000


def _read_connector_json(path: Path) -> dict:
    with private_file(path) as fd, os.fdopen(os.dup(fd), "rb") as stream:
        raw = stream.read(MAX_FRAME_BYTES + 1)
    if len(raw) > MAX_FRAME_BYTES:
        raise DwsError("INVALID_CONFIG")
    return decode(raw)


def _configured_path(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or not value.isprintable():
        raise DwsError("INVALID_CONFIG")
    return path


def load_connector_config(
    config_path: Path, secrets_path: Path
) -> tuple[DwsClient, dict[str, str]]:
    config = _read_connector_json(config_path)
    values = config.get("values")
    if (
        set(config) != {"mode", "values"}
        or config["mode"] != "review"
        or not isinstance(values, dict)
        or values.keys() - _FIELDS
        or not all(isinstance(value, str) for value in values.values())
        or _read_connector_json(secrets_path)
    ):
        raise DwsError("INVALID_CONFIG")
    values = {key: value.strip() for key, value in values.items()}
    # Keep the connector's private HOME. DWS needs the real HOME for its
    # credential storage even when DWS_CONFIG_DIR points to the right profile.
    home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    raw_config = values.get("dws_config_dir")
    dws_config = _configured_path(raw_config) if raw_config else home / ".dws"
    raw_dws = values.get("dws_path")
    candidates = (
        [_configured_path(raw_dws)]
        if raw_dws
        else [
            home / ".local/bin/dws",
            home / ".dws/bin/dws",
            Path("/opt/homebrew/bin/dws"),
            Path("/usr/local/bin/dws"),
            Path("/usr/bin/dws"),
        ]
    )
    executable = next(
        (path for path in candidates if path.is_file() and os.access(path, os.X_OK)), None
    )
    if executable is None:
        raise DwsError("DWS_UNAVAILABLE")
    env = {**os.environ, "HOME": str(home), "DWS_CONFIG_DIR": str(dws_config)}
    return DwsClient(executable, values.get("profile", ""), env=env), values


def configured_account(profile: str, values: dict[str, str]) -> tuple[Account, list[Binding]]:
    corp, _, user = profile.partition(":")
    if not stable_id(corp) or not stable_id(user) or ":" in user:
        raise DwsError("INVALID_CONFIG")
    account_label = values.get("account_label") or "钉钉 DWS"
    if len(account_label) > 200 or not account_label.isprintable():
        raise DwsError("INVALID_CONFIG")
    account = Account(profile, user, account_label)
    bindings = []
    # A fixed connector upgraded in place retains its seed and original reference.
    peer = values.get("peer_open_id", "")
    conversation = values.get("conversation_id", "")
    if peer or conversation:
        label = values.get("peer_label") or peer[:200]
        if (
            not stable_id(peer)
            or not stable_id(conversation)
            or len(label) > 200
            or not label.isprintable()
        ):
            raise DwsError("INVALID_CONFIG")
        bindings.append(Binding.for_peer(account, peer, conversation, label))
    return account, bindings


async def authorize_account(config_files: tuple[Path, Path]) -> dict:
    client, values = load_connector_config(*config_files)
    await client.version()
    automatic = not client.profile
    if automatic:
        try:
            client.profile = await client.current_profile()
        except DwsError as exc:
            if exc.code != "AUTH_REQUIRED":
                raise
    if client.profile:
        configured_account(client.profile, values)
    await client.login()
    if not client.profile:
        client.profile = await client.current_profile()
    account, _ = configured_account(client.profile, values)
    try:
        await client.auth(account.self_user_id)
    except DwsError as exc:
        if exc.code in ("AUTH_REQUIRED", "UNKNOWN_BINDING"):
            raise DwsError("AUTHORIZATION_ACCOUNT_MISMATCH") from None
        raise
    return {
        "authorized": True,
        "resolved_values": {"profile": account.profile} if automatic else {},
    }


async def connector_control(
    config_files: tuple[Path, Path] | None = None, *, authorize: bool = False
):
    negotiated = False
    login_started = False
    verified: dict[str, Binding] = {}
    directory = None
    while raw := sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1):
        request_id, method, params = read_request(raw)
        response = {"type": "response", "id": request_id}
        try:
            if method == "hello":
                result = hello_result(params, contacts=True, auto_start=True)
                result["capabilities"]["account_login"] = config_files is not None
                negotiated = True
            elif not negotiated:
                raise DwsError("NOT_READY")
            elif authorize:
                if login_started or method != "account.login" or params or config_files is None:
                    raise DwsError("UNSUPPORTED")
                login_started = True
                result = await authorize_account(config_files)
            elif config_files is not None and method == "bindings.list":
                directory = None
                verified.clear()
                if params:
                    raise DwsError("INVALID_ARGUMENT")
                client, values = load_connector_config(*config_files)
                await client.version()
                automatic = not client.profile
                if automatic:
                    if values.get("peer_open_id") or values.get("conversation_id"):
                        raise DwsError("INVALID_CONFIG")
                    client.profile = await client.current_profile()
                account, bindings = configured_account(client.profile, values)
                checked = ContactDirectory(client, account)
                own = await checked.self_open_id()
                for binding in bindings:
                    verified[binding.binding_ref] = await validate_binding(client, binding, own)
                directory = checked
                result = {"bindings": [binding.public() for binding in verified.values()]}
                if automatic:
                    result["resolved_values"] = {"profile": account.profile}
            elif directory is not None and method == "contacts.list":
                if params != {"query": ""}:
                    raise DwsError("INVALID_ARGUMENT")
                result = await directory.list("")
            elif directory is not None and method == "sync.head":
                binding = (
                    verified.get(params.get("binding_ref", ""))
                    if isinstance(params.get("binding_ref"), str)
                    else None
                )
                if binding is None or params.keys() != {"binding_ref"}:
                    raise DwsError("UNKNOWN_BINDING")
                end = now_ms()
                await directory.client.history(binding, end - _HISTORY_WINDOW_MS, end)
                result = {"cursor": 0}
            else:
                raise DwsError("UNSUPPORTED")
            response.update(ok=True, result=result)
        except DwsError as exc:
            code = (
                "CLIENT_UNAVAILABLE"
                if exc.code in ("DWS_UNAVAILABLE", "DWS_VERSION_UNSUPPORTED")
                else exc.code
            )
            response.update(ok=False, error={"code": code, "message": code})
        sys.stdout.buffer.write(wire(response))
        sys.stdout.buffer.flush()


async def run_connector(client: DwsClient, account: Account, bindings: list[Binding], store):
    await client.version()
    await serve_shim(client, bindings, store, receipt_lookup=False, account=account)


def connector_main() -> int:
    parser = argparse.ArgumentParser(description="Ginno managed DingTalk DWS connector")
    modes = parser.add_mutually_exclusive_group(required=True)
    for mode in ("probe", "check", "authorize", "run"):
        modes.add_argument(
            f"--ginno-{mode}", dest="operation", action="store_const", const=mode
        )
    parser.add_argument("--config", type=Path)
    parser.add_argument("--secrets", type=Path)
    parser.add_argument("--data-dir", type=Path)
    args = parser.parse_args()
    paths = (args.config, args.secrets, args.data_dir)
    os.umask(0o077)
    try:
        if args.operation == "probe":
            if any(path is not None for path in paths):
                raise DwsError("INVALID_CONFIG")
            asyncio.run(connector_control())
            return 0
        if not all(path is not None and path.is_absolute() for path in paths):
            raise DwsError("INVALID_CONFIG")
        if args.operation in ("check", "authorize"):
            asyncio.run(
                connector_control(
                    (args.config, args.secrets), authorize=args.operation == "authorize"
                )
            )
            return 0
        client, values = load_connector_config(args.config, args.secrets)
        account, bindings = configured_account(client.profile, values)
        return run_with_ledger(
            args.data_dir / "dws-shim.sqlite3",
            lambda store: run_connector(client, account, bindings, store),
        )
    except (*_STOP_ERRORS, KeyError) as exc:
        print(f"DWS connector stopped ({error_code(exc)})", file=sys.stderr)
        return 1

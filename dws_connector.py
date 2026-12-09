"""Ginno's managed connector entry points for a single DingTalk conversation."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import pwd
import sys
from pathlib import Path

from dws_client import MAX_FRAME_BYTES, Binding, DwsClient, DwsError, decode, stable_id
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

_REQUIRED_FIELDS = {"profile", "peer_open_id", "conversation_id"}
_FIELDS = _REQUIRED_FIELDS | {"account_label", "peer_label", "dws_path", "dws_config_dir"}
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


def load_connector_config(config_path: Path, secrets_path: Path) -> tuple[DwsClient, Binding]:
    config = _read_connector_json(config_path)
    values = config.get("values")
    if (
        set(config) != {"mode", "values"}
        or config["mode"] != "review"
        or not isinstance(values, dict)
        or not _REQUIRED_FIELDS <= values.keys() <= _FIELDS
        or not all(isinstance(value, str) for value in values.values())
        or _read_connector_json(secrets_path)
    ):
        raise DwsError("INVALID_CONFIG")
    values = {key: value.strip() for key, value in values.items()}
    profile = values["profile"]
    corp, _, user = profile.partition(":")
    peer, conversation = values["peer_open_id"], values["conversation_id"]
    if not all(stable_id(value) for value in (corp, user, peer, conversation)) or ":" in user:
        raise DwsError("INVALID_CONFIG")
    account_label = values.get("account_label") or "钉钉 DWS"
    peer_label = values.get("peer_label") or peer[:200]
    if not all(
        len(label) <= 200 and label.isprintable() for label in (account_label, peer_label)
    ):
        raise DwsError("INVALID_CONFIG")
    identity = json.dumps([profile, user, peer, conversation], separators=(",", ":"))
    binding = Binding(
        "dws:" + hashlib.sha256(identity.encode()).hexdigest(),
        profile,
        user,
        peer,
        conversation,
        account_label,
        peer_label,
    )

    # Ginno uses a private HOME for the managed subprocess. DWS can read the
    # operator's existing login through its documented config-dir override.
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
    env = {**os.environ, "DWS_CONFIG_DIR": str(dws_config)}
    return DwsClient(executable, profile, env=env), binding


async def readonly_connector(client: DwsClient | None = None, binding: Binding | None = None):
    negotiated = False
    verified = None
    while raw := sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1):
        request_id, method, params = read_request(raw)
        response = {"type": "response", "id": request_id}
        try:
            if method == "hello":
                result = hello_result(params)
                negotiated = True
            elif not negotiated:
                raise DwsError("NOT_READY")
            elif client is not None and binding is not None and method == "bindings.list":
                verified = None
                if params:
                    raise DwsError("INVALID_ARGUMENT")
                await client.version()
                own = await client.self_open_id(binding.self_user_id)
                verified = await validate_binding(client, binding, own)
                result = {"bindings": [verified.public()]}
            elif client is not None and binding is not None and method == "sync.head":
                if verified is None or params != {"binding_ref": verified.binding_ref}:
                    raise DwsError("UNKNOWN_BINDING")
                end = now_ms()
                await client.history(verified, end - _HISTORY_WINDOW_MS, end)
                result = {"cursor": 0}
            else:
                raise DwsError("UNSUPPORTED")
            response.update(ok=True, result=result)
        except DwsError as exc:
            response.update(ok=False, error={"code": exc.code, "message": exc.code})
        sys.stdout.buffer.write(wire(response))
        sys.stdout.buffer.flush()


async def run_connector(client: DwsClient, binding: Binding, store):
    await client.version()
    await serve_shim(client, [binding], store, receipt_lookup=False, contacts=False)


def connector_main() -> int:
    parser = argparse.ArgumentParser(description="Ginno managed DingTalk DWS connector")
    modes = parser.add_mutually_exclusive_group(required=True)
    for mode in ("probe", "check", "run"):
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
            asyncio.run(readonly_connector())
            return 0
        if not all(path is not None and path.is_absolute() for path in paths):
            raise DwsError("INVALID_CONFIG")
        client, binding = load_connector_config(args.config, args.secrets)
        if args.operation == "check":
            asyncio.run(readonly_connector(client, binding))
            return 0
        return run_with_ledger(
            args.data_dir / "dws-shim.sqlite3",
            lambda store: run_connector(client, binding, store),
        )
    except (*_STOP_ERRORS, KeyError) as exc:
        print(f"DWS connector stopped ({error_code(exc)})", file=sys.stderr)
        return 1

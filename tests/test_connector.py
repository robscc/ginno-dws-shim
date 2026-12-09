"""Exercise the single-file artifact using Ginno's managed launch contract."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from test_dws_shim import (
    BINDING,
    FAKE_DWS,
    ProtocolHost,
    ShimError,
    next_event,
    noop,
    save,
    sent,
)

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = json.loads((ROOT / "ginno-connector.json").read_text(encoding="utf-8"))


@pytest.fixture
def managed(tmp_path):
    source = tmp_path / "plugin"
    source.mkdir()
    entry = source / "entry.py"
    entry.write_bytes((ROOT / MANIFEST["entry"]).read_bytes())
    config_dir = tmp_path / "dws-login"
    config_dir.mkdir()
    trace = config_dir / "invocations.jsonl"
    trace.touch()
    fake = tmp_path / "dws"
    fake.write_text(f"#!{sys.executable}\n{FAKE_DWS}", encoding="utf-8")
    fake.chmod(0o700)
    config = {
        key: BINDING[key]
        for key in ("profile", "peer_open_id", "conversation_id", "account_label", "peer_label")
    }
    config.update(dws_path=str(fake), dws_config_dir=str(config_dir))

    def start(mode, directory, **overrides):
        data = tmp_path / directory / "data"
        data.mkdir(parents=True, exist_ok=True)
        args = ["-I", "-S", "-B", str(entry), f"--ginno-{mode}"]
        if mode != "probe":
            settings, secrets = data.parent / "config.json", data.parent / "secrets.json"
            settings.write_text(json.dumps({"mode": "review", "values": config | overrides}))
            secrets.write_text("{}")
            settings.chmod(0o600)
            secrets.chmod(0o600)
            args += [
                "--config",
                str(settings),
                "--secrets",
                str(secrets),
                "--data-dir",
                str(data),
            ]
        instances = data.parent / "instance.json"
        instance = {"instance_id": "dws", "command": sys.executable, "args": args}
        instances.write_text(json.dumps({"instances": [instance]}))
        env = {"HOME": str(data), "TMPDIR": str(data), "PATH": os.defpath, "LANG": "C.UTF-8"}
        return ProtocolHost(instances, asyncio.Queue(), noop, env=env, cwd=data), data

    return start, trace, config_dir


def test_connector_entry_matches_sources():
    subprocess.run(
        [sys.executable, str(ROOT / "scripts/build_connector.py"), "--check"],
        check=True,
        timeout=10,
    )
    assert MANIFEST["protocol_version"] == MANIFEST["manifest_version"] == 1
    assert not MANIFEST["auto_reply"]


async def test_probe_is_standalone_and_only_accepts_hello(managed):
    start, trace, _ = managed
    pool, data = start("probe", "probe")
    try:
        await pool.start()
        assert pool.capabilities["requires_confirmation"]
        assert not pool.capabilities.get("auto_reply_cursor")
        with pytest.raises(ShimError, match="UNSUPPORTED"):
            await pool.exchange("bindings.list", {})
        assert not trace.read_text()
        assert not list(data.iterdir())
    finally:
        await pool.close()
    assert pool.process.returncode == 0


async def test_managed_check_reads_exact_conversation_without_starting_a_listener(managed):
    start, trace, config_dir = managed
    pool, data = start("check", "check")
    try:
        await pool.start()
        assert not trace.read_text()  # hello works before invoking DWS
        [binding] = await pool.list_bindings()
        ref = binding["binding_ref"]
        assert binding["peer_label"] == BINDING["peer_label"]
        assert await pool.exchange("sync.head", {"binding_ref": ref}) == {"cursor": 0}
        for operation in (
            "sync.open",
            "sync.ack",
            "send.submit",
            "send.lookup",
            "contacts.authorize",
        ):
            with pytest.raises(ShimError, match="UNSUPPORTED"):
                await pool.exchange(operation, {"binding_ref": ref, "approved_cursor": 0})
        assert [json.loads(line) for line in trace.read_text().splitlines()] == [
            ["--version"],
            ["auth", "status"],
            ["contact", "user"],
            ["chat", "+conversation-info"],
            ["chat", "+chat-messages"],
        ]
        assert not list(data.iterdir()) and not sent(config_dir)
    finally:
        await pool.close()
    save(config_dir, "conversation.json", "changed-conversation")
    other, _ = start("check", "wrong-conversation")
    try:
        with pytest.raises(ShimError, match="UNKNOWN_BINDING"):
            await other.list_bindings()
    finally:
        await other.close()


async def test_run_preserves_binding_and_ledger_and_requires_approval(managed):
    start, _, config_dir = managed
    checker, _ = start("check", "check")
    try:
        [expected] = await checker.list_bindings()
    finally:
        await checker.close()
    pool, data = start("run", "run")
    try:
        [binding] = await pool.list_bindings()
        assert binding == expected
        params = {"binding_ref": binding["binding_ref"]}
        cursor = (await pool.exchange("sync.head", params))["cursor"]
        assert await pool.exchange("sync.open", {**params, "after": cursor}) == {"head": cursor}
        assert (await next_event(pool.events, "sync.ready"))["data"] == {"through": cursor}
        draft = {
            **params,
            "send_key": "not-approved",
            "text": "测试偏好",
            "auto_reply_cursor": cursor,
        }
        rejected = await pool.exchange("send.submit", draft)
        assert rejected["reason_code"] == "CONFIRMATION_REQUIRED"
        assert not sent(config_dir)
        assert (data / "dws-shim.sqlite3").is_file()
    finally:
        await pool.close()
    restarted, _ = start("run", "run")
    try:
        assert await restarted.list_bindings() == [expected]
        assert not sent(config_dir)
    finally:
        await restarted.close()


async def test_ginno_installs_and_activates_the_managed_connector(
    managed, tmp_path, monkeypatch
):
    git_module = pytest.importorskip("ginno_runtime.delegated_chat.connector_git")
    host_module = pytest.importorskip("ginno_runtime.delegated_chat.connectors")
    contract = pytest.importorskip("ginno_runtime.delegated_chat.connector_contract")
    start, trace, config_dir = managed
    _, data = start("check", "settings")
    settings = json.loads((data.parent / "config.json").read_text())
    repo = tmp_path / "git-source"
    files = ("ginno-connector.json", MANIFEST["entry"])
    for relative in files:
        destination = repo / relative
        destination.parent.mkdir(exist_ok=True, parents=True)
        destination.write_bytes((ROOT / relative).read_bytes())
    subprocess.run(["git", "init", "--quiet", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "--", *files], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "--quiet",
            "-m",
            "Managed DWS fixture",
        ],
        check=True,
    )
    real_git = git_module._git

    async def local_git(cwd, *args, **kwargs):
        if args[0] == "clone":
            # Use a fixture transport while keeping the production blob reader and protocol checks.
            proc = await asyncio.create_subprocess_exec(
                "git",
                "clone",
                "--quiet",
                "--bare",
                "--no-local",
                "--depth=1",
                "--",
                str(repo),
                str(cwd / "repository.git"),
            )
            assert await proc.wait() == 0
            return b""
        return await real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(git_module, "_git", local_git)
    ginno_home = tmp_path / "ginno"
    ginno_home.mkdir()
    pool = host_module.ShimPool(ginno_home / "delegated-chat-shims.json", noop, noop)

    async def ensure_pool():
        await pool.start()
        return pool

    manager = host_module.ConnectorManager(
        ginno_home / "delegated-connectors", lambda: pool, ensure_pool
    )
    try:
        job = manager.install("https://github.com/robscc/ginno-dws-shim.git")
        async with asyncio.timeout(10):
            while (job := manager.job(job.id)).state == "running":
                await asyncio.sleep(0.02)
        assert job.stages == dict.fromkeys(("clone", "manifest", "protocol"), "passed"), job
        assert job.plugin_id == MANIFEST["id"] and not trace.read_text()
        config = contract.ConnectorConfig(revision=0, **settings)
        result = await manager.test(job.plugin_id, config)
        assert result.ok and result.stages == {
            "account_binding": "passed",
            "history_read": "passed",
        }
        view = await manager.save(job.plugin_id, config)
        assert view.status == "online" and view.revision == 1
        [binding] = await pool.list_bindings()
        assert binding["instance_id"] == view.instance_id
        assert not pool.contact_sources() and not sent(config_dir)
    finally:
        await manager.close()
        await pool.close()

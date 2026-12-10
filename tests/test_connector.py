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
    # Profile metadata can be read with either HOME, but DWS may resolve
    # its login credentials relative to the system user's home directory.
    home_check = """import json
import os
import pwd
import sys
from pathlib import Path

if sys.argv[3:5] == ['auth', 'status'] and os.environ['HOME'] != pwd.getpwuid(os.getuid()).pw_dir:
    print('{"authenticated": false}')
    sys.exit(0)
if sys.argv[1:] in (['auth', 'login', '--format', 'json'],
                    ['--profile', 'org:self-user', 'auth', 'login', '--format', 'json']):
    root = Path(os.environ['DWS_CONFIG_DIR'])
    (root / 'login-invocations.json').write_text(json.dumps(sys.argv[1:]))
    (root / 'profiles.json').unlink(missing_ok=True)
    (root / 'auth.json').unlink(missing_ok=True)
    print('{"success": true}')
    sys.exit(0)
"""
    fake.write_text(f"#!{sys.executable}\n{home_check}{FAKE_DWS}", encoding="utf-8")
    fake.chmod(0o700)
    config = {
        key: BINDING[key]
        for key in ("profile", "peer_open_id", "conversation_id", "account_label", "peer_label")
    }
    config.update(dws_path=str(fake), dws_config_dir=str(config_dir))

    def start(mode, directory, *, seeded=False, **overrides):
        data = tmp_path / directory / "data"
        data.mkdir(parents=True, exist_ok=True)
        args = ["-I", "-S", "-B", str(entry), f"--ginno-{mode}"]
        if mode != "probe":
            settings, secrets = data.parent / "config.json", data.parent / "secrets.json"
            values = (
                config
                if seeded
                else {
                    key: value
                    for key, value in config.items()
                    if key not in ("peer_open_id", "conversation_id", "peer_label")
                }
            )
            settings.write_text(json.dumps({"mode": "review", "values": values | overrides}))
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
    assert not MANIFEST["auto_reply"] and MANIFEST["contact_discovery"]
    assert not any(field.get("required", True) for field in MANIFEST["fields"])
    assert [field["id"] for field in MANIFEST["fields"] if field.get("auto_fill")] == [
        "profile"
    ]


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
    pool, data = start("check", "check", seeded=True)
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
    other, _ = start("check", "wrong-conversation", seeded=True)
    try:
        with pytest.raises(ShimError, match="UNKNOWN_BINDING"):
            await other.list_bindings()
    finally:
        await other.close()


async def test_run_preserves_binding_and_ledger_and_requires_approval(managed):
    start, _, config_dir = managed
    checker, _ = start("check", "check", seeded=True)
    try:
        [expected] = await checker.list_bindings()
        assert expected["capabilities"].pop("account_login") is True
        with pytest.raises(ShimError, match="UNSUPPORTED"):
            await checker.exchange("account.login", {})
    finally:
        await checker.close()
    pool, data = start("run", "run", seeded=True)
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
    restarted, _ = start("run", "run", seeded=True)
    try:
        assert await restarted.list_bindings() == [expected]
        assert not sent(config_dir)
    finally:
        await restarted.close()


@pytest.mark.parametrize("login_required", [False, True])
async def test_ginno_installs_and_activates_the_managed_connector(
    managed, tmp_path, monkeypatch, login_required
):
    git_module = pytest.importorskip("ginno_runtime.delegated_chat.connector_git")
    host_module = pytest.importorskip("ginno_runtime.delegated_chat.connectors")
    contract = pytest.importorskip("ginno_runtime.delegated_chat.connector_contract")
    coordinator = pytest.importorskip("ginno_runtime.delegated_chat.coordinator")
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

    class Driver:
        async def run(self, _context, refresh, _emit):
            current = await refresh()
            return {
                "action": "reply",
                "text": "模拟首句",
                "evidence": [],
                "covered_ids": [],
                "covered_revision": current["revision"],
            }

    pool = host_module.ShimPool(
        ginno_home / "delegated-chat-shims.json",
        lambda *args: service.on_shim_event(*args),
        lambda *args: service.on_shim_disconnect(*args),
    )
    service = coordinator.DelegatedChatService(
        ginno_home / "host.sqlite3", pool, Driver(), quiet_seconds=0
    )

    async def ensure_pool():
        await service.start()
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
        settings["values"].pop("profile")
        config = contract.ConnectorConfig(revision=0, **settings)
        if login_required:
            save(config_dir, "profiles.json", {"profiles": []})
            save(config_dir, "auth.json", False)
        result = await manager.test(job.plugin_id, config)
        if login_required:
            assert result.error == "LOCAL_LOGIN_REQUIRED"
            assert not (config_dir / "login-invocations.json").exists()
            authorization = await manager.authorize(job.plugin_id, config)
            assert authorization.resolved_values == {"profile": BINDING["profile"]}
            assert json.loads((config_dir / "login-invocations.json").read_text()) == [
                "auth",
                "login",
                "--format",
                "json",
            ]
            [before_save] = await manager.list()
            assert before_save.revision == 0 and before_save.status == "unconfigured"
            config = config.model_copy(
                update={"values": config.values | authorization.resolved_values}
            )
            result = authorization.connection
        assert result.ok and result.stages == {
            "account_binding": "passed",
            "history_read": "passed",
        }
        view = await manager.save(job.plugin_id, config)
        assert view.status == "online" and view.revision == 1
        generation = view.instance_id.rsplit(":", 1)[1]
        saved_file = manager.root / job.plugin_id / generation / "config.json"
        assert json.loads(saved_file.read_text())["values"]["profile"] == BINDING["profile"]
        assert sum(
            json.loads(line) == ["profile", "list"] for line in trace.read_text().splitlines()
        ) == (3 if login_required else 2)
        # Later calls still pass the saved profile explicitly when the default changes.
        save(config_dir, "profiles.json", {"profiles": []})
        assert await pool.list_bindings() == []
        assert pool.contact_sources() == [view.instance_id]
        assert (
            view.values["profile"] == BINDING["profile"] and "peer_open_id" not in view.values
        )
        save(
            config_dir,
            "direct-chats.json",
            {"open-second": {"openConversationId": "direct-second", "singleChat": True}},
        )
        save(
            config_dir,
            "directory.json",
            {
                "同事": [
                    {"openDingTalkId": "open-peer", "userId": "1001", "name": "同事甲"},
                    {"openDingTalkId": "open-second", "userId": "1002", "name": "同事乙"},
                ]
            },
        )
        contacts = await pool.discover_contacts("同事")
        bindings = [
            await pool.bind_contact(view.instance_id, row["contact_ref"]) for row in contacts
        ]
        owner = {"project_slug": "default", "session_id": "owner-fixture"}
        requests = [
            dict(
                owner,
                request_id=f"create-{index}",
                instance_id=view.instance_id,
                binding_ref=binding["binding_ref"],
                goal="联调",
                scope="仅测试",
            )
            for index, binding in enumerate(bindings)
        ]
        mandates = await asyncio.gather(*(service.create(**request) for request in requests))
        assert {mandate["peer_label"] for mandate in mandates} == {"同事甲", "同事乙"}
        async with asyncio.timeout(8):
            while True:
                snapshots = [await service.get(mandate["id"], **owner) for mandate in mandates]
                if all(snapshot["phase"] == "ready" for snapshot in snapshots):
                    break
                await asyncio.sleep(0.02)
        with pytest.raises(
            coordinator.DelegatedChatConflict, match="binding already has an active mandate"
        ):
            await service.create(**(requests[0] | {"request_id": "duplicate-for-one-chat"}))
        assert not sent(config_dir)
    finally:
        await manager.close()
        await service.close()


async def test_account_selects_two_chats_with_independent_cursors_and_sends(managed):
    start, _, config_dir = managed
    pool, _ = start("run", "multiple")
    chat_rows = [
        ("open-peer", "direct-chat", "sub-1", "同事甲", "1001"),
        ("open-second", "direct-second", "sub-open-second", "同事乙", "1002"),
    ]
    contacts = [
        {"openDingTalkId": peer, "userId": user, "name": label}
        for peer, _, _, label, user in chat_rows
    ]
    save(
        config_dir,
        "directory.json",
        {"同事": contacts, "同事甲": contacts[:1], "同事乙": contacts[1:]},
    )
    save(
        config_dir,
        "direct-chats.json",
        {"open-second": {"openConversationId": "direct-second", "singleChat": True}},
    )
    save(
        config_dir,
        "recent.json",
        {
            "complete": True,
            "conversations": [
                {"type": "direct", "conversationId": "direct-chat", "name": "同事甲"},
                {"type": "group", "conversationId": "not-direct", "name": "测试群"},
            ],
        },
    )
    try:
        assert await pool.list_bindings() == []
        [recent] = (await pool.exchange("contacts.list", {"query": ""}))["contacts"]
        candidates = (await pool.exchange("contacts.list", {"query": "同事"}))["contacts"]
        first, second, duplicate = await asyncio.gather(
            *(
                pool.exchange(
                    "contacts.bind",
                    {
                        "contact_ref": contact["contact_ref"],
                    },
                )
                for contact in (recent, candidates[1], candidates[0])
            )
        )
        assert first == duplicate
        refs = [item["binding"]["binding_ref"] for item in (first, second)]
        assert len(set(refs)) == 2
        for ref in refs:
            assert await pool.exchange("sync.head", {"binding_ref": ref}) == {"cursor": 0}
            assert await pool.exchange("sync.open", {"binding_ref": ref, "after": 0}) == {
                "head": 0
            }
            assert (await next_event(pool.events, "sync.ready"))["binding_ref"] == ref
        assert not sent(config_dir)
        details = {}
        for (peer, conversation, sub_id, label, _user), ref in zip(chat_rows, refs):
            message_id = "from-" + peer
            details[message_id] = {
                "messageId": message_id,
                "conversationId": conversation,
                "senderId": peer,
                "text": label,
                "messageType": "text",
            }
        save(config_dir, "details.json", details)
        for peer, conversation, sub_id, label, _ in chat_rows:
            frame = {
                "type": "user_im_message_receive_o2o",
                "subscribe_id": sub_id,
                "conversation_id": conversation,
                "sender_open_dingtalk_id": peer,
                "message_id": "from-" + peer,
                "content": label,
            }
            path = "events.jsonl" if peer == "open-peer" else f"events-{peer}.jsonl"
            (config_dir / path).write_text(json.dumps(frame) + "\n")
        frames = [await next_event(pool.events, "message") for _ in refs]
        assert {
            (frame["binding_ref"], frame["cursor"], frame["data"]["text"]) for frame in frames
        } == {(ref, 1, row[3]) for ref, row in zip(refs, chat_rows)}
        for ref, row in zip(refs, chat_rows):
            params = {
                "binding_ref": ref,
                "send_key": "reply-" + row[0],
                "text": "回复" + row[3],
            }
            assert (await pool.exchange("send.submit", params))[
                "reason_code"
            ] == "CONFIRMATION_REQUIRED"
            assert await pool.exchange("sync.ack", {"binding_ref": ref, "cursor": 1}) == {
                "acked": 1
            }
            result = await pool.exchange("send.submit", {**params, "approved_cursor": 1})
            assert result["state"] == "accepted"
            assert (await next_event(pool.events, "send.receipt"))["binding_ref"] == ref
        assert [
            json.loads(line)
            for line in (config_dir / "delivery-targets.jsonl").read_text().splitlines()
        ] == [
            ["reply-open-peer", "open-peer"],
            ["reply-open-second", "open-second"],
        ]
    finally:
        await pool.close()
    restarted, _ = start("run", "multiple")
    try:
        assert {row["binding_ref"] for row in await restarted.list_bindings()} == set(refs)
        assert len(sent(config_dir)) == 2
    finally:
        await restarted.close()


@pytest.mark.parametrize(
    "selection,expected",
    [
        ("unique", None),
        ("current_organization", None),
        ("no_login", "AUTH_REQUIRED"),
        ("ambiguous", "ACCOUNT_SELECTION_REQUIRED"),
    ],
)
async def test_managed_check_can_use_the_cli_default(managed, selection, expected):
    start, trace, config_dir = managed
    chosen = {
        "profile": "org:self-user",
        "corpId": "org",
        "userId": "self-user",
        "isCurrent": True,
        "isOrgCurrent": True,
    }
    other = {"profile": "other:user", "corpId": "other", "userId": "user", "isOrgCurrent": True}
    profiles = {
        "unique": {"profiles": [chosen]},
        "current_organization": {
            "currentProfile": chosen["profile"],
            "profiles": [other, chosen],
        },
        "no_login": {"profiles": []},
        "ambiguous": {"profiles": [chosen, other]},
    }
    save(config_dir, "profiles.json", profiles[selection])
    pool, data = start("check", "auto", profile="")
    try:
        await pool.start()
        if expected:
            with pytest.raises(ShimError, match=expected):
                await pool.exchange("bindings.list", {})
            assert [json.loads(line) for line in trace.read_text().splitlines()] == [
                ["--version"],
                ["profile", "list"],
            ]
        else:
            assert await pool.exchange("bindings.list", {}) == {
                "bindings": [],
                "resolved_values": {"profile": chosen["profile"]},
            }
            assert await pool.exchange("contacts.list", {"query": ""}) == {"contacts": []}
        assert not list(data.iterdir()) and not sent(config_dir)
    finally:
        await pool.close()


async def test_managed_full_auto_requires_current_cursor_and_projects_own_calendar(managed):
    start, _, config_dir = managed
    pool, _ = start("run", "full-auto", seeded=True)
    try:
        [binding] = await pool.list_bindings()
        assert binding["capabilities"]["auto_start_cursor"] and binding["capabilities"]["calendar_read"]
        params = {"binding_ref": binding["binding_ref"]}
        window = {**params, "start": "2026-12-11T17:00:00+08:00", "end": "2026-12-11T17:30:00+08:00"}
        assert await pool.exchange("calendar.self_busy", window) == {"availability": "free"}
        save(config_dir, "calendar.json", {"complete": False, "busy": [], "count": 0, "free": True})
        with pytest.raises(ShimError, match="UNVERIFIED_DWS_RESPONSE"):
            await pool.exchange("calendar.self_busy", window)
        cursor = (await pool.exchange("sync.head", params))["cursor"]
        await pool.exchange("sync.open", {**params, "after": cursor})
        await next_event(pool.events, "sync.ready")
        draft = {**params, "send_key": "auto-opening", "text": "自动拟写的首句"}
        rejected = await pool.exchange("send.submit", {**draft, "send_key": "stale", "auto_start_cursor": cursor + 1})
        assert rejected["reason_code"] == "STALE_DRAFT"
        assert sent(config_dir) == []
        receipt = await next_event(pool.events, "send.receipt")
        cursor = receipt["cursor"]
        await pool.exchange("sync.ack", {**params, "cursor": cursor})
        with pytest.raises(ShimError, match="CONFIRMATION_REQUIRED"):
            await pool.exchange("send.submit", {**draft, "approved_cursor": cursor, "auto_start_cursor": cursor})
        result = await pool.exchange("send.submit", {**draft, "auto_start_cursor": cursor})
        assert result["state"] == "accepted"
        assert sent(config_dir) == [[draft["send_key"], draft["text"]]]
    finally:
        await pool.close()

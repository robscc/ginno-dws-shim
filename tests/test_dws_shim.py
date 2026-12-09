"""Exercise the DWS adapter through its stdio protocol and optional Ginno host."""

import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from uuid import uuid4

import pytest

SHIM = Path(__file__).resolve().parents[1] / "dws_shim.py"
EVENT = "user_im_message_receive_o2o"
BINDING = {
    "binding_ref": "dws:binding-01",
    "profile": "org:self-user",
    "self_user_id": "self-user",
    "self_open_id": "open-self",
    "peer_open_id": "open-peer",
    "conversation_id": "direct-chat",
    "account_label": "钉钉测试账号",
    "peer_label": "测试联系人",
}
FAKE_DWS = r"""
import json
import os
import select
import sys
import time
from pathlib import Path

root = Path(os.environ.get('GINNO_TEST_DWS_DIR') or os.environ['DWS_CONFIG_DIR'])
args = sys.argv[1:]
trace = root/'invocations.jsonl'
if trace.is_file():
    with trace.open('a') as log:
        log.write(json.dumps(args[:2] if args == ['--version'] or args[:2] == ['profile', 'list'] else args[2:4])+'\n')

def out(data):
    print(json.dumps(data, ensure_ascii=False), flush=True)

def load(name, default):
    path = root/name
    return json.loads(path.read_text()) if path.exists() else default

def arg(name):
    return args[args.index(name)+1]

if args == ['--version']:
    print('dws version v1.0.69 (fixture)')
    sys.exit(0)
if args == ['profile', 'list', '--format', 'json']:
    out(load('profiles.json', {'success': True, 'currentProfile': 'org:self-user', 'profiles': [
        {'profile': 'org:self-user', 'corpId': 'org', 'userId': 'self-user', 'isCurrent': True, 'isOrgCurrent': True},
    ]}))
    sys.exit(0)
assert args[:2] == ['--profile', 'org:self-user'], args
args = args[2:]
method = tuple(args[:2])
if method == ('auth', 'status'):
    assert '--readonly' in args
    out({'authenticated':load('auth.json', True),'corp_id':'org','user_id':'self-user'})
elif method == ('auth', 'login'):
    assert '--yes' not in args and '--recommend' not in args and '--no-browser' not in args
    (root/'reauthorized').touch()
    (root/'recent-error.json').unlink(missing_ok=True)
    out({'success':True})
elif method == ('calendar', '+my-free'):
    assert arg('--start') < arg('--end') and '--yes' not in args
    out({'result':load('calendar.json', {'complete':True,'busy':[],'count':0,'free':True})})
elif method == ('contact', 'user'):
    if args[2] == 'search':
        query = next(value.removeprefix('--query=') for value in args if value.startswith('--query='))
        out({'success':True,'result':load('directory.json', {}).get(query, [])})
    else:
        assert args[2] == 'get-self'
        with (root/'identity-checks').open('a') as log:
            log.write('get-self\n')
        if error := load('identity-error.json', None):
            out({'error':error})
            sys.exit(1)
        out({'success':True,'result':[{'orgEmployeeModel':{'userId':'self-user','corpId':'org','openDingTalkId':'open-self'}}]})
elif method == ('chat', '+recent-conversations'):
    assert '.' not in arg('--start') and '.' not in arg('--end') and arg('--start') < arg('--end')
    if error := load('recent-error.json', None):
        with (root/'recent-attempts').open('a') as log:
            log.write('recent\n')
        out({'ok':False,'outcome':'failed','error':error})
        sys.exit(5)
    out({'ok':True,'data':load('recent.json', {'complete':True,'conversations':[]})})
elif method == ('chat', '+conversation-info'):
    peer = arg('--open-dingtalk-id')
    if error := load('conversation-errors.json', {}).get(peer):
        out({'error':error})
        sys.exit(1)
    result = {'openConversationId':load('conversation.json','direct-chat'),'singleChat':True} if peer == 'open-peer' else load('direct-chats.json', {})[peer]
    out({'success':True,'result':{'conversationInfo':result}})
elif method == ('event', 'consume'):
    peer = arg('--open-dingtalk-id')
    assert args[2] == 'user_im_message_receive_o2o'
    assert peer == 'open-peer' or peer in load('direct-chats.json', {})
    assert '--flatten' in args and arg('--format') == 'ndjson'
    stream = root/('events.jsonl' if peer == 'open-peer' else f'events-{peer}.jsonl')
    sub_id = 'sub-1' if peer == 'open-peer' else f'sub-{peer}'
    print(f'[event] ready event_key=user_im_message_receive_o2o bus_pid=314 subscribe_id={sub_id}',file=sys.stderr,flush=True)
    print('[event] transport {"state":"idle","source":"inferred","observed":true,"reconnect_count":0}',file=sys.stderr,flush=True)
    position = 0
    while True:
        if select.select([sys.stdin],[],[],0.025)[0] and not sys.stdin.buffer.read(1):
            sys.exit(0)
        if (root/'reconnect').is_file():
            (root/'reconnect').unlink()
            print('[event] transport {"state":"reconnecting","source":"inferred","observed":true,"reconnect_count":1}',file=sys.stderr,flush=True)
        if stream.is_file():
            lines = stream.read_text().splitlines()[position:]
            for line in lines:
                if line:
                    out(json.loads(line))
            position += len(lines)
elif method == ('chat', '+messages-mget'):
    wanted = arg('--msg-ids')
    rows = load('details.json',{})
    out({'contractVersion':'im.message-list.v1','messagesComplete':wanted in rows,
         'messages':[rows[wanted]] if wanted in rows else [],'notFoundCount':0 if wanted in rows else 1})
elif method == ('chat', '+chat-messages'):
    peer = arg('--open-dingtalk-id')
    assert peer == 'open-peer' or peer in load('direct-chats.json', {})
    assert '--page-all' in args and arg('--order') == 'asc' and arg('--start') < arg('--end')
    history = 'history.json' if peer == 'open-peer' else f'history-{peer}.json'
    out({'contractVersion':'im.message-list.v1','complete':True,'paginationKnown':True,
         'hasMore':False,'failures':[],'messages':load(history,[])})
elif method == ('chat', '+messages-send'):
    peer = arg('--open-dingtalk-id')
    assert arg('--as') == 'user' and (peer == 'open-peer' or peer in load('direct-chats.json', {}))
    assert arg('--msg-type') == 'text' and arg('--text') == '-' and '--body-stdin' in args
    text = sys.stdin.buffer.read().decode()
    key = arg('--idempotency-key')
    if '--dry-run' in args:
        assert '--yes' not in args
        out({'executed':False,'actions':[{'tool':'send_personal_message','identity':'user','arguments':{'receiverOpenDingTalkId':peer,'uuid':key,
             'msgType':'text','content':json.dumps({'content':text.strip()})}}]})
    else:
        assert '--yes' in args
        with (root/'sent.jsonl').open('a') as file:
            file.write(json.dumps([key,text])+'\n')
        with (root/'delivery-targets.jsonl').open('a') as file:
            file.write(json.dumps([key, peer])+'\n')
        mode = load('send-mode.json','accepted')
        if mode == 'lost':
            sys.exit(2)
        if mode == 'early_echo':
            time.sleep(1)
        conversation = ('direct-chat' if peer == 'open-peer'
                        else load('direct-chats.json', {})[peer]['openConversationId'])
        ref = {'openMessageId':'message-'+key, 'openConversationId':conversation}
        receipt = {'contractVersion':'im.message-send-receipt.v1','openTaskId':'task-'+key,
                   'readyForMessageActions':mode == 'accepted'}
        if mode == 'accepted':
            receipt['messageRef'] = ref
        out({'data':{'sendReceipt':receipt}})
elif method == ('chat', '+messages-query-send-status'):
    task = arg('--open-task-id')
    ref = {'openMessageId':task.replace('task-','message-'),
           'openConversationId':load('status-conversation.json','direct-chat')}
    out({'contractVersion':'im.message-send-status.v1','openTaskId':task,
         'success':True,'readyForMessageActions':True,'messageRef':ref,
         'result':dict(ref, sendStatus=load('status.json','PROCESSING'),
                       openConversationId=load('inner-status-conversation.json',ref['openConversationId']))})
else:
    raise AssertionError(args)
"""


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    monkeypatch.setenv("GINNO_TEST_DWS_DIR", str(tmp_path))
    fake = tmp_path / "dws"
    fake.write_text(f"#!{sys.executable}\n{FAKE_DWS}", encoding="utf-8")
    fake.chmod(0o700)
    settings = tmp_path / "bindings.json"
    settings.write_text(
        json.dumps({"bindings": [BINDING], "receipt_lookup_verified": True}), encoding="utf-8"
    )
    settings.chmod(0o600)
    database = tmp_path / "shim.sqlite3"
    instances = tmp_path / "instances.json"
    instances.write_text(
        json.dumps(
            {
                "instances": [
                    {
                        "instance_id": "dws",
                        "command": sys.executable,
                        "args": [
                            str(SHIM),
                            "--dws",
                            str(fake),
                            "--config",
                            str(settings),
                            "--db",
                            str(database),
                        ],
                    }
                ]
            }
        )
    )
    return tmp_path, database, instances


def save(root, filename, value):
    temp = root / (filename + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    temp.replace(root / filename)


def messages(root, rows, *, untyped=False, extra_detail=None):
    detail = {}
    frames = []
    for identifier, text, overrides in rows:
        value = dict(
            type=EVENT,
            subscribe_id="sub-1",
            conversation_id="direct-chat",
            sender_open_dingtalk_id="open-peer",
            message_id=identifier,
            event_id="event-" + identifier,
            content=text,
        )
        value.update(overrides)
        detail[identifier] = dict(
            messageId=identifier,
            conversationId=value["conversation_id"],
            senderId=value["sender_open_dingtalk_id"],
            text=text,
        )
        if not untyped:
            detail[identifier]["messageType"] = "text"
        detail[identifier].update((extra_detail or {}).get(identifier, {}))
        frames.append(value)
    save(root, "details.json", detail)
    target = root / "events.tmp"
    target.write_text(
        "".join(json.dumps(frame, ensure_ascii=False) + "\n" for frame in frames),
        encoding="utf-8",
    )
    target.replace(root / "events.jsonl")


async def noop(*_):
    pass


class ShimError(Exception):
    pass


class ProtocolHost:
    """Run the wire tests without importing the Ginno runtime."""

    def __init__(self, config, events, offline, *, env=None, cwd=None):
        [self.instance] = json.loads(config.read_text())["instances"]
        self.env = env
        self.cwd = cwd
        self.events = events
        self.offline = offline
        self.process = None
        self.reader = None
        self.pending = {}
        self.connect_lock = asyncio.Lock()
        self.closing = False

    async def start(self):
        async with self.connect_lock:
            if self.reader and not self.reader.done():
                return
            if self.process:
                await asyncio.wait_for(self.process.wait(), 6)
            self.process = await asyncio.create_subprocess_exec(
                self.instance["command"],
                *self.instance["args"],
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                env=self.env,
                cwd=self.cwd,
                limit=256 * 1024,
            )
            self.reader = asyncio.create_task(self.read())
            hello = await self.exchange("hello", {"versions": [1]})
            assert hello["version"] == 1
            self.capabilities = hello["capabilities"]

    async def read(self):
        try:
            while line := await self.process.stdout.readline():
                frame = json.loads(line)
                if frame["type"] == "response":
                    if pending := self.pending.get(frame["id"]):
                        pending.set_result(frame)
                else:
                    assert frame["type"] == "event"
                    self.events.put_nowait(frame)
        finally:
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(ShimError("DISCONNECTED"))
            if not self.closing:
                await self.offline(self.instance["instance_id"])

    async def exchange(self, method, params):
        identifier = uuid4().hex
        frame = {"type": "request", "id": identifier, "method": method, "params": params}
        future = self.pending[identifier] = asyncio.get_running_loop().create_future()
        try:
            self.process.stdin.write((json.dumps(frame, ensure_ascii=False) + "\n").encode())
            await self.process.stdin.drain()
            response = await asyncio.wait_for(future, 10)
        finally:
            self.pending.pop(identifier, None)
        if not response["ok"]:
            raise ShimError(response["error"]["code"])
        return response["result"]

    async def request(self, instance, method, params):
        assert instance == self.instance["instance_id"]
        await self.start()
        return await self.exchange(method, params)

    async def list_bindings(self):
        instance = self.instance["instance_id"]
        result = await self.request(instance, "bindings.list", {})
        return [
            dict(binding, instance_id=instance, capabilities=self.capabilities)
            for binding in result["bindings"]
        ]

    async def close(self):
        self.closing = True
        if not self.process:
            return
        self.process.stdin.close()
        try:
            await asyncio.wait_for(self.process.wait(), 5)
        except TimeoutError:
            self.process.kill()
            await self.process.wait()
        await self.reader


def host(instances, events, offline=None):
    return ProtocolHost(instances, events, noop if offline is None else offline)


async def call(pool, method, **params):
    return await pool.request("dws", method, {"binding_ref": BINDING["binding_ref"], **params})


async def next_event(events, name=None):
    frame = await asyncio.wait_for(events.get(), 6)
    if name:
        assert frame["name"] == name
    return frame


def sent(root):
    path = root / "sent.jsonl"
    return (
        [json.loads(line) for line in path.read_text().splitlines()] if path.is_file() else []
    )


async def open_fresh(pool, events):
    cursor = (await call(pool, "sync.head"))["cursor"]
    assert await call(pool, "sync.open", after=cursor) == {"head": cursor}
    assert (await next_event(events, "sync.ready"))["data"] == {"through": cursor}
    return cursor


async def test_two_runtime_homes_use_independent_default_ledgers(fixture, monkeypatch):
    root, explicit_database, instances = fixture
    config = json.loads(instances.read_text())
    args = config["instances"][0]["args"]
    assert args[-2:] == ["--db", str(explicit_database)]
    del args[-2:]
    instances.write_text(json.dumps(config), encoding="utf-8")
    first_home = root / "desktop"
    second_home = root / "preflight"
    first = host(instances, asyncio.Queue())
    second = host(instances, asyncio.Queue())
    try:
        monkeypatch.setenv("GINNO_HOME", str(first_home))
        await first.start()
        monkeypatch.setenv("GINNO_HOME", str(second_home))
        await second.start()
        [first_binding] = await first.list_bindings()
        [second_binding] = await second.list_bindings()
        assert first_binding == second_binding
        [first_db] = first_home.glob("delegated-shims/*/dws-shim.sqlite3")
        [second_db] = second_home.glob("delegated-shims/*/dws-shim.sqlite3")
        assert first_db.relative_to(first_home) == second_db.relative_to(second_home)
        assert not explicit_database.exists()
    finally:
        await second.close()
        await first.close()
    monkeypatch.setenv("GINNO_HOME", str(first_home))
    restarted = host(instances, asyncio.Queue())
    try:
        await restarted.start()
        assert list(first_home.glob("delegated-shims/*/dws-shim.sqlite3")) == [first_db]
        assert not sent(root)
    finally:
        await restarted.close()


async def test_live_identity_filters_distinct_messages_and_replay(fixture):
    root, database, instances = fixture
    frames = asyncio.Queue()
    pool = host(instances, frames)
    try:
        await pool.start()
        [binding] = await pool.list_bindings()
        assert set(binding) == {
            "instance_id",
            "binding_ref",
            "account_label",
            "peer_label",
            "capabilities",
        }
        assert binding["capabilities"] == dict(
            typing=False,
            replay=False,
            self_events=False,
            send_idempotency=False,
            send_lookup=True,
            requires_confirmation=True,
            contact_discovery=True,
            contact_authorization=True,
        )
        assert await open_fresh(pool, frames) == 0
        text = "  两条同文消息\n保留空格  "
        messages(
            root,
            [
                ("noise-sub", "ignore", {"subscribe_id": "other"}),
                ("noise-conv", "ignore", {"conversation_id": "another-chat"}),
                ("noise-sender", "ignore", {"sender_open_dingtalk_id": "open-other"}),
                ("first", text, {}),
                ("first", text, {"event_id": "duplicate-delivery"}),
                ("second", text, {}),
                ("third", "更正", {}),
            ],
        )
        events = [await next_event(frames, "message") for _ in range(3)]
        assert [f["cursor"] for f in events] == [1, 2, 3]
        assert [f["event_id"] for f in events] == [
            "dws:msg:first",
            "dws:msg:second",
            "dws:msg:third",
        ]
        assert [f["data"]["text"] for f in events] == [text, text, "更正"]
        assert await call(pool, "sync.ack", cursor=3) == {"acked": 3}
        assert await call(pool, "sync.open", after=1) == {"head": 3}
        assert [await next_event(frames), await next_event(frames)] == events[1:]
        assert (await next_event(frames, "sync.ready"))["data"] == {"through": 3}
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT acked FROM dws_bindings").fetchone() == (3,)
            assert db.execute(
                "SELECT source_event FROM dws_events WHERE cursor=1"
            ).fetchone() == ("event-first",)
        assert not sent(root)
    finally:
        await pool.close()


async def test_confirmed_exact_text_once_and_read_only_late_receipt(fixture):
    root, _, instances = fixture
    frames = asyncio.Queue()
    pool = host(instances, frames)
    try:
        await pool.start()
        await open_fresh(pool, frames)
        text = "@proof.txt\n下一行"
        assert (await call(pool, "send.submit", send_key="unconfirmed", text=text))[
            "reason_code"
        ] == "CONFIRMATION_REQUIRED"
        assert not sent(root)
        # Incompatible CLI normalization must fail before the write subprocess starts.
        result = await call(
            pool,
            "send.submit",
            send_key="whitespace",
            text="  " + text + "\n",
            approved_cursor=0,
        )
        assert result == {"state": "failed_before_accept", "reason_code": "TEXT_CHANGED"}
        error_receipt = await next_event(frames, "send.receipt")
        cursor = error_receipt["cursor"]
        await call(pool, "sync.ack", cursor=cursor)
        save(root, "send-mode.json", "task")
        params = dict(send_key="approved", text=text, approved_cursor=cursor)
        one, two = await asyncio.gather(
            *(call(pool, "send.submit", **params) for _ in range(2))
        )
        assert one == two == {"state": "unknown"}
        assert sent(root) == [["approved", text]]
        assert await call(pool, "send.lookup", send_key="approved") == {"state": "unknown"}
        save(root, "status.json", "success")
        save(root, "status-conversation.json", "other-direct-chat")
        assert await call(pool, "send.lookup", send_key="approved") == {"state": "unknown"}
        save(root, "status-conversation.json", "direct-chat")
        save(root, "inner-status-conversation.json", "other-direct-chat")
        assert await call(pool, "send.lookup", send_key="approved") == {"state": "unknown"}
        save(root, "inner-status-conversation.json", "direct-chat")
        accepted = {"state": "accepted", "remote_id": "message-approved"}
        assert await call(pool, "send.lookup", send_key="approved") == accepted
        assert (await next_event(frames, "send.receipt"))["data"] == {
            "send_key": "approved",
            **accepted,
        }
        assert await call(pool, "send.submit", **params) == accepted
        assert await call(pool, "send.submit", send_key="approved", text=text) == accepted
        with pytest.raises(ShimError, match="KEY_CONFLICT"):
            await call(pool, "send.submit", send_key="approved", text="changed")
        assert sent(root) == [["approved", text]]
    finally:
        await pool.close()


@pytest.mark.parametrize(
    "sender,author", [("open-peer", "peer"), ("open-self", "self_unknown")]
)
async def test_preflight_detects_new_peer_or_self_message_before_any_write(
    fixture, sender, author
):
    root, _, instances = fixture
    frames = asyncio.Queue()
    pool = host(instances, frames)
    try:
        await pool.start()
        await open_fresh(pool, frames)
        save(
            root,
            "history.json",
            [
                dict(
                    messageId="history-1",
                    conversationId="direct-chat",
                    senderId=sender,
                    messageType="text",
                    text="新内容",
                )
            ],
        )
        result = await call(
            pool, "send.submit", send_key="stale", text="旧稿", approved_cursor=0
        )
        assert result == {"state": "failed_before_accept", "reason_code": "STALE_DRAFT"}
        assert (await next_event(frames, "message"))["data"] == {
            "author": author,
            "text": "新内容",
        }
        assert (await next_event(frames, "send.receipt"))["cursor"] == 2
        assert not sent(root)
    finally:
        await pool.close()


async def test_reconnect_marks_gap_and_lost_send_key_is_never_resent(fixture):
    root, _, instances = fixture
    frames, off = asyncio.Queue(), asyncio.Queue()

    async def offline(_):
        off.put_nowait(True)

    pool = host(instances, frames, offline)
    try:
        await pool.start()
        await open_fresh(pool, frames)
        save(root, "send-mode.json", "lost")
        params = {"send_key": "lost", "text": "正文", "approved_cursor": 0}
        assert await call(pool, "send.submit", **params) == {"state": "unknown"}
        (root / "reconnect").touch()
        await asyncio.wait_for(off.get(), 6)
        async with asyncio.timeout(6):
            while not await pool.list_bindings():
                await asyncio.sleep(0.04)
        with pytest.raises(ShimError, match="^GAP$"):
            await call(pool, "sync.open", after=0)
        assert await open_fresh(pool, frames) == 1
        assert await call(pool, "send.lookup", send_key="lost") == {"state": "unknown"}
        assert await call(pool, "send.submit", **{**params, "approved_cursor": 1}) == {
            "state": "unknown"
        }
        assert sent(root) == [["lost", "正文"]]
    finally:
        await pool.close()


async def test_profile_or_conversation_mismatch_is_not_a_binding(fixture):
    root, _, instances = fixture
    pool = host(instances, asyncio.Queue())
    try:
        await pool.start()
        save(root, "conversation.json", "wrong-chat")
        assert await pool.list_bindings() == []
        with pytest.raises(ShimError, match="UNKNOWN_BINDING"):
            await call(pool, "sync.head")
        save(root, "auth.json", False)
        with pytest.raises(ShimError, match="AUTH_REQUIRED"):
            await call(pool, "sync.head")
        assert not sent(root)
    finally:
        await pool.close()


async def test_early_untyped_self_echo_and_peer_reply_keep_mandate_running(fixture):
    service_type = pytest.importorskip("ginno_runtime.delegated_chat").DelegatedChatService
    pool_type = pytest.importorskip("ginno_runtime.delegated_chat.shim").ShimPool
    root, _, config = fixture
    owner = {"project_slug": "default", "session_id": "local-chat"}

    class Driver:
        async def run(self, context, refresh, emit):
            current = await refresh()
            evidence = [item["event_id"] for item in current["records"]]
            return {
                "action": "reply",
                "text": "测试首句" if current["opening"] else "谢谢，验证通过。",
                "evidence": evidence,
                "covered_ids": evidence,
                "covered_revision": current["revision"],
            }

    pool = pool_type(
        config,
        lambda *args: service.on_shim_event(*args),
        lambda *args: service.on_shim_disconnect(*args),
        retry_delay=0.03,
    )
    service = service_type(root / "host.sqlite3", pool, Driver(), quiet_seconds=0)
    async with service.lifespan():
        created = await service.create(
            **owner,
            request_id="create",
            instance_id="dws",
            binding_ref=BINDING["binding_ref"],
            goal="联调",
            scope="仅测试",
        )

        async def snapshot(when):
            async with asyncio.timeout(10):
                while True:
                    state = await service.get(created["id"], **owner)
                    if when(state):
                        return state
                    await asyncio.sleep(0.02)

        opening = await snapshot(lambda s: s["phase"] == "ready")
        save(root, "send-mode.json", "early_echo")
        save(root, "status.json", "SUCCESS")
        await service.action(
            created["id"],
            **owner,
            request_id="start",
            action="start",
            expected_revision=opening["revision"],
            draft_id=opening["draft"]["id"],
            text=opening["draft"]["text"],
        )
        async with asyncio.timeout(8):
            while not sent(root):
                await asyncio.sleep(0.01)
        ([key, text],) = sent(root)
        messages(
            root,
            [
                (f"message-{key}", text, {"sender_open_dingtalk_id": "open-self"}),
                ("real-reply", "收到", {}),
            ],
            untyped=True,
        )
        review = await snapshot(lambda s: s["phase"] == "review")
        assert (
            review["draft"]["text"] == "谢谢，验证通过。"
            and review["draft"]["approved"] is False
        )
        assert [event["text"] for event in review["events"] if event["kind"] == "incoming"] == [
            "收到"
        ]
        assert [
            event["status"] for event in review["events"] if event["kind"] == "outgoing"
        ] == ["accepted"]
        assert not any(event["kind"] == "self" for event in review["events"])
        assert len(sent(root)) == 1
        # Repeating the same text manually does not reuse the accepted message ID.
        messages(
            root,
            [
                (f"message-{key}", text, {"sender_open_dingtalk_id": "open-self"}),
                ("real-reply", "收到", {}),
                ("manual", text, {"sender_open_dingtalk_id": "open-self"}),
            ],
            untyped=True,
        )
        taken = await snapshot(lambda s: s["phase"] == "taken")
        assert taken["pause_reason"] == "检测到来源未确认的本人发言"
        assert len(sent(root)) == 1


async def test_untyped_message_with_media_metadata_still_stops_the_stream(fixture):
    root, database, config = fixture
    frames, offline = asyncio.Queue(), asyncio.Event()

    async def disconnected(_):
        offline.set()

    pool = host(config, frames, disconnected)
    try:
        await pool.start()
        await open_fresh(pool, frames)
        messages(
            root,
            [("photo", "照片说明", {})],
            untyped=True,
            extra_detail={"photo": {"resourceRefs": [{"resourceType": "image"}]}},
        )
        await asyncio.wait_for(offline.wait(), 7)
        assert frames.empty() and not sent(root)
        with sqlite3.connect(database) as db:
            assert db.execute(
                "SELECT reason FROM dws_gaps WHERE source='photo'"
            ).fetchone() == ("UNSUPPORTED_MESSAGE",)
    finally:
        await pool.close()


async def test_early_self_echo_uses_remote_message_id(fixture):
    root, _, config = fixture
    events = asyncio.Queue()
    pool = host(config, events)
    try:
        await pool.start()
        cursor = await open_fresh(pool, events)
        save(root, "send-mode.json", "early_echo")
        save(root, "status.json", "SUCCESS")
        key, text = "send-key", "测试首句"
        submission = asyncio.create_task(
            call(pool, "send.submit", send_key=key, text=text, approved_cursor=cursor)
        )
        async with asyncio.timeout(8):
            while not sent(root):
                await asyncio.sleep(0.01)
        remote = "message-" + key
        messages(
            root,
            [
                (remote, text, {"sender_open_dingtalk_id": "open-self"}),
                ("reply", "收到", {}),
                ("manual", text, {"sender_open_dingtalk_id": "open-self"}),
            ],
            untyped=True,
        )
        assert (await submission)["state"] == "unknown"
        accepted = await next_event(events, "send.receipt")
        assert accepted["data"] == {"state": "accepted", "send_key": key, "remote_id": remote}
        echo, reply, manual = [await next_event(events, "message") for _ in range(3)]
        assert echo["data"] == {
            "author": "self_echo",
            "text": text,
            "send_key": key,
            "remote_id": remote,
        }
        assert reply["data"] == {"author": "peer", "text": "收到"}
        assert manual["data"] == {"author": "self_unknown", "text": text}
        assert sent(root) == [[key, text]]
    finally:
        await pool.close()


async def test_selects_exact_recent_chat_and_reuses_manual_selection_after_restart(fixture):
    root, database, config = fixture
    names = [
        dict(name="同名同事", userId="1001", openDingTalkId="open-a"),
        dict(name="同名同事", userId="1002", openDingTalkId="open-b"),
    ]
    save(root, "directory.json", {"同名同事": names, "1002": names, "1003": names})
    save(
        root,
        "direct-chats.json",
        {
            "open-a": {"openConversationId": "direct-a", "singleChat": True},
            "open-b": {"openConversationId": "direct-b", "singleChat": True},
        },
    )
    save(
        root,
        "recent.json",
        {
            "complete": True,
            "conversations": [
                {"type": "group", "conversationId": "a-group", "name": "群聊"},
                {
                    "type": "direct",
                    "conversationId": "direct-b",
                    "name": "同名同事",
                    "latestMessageTime": "2026-12-04 12:00:00",
                },
            ],
        },
    )
    pool = host(config, asyncio.Queue())
    try:
        [recent] = (await call(pool, "contacts.list"))["contacts"]
        assert recent["peer_label"] == "同名同事" and recent["detail"] == "2026-12-04 12:00:00"
        assert not set(recent) & {"userId", "openDingTalkId", "conversationId"}
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT count(*) FROM dws_contacts").fetchone()[0] == 0
        saved = (await call(pool, "contacts.bind", contact_ref=recent["contact_ref"]))[
            "binding"
        ]
        assert (
            saved["peer_label"] == "同名同事" and saved["binding_ref"] != BINDING["binding_ref"]
        )
        results = (await call(pool, "contacts.list", query="同名同事"))["contacts"]
        assert [entry["detail"] for entry in results] == ["1001", "1002"]
        exact = (await call(pool, "contacts.list", query="1002"))["contacts"]
        assert [entry["detail"] for entry in exact] == ["1002"]
        assert await call(pool, "contacts.bind", contact_ref=exact[0]["contact_ref"]) == {
            "binding": saved
        }
        assert await call(pool, "contacts.list", query="1003") == {"contacts": []}
        assert not sent(root)
        with sqlite3.connect(database) as db:
            ([identity],) = db.execute(
                "SELECT identity FROM dws_bindings WHERE ref=?", (saved["binding_ref"],)
            )
            assert json.loads(identity)[2:] == ["open-b", "direct-b"]
    finally:
        await pool.close()

    restarted = host(config, asyncio.Queue())
    try:
        assert {row["binding_ref"] for row in await restarted.list_bindings()} == {
            BINDING["binding_ref"],
            saved["binding_ref"],
        }
        with pytest.raises(ShimError, match="^CONTACT_EXPIRED$"):
            await call(restarted, "contacts.bind", contact_ref=recent["contact_ref"])
    finally:
        await restarted.close()


async def test_recent_selection_reuses_verified_self_but_requires_live_chat_identity(fixture):
    root, database, instances = fixture
    save(root, "directory.json", {"新同事": [dict(name="新同事", userId="1001", openDingTalkId="open-recipient")]})
    save(root, "recent.json", {"complete": True, "conversations": [
        {"type": "direct", "conversationId": "direct-recipient", "name": "新同事"},
    ]})
    save(root, "direct-chats.json", {"open-recipient": {"openConversationId": "direct-recipient", "singleChat": True}})
    timeout_error = {"category": "api", "message": "dial tcp: i/o timeout", "retryable": False}
    pool = host(instances, asyncio.Queue())
    try:
        assert len(await pool.list_bindings()) == 1
        recent_error = {"reason": "dns_resolution_failed", "retryable": False}
        save(root, "recent-error.json", recent_error)
        with pytest.raises(ShimError, match="^DWS_NETWORK_UNAVAILABLE$"):
            await call(pool, "contacts.list")
        (root / "recent-error.json").unlink()
        [fresh] = (await call(pool, "contacts.list"))["contacts"]
        assert "cached" not in fresh
        save(root, "recent-error.json", recent_error)
        [candidate] = (await call(pool, "contacts.list"))["contacts"]
        assert candidate["cached"] is True and candidate["peer_label"] == fresh["peer_label"]
        assert (root / "recent-attempts").read_text().splitlines() == ["recent", "recent"]
        save(root, "identity-error.json", timeout_error)
        save(root, "conversation-errors.json", {"open-recipient": timeout_error})
        with pytest.raises(ShimError, match="^DWS_TIMEOUT$"):
            await call(pool, "contacts.bind", contact_ref=candidate["contact_ref"])
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT count(*) FROM dws_contacts").fetchone()[0] == 0

        # The same opaque candidate remains usable after the gateway recovers.
        (root / "conversation-errors.json").unlink()
        selected = await call(pool, "contacts.bind", contact_ref=candidate["contact_ref"])
        assert selected["binding"]["peer_label"] == "新同事"
        assert (root / "identity-checks").read_text().splitlines() == ["get-self"]
        save(root, "auth.json", False)
        with pytest.raises(ShimError, match="^AUTH_REQUIRED$"):
            await call(pool, "contacts.bind", contact_ref=candidate["contact_ref"])
        with pytest.raises(ShimError, match="^AUTH_REQUIRED$"):
            await call(pool, "contacts.list")
        save(root, "auth.json", True)
        with pytest.raises(ShimError, match="^DWS_NETWORK_UNAVAILABLE$"):
            await call(pool, "contacts.list")
        assert not sent(root)
    finally:
        await pool.close()


async def test_recent_requires_reauthorization_when_dws_reports_invalid_auth_code(fixture):
    root, _, instances = fixture
    save(root, "recent-error.json", {
        "category": "internal", "code": 5,
        "message": "resolve access token: invalidParameter.authCode.notFound",
    })
    pool = host(instances, asyncio.Queue())
    try:
        with pytest.raises(ShimError, match="^AUTH_REQUIRED$"):
            await call(pool, "contacts.list")
        assert (root / "recent-attempts").read_text().splitlines() == ["recent"]
        assert not (root / "reauthorized").exists()
        assert await pool.request("dws", "contacts.authorize", {}) == {"authorized": True}
        assert (root / "reauthorized").exists()
        assert await call(pool, "contacts.list") == {"contacts": []}
        assert not sent(root)
    finally:
        await pool.close()


async def test_contact_discovery_ignores_partial_history_and_rejects_unverified_targets(
    fixture,
):
    root, database, config = fixture
    save(
        root,
        "directory.json",
        {"1001": [dict(name="测试同事", userId="1001", openDingTalkId="open-a")]},
    )
    save(
        root,
        "recent.json",
        {
            "complete": False,
            "conversations": [
                {"type": "direct", "conversationId": "direct-a", "name": "测试同事"},
            ],
        },
    )
    save(
        root,
        "direct-chats.json",
        {"open-a": {"openConversationId": "a-group", "singleChat": False}},
    )
    pool = host(config, asyncio.Queue())
    try:
        with pytest.raises(ShimError, match="^HISTORY_INCOMPLETE$"):
            await call(pool, "contacts.list")
        with pytest.raises(ShimError, match="^CONTACT_EXPIRED$"):
            await call(pool, "contacts.bind", contact_ref="open-a")
        [candidate] = (await call(pool, "contacts.list", query="1001"))["contacts"]
        with pytest.raises(ShimError, match="^CONTACT_UNVERIFIED$"):
            await call(pool, "contacts.bind", contact_ref=candidate["contact_ref"])
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT count(*) FROM dws_contacts").fetchone()[0] == 0
        assert not sent(root)
    finally:
        await pool.close()

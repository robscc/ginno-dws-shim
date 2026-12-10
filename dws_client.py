"""The versioned DingTalk Workspace CLI contract used by the delegated-chat shim."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

MAX_FRAME_BYTES = 256 * 1024
_MAX_OUTPUT_BYTES = 4 * 1024 * 1024
_SUPPORTED_VERSIONS = {"1.0.69", "1.0.71"}
EVENT = "user_im_message_receive_o2o"
_MESSAGE_LIST = "im.message-list.v1"
_SEND_RECEIPT = "im.message-send-receipt.v1"
_SEND_STATUS = "im.message-send-status.v1"
_SUCCESS = {"accepted", "success", "delivered"}
# v1.0.69 may omit messageType on direct-message text projections. Only
# use this fallback for the documented plain projection, without rich fields.
_PLAIN_FIELDS = {
    "messageId",
    "conversationId",
    "sender",
    "senderId",
    "senderType",
    "text",
    "createTime",
    "updateTime",
    "messageAiSendFlag",
    "messageType",
    "msgType",
}
_NON_TEXT_FIELDS = (
    "resourceRefs",
    "forwarded",
    "forwardedMessages",
    "forwardMessages",
    "quotedMessage",
    "threadId",
)
_PLACEHOLDER = re.compile(r"^\s*\[(?:图片|文件|语音|视频|卡片|合并转发|加密消息)(?:[\]，,:：])")


class DwsError(Exception):
    def __init__(self, code: str, *, before_accept: bool = False):
        super().__init__(code)
        self.code = code
        self.before_accept = before_accept


@dataclass(frozen=True)
class Account:
    profile: str
    self_user_id: str
    account_label: str
    self_open_id: str | None = None


@dataclass(frozen=True)
class Binding:
    binding_ref: str
    profile: str
    self_user_id: str
    peer_open_id: str
    conversation_id: str
    account_label: str
    peer_label: str
    self_open_id: str | None = None

    @property
    def account(self) -> Account:
        return Account(self.profile, self.self_user_id, self.account_label, self.self_open_id)

    @classmethod
    def for_peer(cls, account: Account, peer: str, conversation: str, label: str) -> Binding:
        identity = json.dumps([account.profile, account.self_user_id, peer, conversation], separators=(",", ":"))
        ref = "dws:" + hashlib.sha256(identity.encode()).hexdigest()
        return cls(ref, account.profile, account.self_user_id, peer, conversation,
                   account.account_label, label, account.self_open_id)

    def public(self):
        return {
            name: getattr(self, name) for name in ("binding_ref", "account_label", "peer_label")
        }

    def identity(self):
        return [self.profile, self.self_user_id, self.peer_open_id, self.conversation_id]


def stable_id(value: object) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 512
        and not value.startswith("-")
        and all("!" <= ch <= "~" and ch != "," for ch in value)
    )


def _object(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate JSON key")
    return result


def _constant(_value):
    raise ValueError("nonstandard JSON constant")


def decode(raw: bytes | str) -> dict:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    value = json.loads(raw, object_pairs_hook=_object, parse_constant=_constant)
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def _payload(raw: dict, *fields: str) -> dict:
    """Unwrap single documented result/data/MCP text carriers, keeping projections intact."""
    for _ in range(5):
        if raw.get("ok") is False or raw.get("success") is False or raw.get("isError") is True:
            break
        if any(k in raw for k in fields):
            return raw
        value = next((raw[key] for key in ("data", "result", "content") if key in raw), None)
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        if not isinstance(value, dict):
            break
        if value.get("type") == "text" and isinstance(value.get("text"), str):
            try:
                value = decode(value["text"])
            except ValueError:
                break
        raw = value
    raise DwsError("UNVERIFIED_DWS_RESPONSE")


def _error(raw: dict) -> DwsError:
    error = raw.get("error")
    if not isinstance(error, dict):
        return DwsError("DWS_FAILED")
    before_accept = error.get("origin") == "client" and error.get("execution_started") is False
    reason = error.get("reason")
    message = error.get("message")
    message = message.casefold() if isinstance(message, str) else ""
    if (
        error.get("category") in {"auth", "authentication", "permission"}
        or reason in {"auth_required", "not_authenticated", "token_expired", "unauthorized", "login_required", "auth_refresh_failed"}
        # DWS 1.0.69 may wrap a failed credential refresh as an internal error.
        or "invalidparameter.authcode.notfound" in message
    ):
        return DwsError("AUTH_REQUIRED", before_accept=before_accept)
    if reason == "io_timeout" or "i/o timeout" in message:
        return DwsError("DWS_TIMEOUT", before_accept=before_accept)
    if reason in ("dns_resolution_failed", "connection_reset") or any(
        signal in message for signal in ("no such host", "connection reset by peer")
    ):
        return DwsError("DWS_NETWORK_UNAVAILABLE", before_accept=before_accept)
    return DwsError("DWS_FAILED", before_accept=before_accept)


async def stop_process(proc: asyncio.subprocess.Process):
    if proc.stdin:
        proc.stdin.close()
    for signaller in (None, proc.terminate, proc.kill):
        if proc.returncode is not None:
            return
        if signaller is not None:
            with suppress(ProcessLookupError):
                signaller()
        try:
            await asyncio.wait_for(proc.wait(), 0.2)
            return
        except TimeoutError:
            continue


async def _read_output(stream: asyncio.StreamReader, limit: int) -> bytes:
    chunks = bytearray()
    while chunk := await stream.read(65536):
        chunks.extend(chunk)
        if len(chunks) > limit:
            raise DwsError("DWS_OUTPUT_TOO_LARGE")
    return bytes(chunks)


async def _write_body(stream: asyncio.StreamWriter, body: bytes):
    with suppress(BrokenPipeError, ConnectionResetError):
        stream.write(body)
        await stream.drain()
    stream.close()


def _utc(millis: int) -> str:
    return datetime.fromtimestamp(millis / 1000, timezone.utc).isoformat(timespec="milliseconds")


def text_message(row: dict, binding: Binding) -> str:
    if row.get("conversationId") != binding.conversation_id or not stable_id(row.get("messageId")):
        raise DwsError("UNVERIFIED_MESSAGE")
    text = row.get("text")
    kinds = [row[key] for key in ("messageType", "msgType") if row.get(key) is not None]
    if (
        not isinstance(text, str)
        or not text.strip()
        or any(row.get(key) for key in _NON_TEXT_FIELDS)
        or any(kind != "text" for kind in kinds)
        or text == "[加密消息，无法解码]"
        or (not kinds and (row.keys() - _PLAIN_FIELDS or _PLACEHOLDER.match(text)))
    ):
        raise DwsError("UNSUPPORTED_MESSAGE")
    return text


def delivery_status(raw: dict, task_id: str, conversation_id: str) -> str | None:
    payload = _payload(raw, "contractVersion")
    if payload.get("contractVersion") != _SEND_STATUS or payload.get("openTaskId") != task_id:
        return None
    remote = _message_ref(payload, conversation_id)
    result = payload.get("result", {})
    if not remote or not isinstance(result, dict) or result.get("success") is False:
        return None
    if any(
        result.get(key, expected) != expected
        for key, expected in (
            ("openTaskId", task_id),
            ("openConversationId", conversation_id),
            ("openMessageId", remote),
        )
    ):
        return None
    statuses = [
        row[key]
        for row in (payload, result)
        for key in ("deliveryStatus", "sendStatus", "status")
        if key in row
    ]
    if not statuses or not all(
        isinstance(value, str) and value.lower() in _SUCCESS for value in statuses
    ):
        return None
    return remote


def send_receipt(raw: dict, conversation_id: str) -> tuple[str | None, str | None]:
    receipt = _payload(raw, "sendReceipt").get("sendReceipt")
    if not isinstance(receipt, dict) or receipt.get("contractVersion") != _SEND_RECEIPT:
        return None, None
    reference = receipt.get("messageRef")
    if isinstance(reference, dict) and reference.get("openConversationId") not in (
        None,
        conversation_id,
    ):
        return None, None
    task = receipt.get("openTaskId")
    return task if stable_id(task) else None, _message_ref(receipt, conversation_id)


def _message_ref(payload: dict, conversation_id: str) -> str | None:
    ref = payload.get("messageRef")
    if (
        payload.get("readyForMessageActions") is True
        and isinstance(ref, dict)
        and ref.get("openConversationId") == conversation_id
        and stable_id(ref.get("openMessageId"))
    ):
        return ref["openMessageId"]
    return None


class DwsClient:
    def __init__(self, executable: Path, profile: str, *, env: dict[str, str] | None = None):
        self.executable = executable.resolve(strict=True)
        self.executable_stamp = self._stamp()
        self.profile = profile
        self.env = env

    def _stamp(self):
        stat = self.executable.stat()
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns

    def _check_binary(self):
        if self._stamp() != self.executable_stamp:
            raise DwsError("DWS_BINARY_CHANGED", before_accept=True)

    def argv(self, *args):
        return (self.executable, "--profile", self.profile, *args)

    async def _run(
        self, argv, *, body: str | None = None, timeout: float = 6
    ) -> tuple[int, bytes, bytes]:
        proc = None
        tasks = []
        try:
            self._check_binary()
            async with asyncio.timeout(timeout):
                proc = await asyncio.create_subprocess_exec(
                    *argv,
                    stdin=asyncio.subprocess.PIPE
                    if body is not None
                    else asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=self.env,
                )
                tasks = [
                    asyncio.create_task(_read_output(proc.stdout, _MAX_OUTPUT_BYTES)),
                    asyncio.create_task(_read_output(proc.stderr, _MAX_OUTPUT_BYTES)),
                ]
                if body is not None:
                    tasks.append(asyncio.create_task(_write_body(proc.stdin, body.encode("utf-8"))))
                stdout, stderr, *_ = await asyncio.gather(*tasks)
                return await proc.wait(), stdout, stderr
        except TimeoutError:
            raise DwsError("DWS_TIMEOUT") from None
        except OSError:
            raise DwsError("DWS_UNAVAILABLE", before_accept=proc is None) from None
        finally:
            if proc is not None and proc.returncode is None:
                await stop_process(proc)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def version(self) -> str:
        code, stdout, _ = await self._run((self.executable, "--version"))
        match = re.search(rb"^dws version v(\d+\.\d+\.\d+)\b", stdout)
        if code or not match or (version := match[1].decode()) not in _SUPPORTED_VERSIONS:
            raise DwsError("DWS_VERSION_UNSUPPORTED")
        return version

    async def json(self, *args, body=None, timeout=6) -> dict:
        return await self._json_command(self.argv(*args, "--format", "json"), body=body, timeout=timeout)

    async def _json_command(self, argv, *, body=None, timeout=6) -> dict:
        code, stdout, stderr = await self._run(argv, body=body, timeout=timeout)
        try:
            payload = decode(stdout or (stderr if code else b""))
        except ValueError:
            raise DwsError("DWS_INVALID_JSON") from None
        if (
            code
            or payload.get("ok") is False
            or payload.get("success") is False
            or payload.get("error")
        ):
            raise _error(payload)
        return payload

    async def current_profile(self) -> str:
        raw = await self._json_command((self.executable, "profile", "list", "--format", "json"))
        payload = _payload(raw, "profiles")
        rows = payload["profiles"]
        if not isinstance(rows, list):
            raise DwsError("UNVERIFIED_DWS_RESPONSE")
        if not rows:
            raise DwsError("AUTH_REQUIRED")
        available = {}
        for row in rows:
            if not isinstance(row, dict):
                raise DwsError("UNVERIFIED_DWS_RESPONSE")
            selector, corp, user = row.get("profile"), row.get("corpId"), row.get("userId")
            if (not stable_id(corp) or not stable_id(user) or ":" in corp or ":" in user
                    or selector != f"{corp}:{user}" or selector in available):
                raise DwsError("UNVERIFIED_DWS_RESPONSE")
            available[selector] = row
        if len(available) == 1:
            return next(iter(available))
        defaults = [row for row in rows if row.get("isOrgCurrent") is True]
        current = payload.get("currentProfile")
        if current:
            if not isinstance(current, str) or current not in available:
                raise DwsError("ACCOUNT_SELECTION_REQUIRED")
            organization = available[current]["corpId"]
            defaults = [row for row in defaults if row["corpId"] == organization]
            if len(defaults) == 1 and defaults[0]["profile"] == current and defaults[0].get("isCurrent") is True:
                return current
        elif len(defaults) == 1:
            return defaults[0]["profile"]
        raise DwsError("ACCOUNT_SELECTION_REQUIRED")

    async def login(self) -> None:
        args = ("auth", "login", "--format", "json")
        argv = self.argv(*args) if self.profile else (self.executable, *args)
        try:
            code, _, _ = await self._run(argv, timeout=600)
        except DwsError as exc:
            if exc.code == "DWS_TIMEOUT":
                raise DwsError("AUTHORIZATION_TIMEOUT") from None
            raise
        if code:
            raise DwsError("AUTHORIZATION_FAILED")

    async def authorize(self, self_user_id: str) -> None:
        # The CLI opens the official browser flow and owns its loopback callback.
        code, _, _ = await self._run(self.argv("auth", "login", "--format", "json"), timeout=600)
        if code:
            raise DwsError("AUTHORIZATION_FAILED")
        await self.auth(self_user_id)

    async def auth(self, self_user_id: str):
        value = _payload(await self.json("auth", "status", "--readonly"), "authenticated")
        if value.get("authenticated") is not True:
            raise DwsError("AUTH_REQUIRED")
        corp, _, user = self.profile.partition(":")
        if (value.get("corp_id"), value.get("user_id")) != (corp, user) or user != self_user_id:
            raise DwsError("UNKNOWN_BINDING")

    async def self_open_id(self, self_user_id: str) -> str:
        await self.auth(self_user_id)
        value = _payload(
            await self.json("contact", "user", "get-self"), "orgEmployeeModel", "userId"
        )
        model = value.get("orgEmployeeModel", value)
        corp, _, _ = self.profile.partition(":")
        if (
            not isinstance(model, dict)
            or model.get("userId") != self_user_id
            or model.get("corpId") != corp
            or not stable_id(model.get("openDingTalkId"))
        ):
            raise DwsError("UNKNOWN_BINDING")
        return model["openDingTalkId"]

    async def conversation_id(self, peer_open_id: str, *, require_direct: bool = True) -> str:
        value = _payload(
            await self.json("chat", "+conversation-info", "--open-dingtalk-id", peer_open_id),
            "openConversationId",
            "conversationId",
            "conversationInfo",
            "conversation",
        )
        for key in ("conversationInfo", "conversation"):
            if isinstance(value.get(key), dict):
                value = value[key]
                break
        conversation = value.get("openConversationId", value.get("conversationId"))
        kind = value.get("conversationType", value.get("type"))
        kind = kind.lower() if isinstance(kind, str) else None
        direct = value.get("singleChat")
        if (
            not stable_id(conversation)
            or direct is False
            or kind in {"group", "groupchat"}
            or (
                require_direct
                and direct is not True
                and kind not in {"direct", "p2p", "singlechat"}
            )
        ):
            raise DwsError("UNKNOWN_BINDING")
        return conversation

    async def conversation(self, binding: Binding):
        if (
            await self.conversation_id(binding.peer_open_id, require_direct=False)
            != binding.conversation_id
        ):
            raise DwsError("UNKNOWN_BINDING")

    async def listen(self, binding: Binding) -> asyncio.subprocess.Process:
        self._check_binary()
        return await asyncio.create_subprocess_exec(
            *self.argv(
                "event",
                "consume",
                EVENT,
                "--open-dingtalk-id",
                binding.peer_open_id,
                "--flatten",
                "--format",
                "ndjson",
            ),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=MAX_FRAME_BYTES - 1,
            env=self.env,
        )

    async def verify_message(
        self, binding: Binding, message_id: str, sender: str, text: object
    ) -> str:
        value = _payload(
            await self.json("chat", "+messages-mget", "--msg-ids", message_id, "--no-reactions"),
            "contractVersion",
        )
        if (
            value.get("contractVersion") != _MESSAGE_LIST
            or value.get("messagesComplete", value.get("complete")) is not True
            or value.get("failedCount")
            or value.get("failures")
            or value.get("notFoundCount")
        ):
            raise DwsError("UNVERIFIED_MESSAGE")
        messages = value.get("messages")
        if (
            not isinstance(messages, list)
            or len(messages) != 1
            or not isinstance(messages[0], dict)
        ):
            raise DwsError("UNVERIFIED_MESSAGE")
        row = messages[0]
        if (
            row.get("messageId") != message_id
            or row.get("senderId") != sender
            or text_message(row, binding) != text
        ):
            raise DwsError("UNVERIFIED_MESSAGE")
        return row["text"]

    async def history(self, binding: Binding, start: int, end: int) -> list[dict]:
        value = _payload(
            await self.json(
                "chat",
                "+chat-messages",
                "--open-dingtalk-id",
                binding.peer_open_id,
                "--start",
                _utc(start),
                "--end",
                _utc(end),
                "--order",
                "asc",
                "--page-all",
                "--page-limit",
                "20",
                "--max-items",
                "1000",
                "--no-reactions",
            ),
            "contractVersion",
        )
        if (
            value.get("contractVersion") != _MESSAGE_LIST
            or value.get("complete") is not True
            or value.get("paginationKnown") is not True
            or value.get("hasMore") is not False
            or any(
                value.get(key)
                for key in (
                    "partial",
                    "truncated",
                    "truncatedByPageLimit",
                    "truncatedByMaxItems",
                    "nextPage",
                    "failures",
                    "failedCount",
                )
            )
        ):
            raise DwsError("HISTORY_INCOMPLETE")
        rows = value.get("messages")
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise DwsError("HISTORY_INCOMPLETE")
        return rows

    @staticmethod
    def send_args(binding: Binding, key: str):
        return (
            "chat",
            "+messages-send",
            "--as",
            "user",
            "--open-dingtalk-id",
            binding.peer_open_id,
            "--msg-type",
            "text",
            "--text",
            "-",
            "--body-stdin",
            "--idempotency-key",
            key,
        )

    async def check_plan(self, binding: Binding, key: str, text: str):
        plan = _payload(
            await self.json(*self.send_args(binding, key), "--dry-run", body=text), "actions"
        )
        actions = plan["actions"]
        if plan.get("executed") is not False or not isinstance(actions, list) or len(actions) != 1:
            raise DwsError("INVALID_SEND_PLAN")
        action = actions[0]
        if (
            not isinstance(action, dict)
            or action.get("identity") != "user"
            or action.get("tool") != "send_personal_message"
        ):
            raise DwsError("INVALID_SEND_PLAN")
        fields = action.get("arguments")
        if (
            not isinstance(fields, dict)
            or fields.get("receiverOpenDingTalkId") != binding.peer_open_id
            or fields.get("uuid") != key
            or fields.get("msgType") != "text"
            or fields.get("openConversationId") not in (None, binding.conversation_id)
        ):
            raise DwsError("INVALID_SEND_PLAN")
        try:
            body = decode(fields["content"])
        except (KeyError, ValueError, TypeError):
            raise DwsError("INVALID_SEND_PLAN") from None
        if body.get("content") != text:
            raise DwsError("TEXT_CHANGED")

    async def self_busy(self, start: str, end: str) -> dict:
        try:
            left, right = (datetime.fromisoformat(value) for value in (start, end))
            if left.utcoffset() is None or right.utcoffset() is None or left >= right:
                raise ValueError
        except (ValueError, TypeError):
            raise DwsError("INVALID_ARGUMENT") from None
        raw = await self.json("calendar", "+my-free", "--start", start, "--end", end)
        data = _payload(raw, "free", "busy")
        if (data.get("complete") is not True or type(data.get("free")) is not bool
                or not isinstance(data.get("busy"), list) or data["free"] != (not data["busy"])
                or type(data.get("count")) is not int or data["count"] != len(data["busy"])):
            raise DwsError("UNVERIFIED_DWS_RESPONSE")
        return {"availability": "free" if data["free"] else "busy"}

    async def send(self, binding: Binding, key: str, text: str) -> dict:
        return await self.json(*self.send_args(binding, key), "--yes", body=text, timeout=20)

    async def lookup(self, binding: Binding, task_id: str) -> str | None:
        raw = await self.json("chat", "+messages-query-send-status", "--open-task-id", task_id)
        return delivery_status(raw, task_id, binding.conversation_id)

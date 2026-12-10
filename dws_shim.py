#!/usr/bin/env python3
"""Ginno delegated-chat adapter for a fixed personal DingTalk DWS profile."""

from __future__ import annotations

import argparse
import hashlib
import asyncio
import json
import logging
import os
import re
import sqlite3
import sys
import time
from contextlib import suppress
from dataclasses import replace
from pathlib import Path

from dws_client import (
    EVENT,
    MAX_FRAME_BYTES,
    Account,
    Binding,
    DwsClient,
    DwsError,
    decode,
    send_receipt,
    stable_id,
    stop_process,
    text_message,
)
from dws_contacts import ContactDirectory
from dws_store import Ledger, private_file, wire

log = logging.getLogger("ginno.dws_shim")
_READY = re.compile(
    rb"\[event\] ready event_key=" + EVENT.encode() + rb" bus_pid=\d+ subscribe_id=(\S+)\s*"
)
_TRANSPORT = b"[event] transport "
_HEALTHY_TRANSPORT = {"connected", "idle"}
_STOP_ERRORS = (
    DwsError,
    OSError,
    sqlite3.Error,
    ValueError,
    RecursionError,
    asyncio.LimitOverrunError,
)


def error_code(error):
    return error.code if isinstance(error, DwsError) else type(error).__name__


def load_config(path: Path) -> tuple[list[Binding], bool]:
    try:
        with private_file(path) as fd, os.fdopen(os.dup(fd), "rb") as file:
            config = decode(file.read(MAX_FRAME_BYTES))
        bindings = [Binding(**entry) for entry in config["bindings"]]
        lookup = config.get("receipt_lookup_verified", False)
        if (
            type(lookup) is not bool
            or not 1 <= len(bindings) <= 16
            or len({b.profile for b in bindings}) != 1
            or len({b.binding_ref for b in bindings}) != len(bindings)
            or len({b.peer_open_id for b in bindings}) != len(bindings)
            or len({b.conversation_id for b in bindings}) != len(bindings)
        ):
            raise ValueError
        for binding in bindings:
            corp, _, user = binding.profile.partition(":")
            if (
                not stable_id(corp)
                or not stable_id(user)
                or ":" in user
                or user != binding.self_user_id
                or not all(
                    stable_id(value)
                    for value in (
                        binding.binding_ref,
                        binding.peer_open_id,
                        binding.conversation_id,
                    )
                )
                or (binding.self_open_id is not None and not stable_id(binding.self_open_id))
                or not all(
                    isinstance(label, str) and label.strip() and len(label) <= 200
                    for label in (binding.account_label, binding.peer_label)
                )
            ):
                raise ValueError
        return bindings, lookup
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        raise DwsError("INVALID_CONFIG") from None


def hello_result(params: dict, *, receipt_lookup: bool = False, contacts: bool = False,
                 contact_authorization: bool = False, auto_start: bool = False) -> dict:
    versions = params.get("versions")
    if not isinstance(versions, list) or not any(type(item) is int and item == 1 for item in versions):
        raise DwsError("INCOMPATIBLE_VERSION")
    capabilities = {
        "typing": False,
        "replay": False,
        "send_lookup": receipt_lookup,
        "send_idempotency": False,
        "self_events": False,
        "requires_confirmation": True,
    }
    if auto_start:
        capabilities.update(auto_start_cursor=True, calendar_read=True)
    if contacts:
        capabilities["contact_discovery"] = True
    if contact_authorization:
        capabilities["contact_authorization"] = True
    return {"version": 1, "capabilities": capabilities}


def read_request(raw: bytes) -> tuple[str, str, dict]:
    if len(raw) > MAX_FRAME_BYTES:
        raise DwsError("FRAME_TOO_LARGE")
    request = decode(raw)
    request_id, method, params = request.get("id"), request.get("method"), request.get("params")
    if (request.get("type") != "request" or not stable_id(request_id)
            or not isinstance(method, str) or not isinstance(params, dict)):
        raise DwsError("INVALID_FRAME")
    return request_id, method, params


def now_ms() -> int:
    return time.time_ns() // 1_000_000


async def validate_binding(client: DwsClient, binding: Binding, own_open_id: str) -> Binding:
    if binding.self_open_id not in (None, own_open_id) or binding.peer_open_id == own_open_id:
        raise DwsError("UNKNOWN_BINDING")
    await client.conversation(binding)
    return replace(binding, self_open_id=own_open_id)


class Listener:
    def __init__(self, shim: Shim, binding: Binding):
        self.shim = shim
        self.binding = binding
        self.sub_id = None
        self.ready = asyncio.Event()
        self.marked = asyncio.Event()
        self.frames = asyncio.Queue(128)
        self.checking = False
        self.error = None
        self.reconnect_count = None
        self.baseline: int | None = None
        self.next_baseline: tuple[int, int] | None = None

    @property
    def online(self):
        return self.ready.is_set() and self.error is None

    async def run(self):
        proc = None
        tasks = []
        try:
            proc = await self.shim.client.listen(self.binding)
            tasks = [
                asyncio.create_task(reader)
                for reader in (
                    self.read_stdout(proc.stdout),
                    self.read_stderr(proc.stderr),
                    self.receive(),
                )
            ]
            readiness = asyncio.create_task(asyncio.wait_for(self.ready.wait(), 25))
            tasks.append(readiness)
            finished, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if readiness in finished:
                readiness.result()
                tasks.remove(readiness)
                finished, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in finished:
                task.result()
            raise DwsError("LISTENER_EXITED")
        except (DwsError, OSError, ValueError, asyncio.LimitOverrunError, TimeoutError) as error:
            self.error = error.code if isinstance(error, DwsError) else "LISTENER_UNVERIFIED"
            log.warning("DWS listener stopped (%s)", self.error)
            if self.ready.is_set():
                self.shim.break_stream(self.binding.binding_ref, self.error)
            self.ready.set()  # Unblock pending sync requests with the stored error.
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if proc is not None:
                # Drain both pipes while DWS handles stdin EOF and unsubscribes.
                drain = [
                    asyncio.create_task(stream.read()) for stream in (proc.stdout, proc.stderr)
                ]
                try:
                    await stop_process(proc)
                finally:
                    for task in drain:
                        task.cancel()
                    await asyncio.gather(*drain, return_exceptions=True)

    async def read_stdout(self, stream):
        while raw := await stream.readline():
            frame = decode(raw)
            try:
                self.frames.put_nowait(frame)
            except asyncio.QueueFull:
                raise DwsError("LISTENER_OVERFLOW") from None

    async def read_stderr(self, stream):
        while raw := await stream.readline():
            if raw.startswith(b"[event] ready"):
                match = _READY.fullmatch(raw)
                if not match or self.sub_id is not None:
                    raise DwsError("LISTENER_UNVERIFIED")
                self.sub_id = match[1].decode("ascii")
                self.marked.set()
            elif raw.startswith(_TRANSPORT):
                status = decode(raw[len(_TRANSPORT) :])
                count = status.get("reconnect_count", 0)
                healthy = (
                    self.sub_id is not None
                    and status.get("observed") is True
                    and status.get("state") in _HEALTHY_TRANSPORT
                    and type(count) is int
                    and count >= 0
                )
                if self.ready.is_set() and (not healthy or count != self.reconnect_count):
                    raise DwsError("UPSTREAM_INTERRUPTED")
                if healthy and not self.ready.is_set():
                    self.reconnect_count = count
                    self.shim.store.observe(self.binding.binding_ref)
                    self.ready.set()
                    log.info("DWS listener ready")
            elif raw.startswith(b"{"):
                # Startup errors are structured when DWS prints a JSON error.
                try:
                    error = decode(raw).get("error")
                except ValueError:
                    continue
                if isinstance(error, dict) and error.get("category") in {
                    "auth",
                    "authentication",
                    "permission",
                }:
                    raise DwsError("AUTH_REQUIRED")

    async def receive(self):
        await self.marked.wait()
        await self.ready.wait()
        ref = self.binding.binding_ref
        while True:
            row = await self.frames.get()
            if row.get("type") != EVENT or row.get("subscribe_id") != self.sub_id:
                continue
            conversation_id = row.get("conversation_id")
            if not stable_id(conversation_id):
                raise DwsError("UNVERIFIED_MESSAGE")
            if conversation_id != self.binding.conversation_id:
                continue
            sender = row.get("sender_open_dingtalk_id")
            if stable_id(sender) and sender not in (
                self.binding.peer_open_id,
                self.binding.self_open_id,
            ):
                continue
            self.checking = True
            message_id, source_id = row.get("message_id"), row.get("event_id")
            try:
                if (
                    not stable_id(sender)
                    or not stable_id(message_id)
                    or (source_id is not None and not stable_id(source_id))
                ):
                    raise DwsError("UNVERIFIED_MESSAGE")
                if (
                    row.get("forward_messages")
                    or row.get("quoted_message")
                    or not isinstance(row.get("content"), str)
                ):
                    raise DwsError("UNSUPPORTED_MESSAGE")
                if self.shim.store.has_message(ref, message_id):
                    # Still check the body of a repeat against the persisted event.
                    text = row["content"]
                else:
                    text = await self.shim.client.verify_message(
                        self.binding, message_id, sender, row["content"]
                    )
                await self.shim.record_message(
                    self.binding, message_id, sender, text, source_id, row.get("create_time")
                )
                await self.shim.publish(ref)
            except DwsError as error:
                self.shim.store.gap(
                    ref, error.code, message_id if stable_id(message_id) else "listener"
                )
                raise
            finally:
                self.checking = False


class Shim:
    def __init__(
        self,
        client: DwsClient,
        bindings: list[Binding],
        store: Ledger,
        writer,
        *,
        receipt_lookup: bool,
        account: Account | None = None,
    ):
        self.client = client
        self.account = account or bindings[0].account
        self.managed = account is not None
        self.directory = ContactDirectory(client, self.account)
        self.authorization = asyncio.Lock()
        self.saved = {row.binding_ref: row for row in store.contacts(self.account.profile)}
        self.bindings = {**self.saved, **{row.binding_ref: row for row in bindings}}
        self.store = store
        self.writer = writer
        self.receipt_lookup = receipt_lookup
        self.validated: dict[str, Binding] = {}
        self.listeners: dict[str, Listener] = {}
        self.sent: dict[str, int] = {}
        self.failed = asyncio.Event()
        self.output = asyncio.Lock()
        self.tasks: set[asyncio.Task] = set()
        self.polling: set[str] = set()
        self.sending: dict[str, asyncio.Task] = {}
        self.negotiated = False
        for binding in bindings:
            store.register(binding)

    def start_task(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)

        def done(finished):
            self.tasks.discard(finished)
            if not finished.cancelled() and (error := finished.exception()):
                log.error("DWS shim background failure (%s)", type(error).__name__)
                self.failed.set()

        task.add_done_callback(done)
        return task

    def break_stream(self, ref: str, code: str, source: str = "listener"):
        self.store.gap(ref, code, source)
        # v1 reports upstream loss by disconnecting the protocol stream.
        self.failed.set()

    async def verified(self, binding: Binding) -> Binding:
        if binding.binding_ref not in self.validated:
            own = await self.client.self_open_id(binding.self_user_id)
            self.validated[binding.binding_ref] = await validate_binding(self.client, binding, own)
        return self.validated[binding.binding_ref]

    async def list_bindings(self):
        own = await self.directory.self_open_id()
        saved = {
            (row.peer_open_id, row.conversation_id): row.public()
            for row in self.saved.values()
            if row.self_open_id == own
        }
        results = await asyncio.gather(
            *(
                validate_binding(self.client, b, own)
                for b in self.bindings.values()
                if b.binding_ref not in self.saved
                and (b.peer_open_id, b.conversation_id) not in saved
            ),
            return_exceptions=True,
        )
        bindings = []
        for result in results:
            if isinstance(result, DwsError):
                log.warning("DWS binding check failed (%s)", result.code)
            elif isinstance(result, BaseException):
                raise result
            else:
                self.validated[result.binding_ref] = result
                bindings.append(result.public())
        return {"bindings": [*bindings, *saved.values()]}

    async def bind_contact(self, ref: str):
        contact, cid, self_id = await self.directory.resolve(ref, list(self.bindings.values()))
        known = next(
            (
                row
                for row in self.bindings.values()
                if row.peer_open_id == contact.peer_id or row.conversation_id == cid
            ),
            None,
        )
        if known:
            if known.peer_open_id != contact.peer_id or known.conversation_id != cid:
                raise DwsError("CONTACT_UNVERIFIED")
            if known.self_open_id not in (None, self_id):
                raise DwsError("CONTACT_UNVERIFIED")
            return {"binding": known.public()}
        binding = Binding.for_peer(replace(self.account, self_open_id=self_id), contact.peer_id, cid, contact.name)
        self.store.save_contact(binding)
        self.saved[binding.binding_ref] = self.bindings[binding.binding_ref] = binding
        self.validated[binding.binding_ref] = binding
        return {"binding": binding.public()}

    async def observe(self, binding: Binding):
        binding = await self.verified(binding)
        listener = self.listeners.get(binding.binding_ref)
        if listener is None:
            listener = self.listeners[binding.binding_ref] = Listener(self, binding)
            self.start_task(listener.run())
        try:
            await asyncio.wait_for(listener.ready.wait(), 5)
        except TimeoutError:
            raise DwsError("NOT_READY") from None
        if listener.error:
            raise DwsError(listener.error)
        return listener

    async def record_message(
        self, binding, message_id, sender, text, source_id=None, occurred_at=None
    ):
        ref = binding.binding_ref
        data = {"author": "peer", "text": text}
        if sender == binding.self_open_id:
            key = await self.echo_key(binding, message_id, text)
            data["author"] = "self_echo" if key else "self_unknown"
            if key:
                data.update(send_key=key, remote_id=message_id)
        if isinstance(occurred_at, str) and 0 < len(occurred_at) <= 64:
            data["occurred_at"] = occurred_at
        self.store.message(ref, message_id, data, source_id)

    async def echo_key(self, binding: Binding, message_id: str, text: str):
        ref = binding.binding_ref
        if key := self.store.remote_key(ref, message_id):
            return key
        if task := self.sending.get(ref):
            # The echo may arrive before the send subprocess returns its task ID.
            await asyncio.wait({task})
            if key := self.store.remote_key(ref, message_id):
                return key
        # Matching text only narrows the read-only queries. The remote message
        # ID returned for the original send task is what establishes the echo.
        with suppress(TimeoutError):
            async with asyncio.timeout(6):
                for row in self.store.pending_lookups(ref, text):
                    await self.lookup(binding, row["send_key"])
                    if key := self.store.remote_key(ref, message_id):
                        return key
        return None

    async def write(self, frame):
        self.writer.write(wire(frame))
        await self.writer.drain()

    async def publish(self, ref):
        async with self.output:
            if self.failed.is_set() or ref not in self.sent:
                return
            head = self.store.state(ref)["head"]
            for frame in self.store.frames(ref, self.sent[ref], head):
                self.sent[ref] = frame["cursor"]
                await self.write(frame)

    async def open_stream(self, request_id: str, binding: Binding, after: int):
        ref = binding.binding_ref
        if not self.store.state(ref)["floor"] <= after <= self.store.state(ref)["head"]:
            raise DwsError("GAP")
        # A new mandate takes a fresh baseline through sync.head. A reconnect
        # can only use an earlier baseline while the same listener is healthy.
        listener = self.listeners.get(ref)
        if listener is None or not listener.online:
            raise DwsError("GAP")
        async with self.output:
            state = self.store.state(ref)
            head = state["head"]
            if after < state["floor"] or not listener.online:
                raise DwsError("GAP")
            if listener.next_baseline is not None and listener.next_baseline[0] == after:
                listener.baseline = listener.next_baseline[1]
                listener.next_baseline = None
            if listener.baseline is None:
                raise DwsError("GAP")
            await self.write(dict(type="response", id=request_id, ok=True, result={"head": head}))
            for frame in self.store.frames(ref, after, head):
                await self.write(frame)
            self.sent[ref] = head
            await self.write(
                dict(type="event", name="sync.ready", binding_ref=ref, data={"through": head})
            )
        for row in self.store.pending_lookups(ref):
            self.schedule_lookup(listener.binding, row["send_key"])

    async def check_history(self, binding: Binding, rows: list[dict]):
        for row in rows:
            source = row.get("messageId")
            try:
                text = text_message(row, binding)
                sender = row.get("senderId")
                if sender not in (binding.peer_open_id, binding.self_open_id):
                    raise DwsError("UNVERIFIED_MESSAGE")
                await self.record_message(
                    binding, source, sender, text, occurred_at=row.get("createTime")
                )
            except DwsError as error:
                self.break_stream(
                    binding.binding_ref, error.code, source if stable_id(source) else "history"
                )
                raise
        await self.publish(binding.binding_ref)

    async def submit(self, binding: Binding, params: dict):
        ref = binding.binding_ref
        key, text = params.get("send_key"), params.get("text")
        automatic = "auto_start_cursor" in params
        if automatic and (not self.managed or "approved_cursor" in params or "auto_reply_cursor" in params):
            raise DwsError("CONFIRMATION_REQUIRED")
        cursor = params.get("auto_start_cursor" if automatic else "approved_cursor")
        if not stable_id(key) or len(key) > 128 or not isinstance(text, str) or not text.strip():
            raise DwsError("INVALID_ARGUMENT")
        try:
            if len(text.encode("utf-8")) > MAX_FRAME_BYTES:
                raise DwsError("FRAME_TOO_LARGE")
        except UnicodeEncodeError:
            raise DwsError("INVALID_ARGUMENT") from None
        approved = type(cursor) is int and cursor >= 0
        duplicate = self.store.claim(ref, key, text, approved=approved)
        if duplicate is not None:
            return duplicate
        listener = self.listeners.get(ref)
        try:
            async with asyncio.timeout(7):
                self.check_send_position(ref, cursor, listener)
                binding = listener.binding
                await self.client.auth(binding.self_user_id)
                start = listener.baseline
                checks = await asyncio.gather(
                    self.client.conversation(binding),
                    self.client.check_plan(binding, key, text),
                    self.client.history(binding, start, max(start + 1, now_ms())),
                    return_exceptions=True,
                )
                for result in checks:
                    if isinstance(result, BaseException):
                        raise result
                await self.check_history(binding, checks[2])
                self.check_send_position(ref, cursor, listener)
        except (DwsError, TimeoutError) as error:
            code = error.code if isinstance(error, DwsError) else "PREFLIGHT_TIMEOUT"
            result = self.store.save_result(key, "failed_before_accept", reason=code)
            await self.publish(ref)
            return result
        self.store.dispatch(key)
        task = self.start_task(self.dispatch_send(listener, cursor, key, text))
        self.sending[ref] = task
        task.add_done_callback(lambda _task: self.sending.pop(ref, None))
        done, _ = await asyncio.wait({task}, timeout=1.5)
        return task.result() if done else {"state": "unknown"}

    def check_send_position(self, ref, cursor, listener, *, dispatching=False):
        if not dispatching and ref in self.sending:
            raise DwsError("SEND_IN_PROGRESS")
        if (
            self.failed.is_set()
            or listener is None
            or not listener.online
            or listener.baseline is None
            or ref not in self.sent
        ):
            raise DwsError("NOT_READY")
        state = self.store.state(ref)
        if (
            state["head"] != cursor
            or state["acked"] < cursor
            or listener.checking
            or not listener.frames.empty()
        ):
            raise DwsError("STALE_DRAFT")

    async def dispatch_send(self, listener, cursor, key, text):
        binding = listener.binding
        try:
            self.check_send_position(binding.binding_ref, cursor, listener, dispatching=True)
        except DwsError as error:
            result = self.store.save_result(key, "failed_before_accept", reason=error.code)
            await self.publish(binding.binding_ref)
            return result
        try:
            raw = await self.client.send(binding, key, text)
            task_id, remote = send_receipt(raw, binding.conversation_id)
        except DwsError as error:
            state = "failed_before_accept" if error.before_accept else "unknown"
            result = self.store.save_result(key, state, reason=error.code)
        else:
            result = self.store.save_result(
                key, "accepted" if remote else "unknown", task_id=task_id, remote_id=remote
            )
            if task_id and not remote:
                self.schedule_lookup(binding, key)
        await self.publish(binding.binding_ref)
        return result

    def schedule_lookup(self, binding, key):
        if key not in self.polling:
            self.polling.add(key)
            self.start_task(self.poll_receipt(binding, key))

    async def poll_receipt(self, binding, key):
        try:
            for delay in (1, 4, 12, 30):
                await asyncio.sleep(delay)
                result = await self.lookup(binding, key)
                if result["state"] != "unknown":
                    return
        finally:
            self.polling.discard(key)

    async def lookup(self, binding, key):
        if not stable_id(key):
            raise DwsError("INVALID_ARGUMENT")
        row = self.store.delivery(key)
        if row and row["ref"] != binding.binding_ref:
            raise DwsError("KEY_CONFLICT")
        if row and row["state"] == "unknown" and row["task_id"]:
            try:
                await self.client.auth(binding.self_user_id)
                remote = await self.client.lookup(binding, row["task_id"])
            except DwsError as error:
                log.info("DWS receipt remains unknown (%s)", error.code)
            else:
                if remote:
                    self.store.save_result(key, "accepted", remote_id=remote)
                    await self.publish(binding.binding_ref)
        return self.store.result(self.store.delivery(key))

    async def request(self, request_id, method, params):
        if method == "hello":
            result = hello_result(params, receipt_lookup=self.receipt_lookup, contacts=True,
                                  contact_authorization=not self.managed, auto_start=self.managed)
            self.negotiated = True
            return result
        if not self.negotiated:
            raise DwsError("NOT_READY")
        if method == "bindings.list":
            return await self.list_bindings()
        if method == "contacts.authorize":
            if self.managed:
                raise DwsError("UNSUPPORTED")
            if params:
                raise DwsError("INVALID_ARGUMENT")
            if self.authorization.locked():
                raise DwsError("AUTHORIZATION_IN_PROGRESS")
            async with self.authorization:
                await self.client.authorize(self.account.self_user_id)
                await self.directory.invalidate_account_cache()
            return {"authorized": True}
        if method == "contacts.list":
            query = params.get("query", "")
            if (
                not isinstance(query, str)
                or len(query) > 80
                or (query and not query.isprintable())
            ):
                raise DwsError("INVALID_ARGUMENT")
            return await self.directory.list(query.strip())
        if method == "contacts.bind":
            candidate = params.get("contact_ref")
            if not stable_id(candidate):
                raise DwsError("INVALID_ARGUMENT")
            return await self.bind_contact(candidate)
        if method not in {"sync.head", "sync.open", "sync.ack", "send.submit", "send.lookup", "calendar.self_busy"}:
            raise DwsError("UNSUPPORTED")
        ref = params.get("binding_ref")
        if not isinstance(ref, str) or ref not in self.bindings:
            raise DwsError("UNKNOWN_BINDING")
        binding = self.bindings[ref]
        if method == "calendar.self_busy":
            if not self.managed:
                raise DwsError("UNSUPPORTED")
            if set(params) != {"binding_ref", "start", "end"}:
                raise DwsError("INVALID_ARGUMENT")
            await self.client.auth(binding.self_user_id)
            return await self.client.self_busy(params["start"], params["end"])
        if method == "sync.head":
            listener = await self.observe(binding)
            head = self.store.state(ref)["head"]
            if listener.next_baseline is None or listener.next_baseline[0] != head:
                listener.next_baseline = (head, now_ms())
            return {"cursor": head}
        if method == "sync.open":
            after = params.get("after")
            if type(after) is not int or after < 0:
                raise DwsError("INVALID_ARGUMENT")
            await self.open_stream(request_id, binding, after)
            return None
        if method == "sync.ack":
            cursor = params.get("cursor")
            if type(cursor) is not int or not 0 <= cursor <= self.sent.get(ref, -1):
                raise DwsError("INVALID_CURSOR")
            return {"acked": self.store.ack(ref, cursor)}
        if method == "send.lookup":
            return await self.lookup(binding, params.get("send_key"))
        return await self.submit(binding, params)

    async def reply(self, request_id, method, params):
        try:
            result = await self.request(request_id, method, params)
            if result is None:
                return  # sync.open writes the response before replay.
            frame = dict(type="response", id=request_id, ok=True, result=result)
        except DwsError as error:
            if method in ("bindings.list", "contacts.list", "contacts.bind", "contacts.authorize"):
                log.info("DWS %s failed (%s)", method, error.code)
            frame = dict(
                type="response",
                id=request_id,
                ok=False,
                error={"code": error.code, "message": error.code},
            )
        async with self.output:
            await self.write(frame)

    async def read(self, reader):
        while raw := await reader.readline():
            request_id, method, params = read_request(raw)
            if len(self.tasks) > 128:
                raise DwsError("INVALID_FRAME")
            if not self.negotiated:
                await self.reply(request_id, method, params)
            else:
                self.start_task(self.reply(request_id, method, params))

    async def run(self, reader):
        tasks = [asyncio.create_task(self.read(reader)), asyncio.create_task(self.failed.wait())]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            workers = [*tasks, *self.tasks]
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)


async def run(args, bindings, lookup, store):
    client = DwsClient(args.dws, bindings[0].profile)
    version = await client.version()
    if args.check:
        own = await client.self_open_id(bindings[0].self_user_id)
        await asyncio.gather(*(validate_binding(client, binding, own) for binding in bindings))
        print(json.dumps({"ok": True, "dws_version": version, "verified_bindings": len(bindings)}))
        return
    await serve_shim(client, bindings, store, receipt_lookup=lookup)


async def serve_shim(client, bindings, store, *, receipt_lookup: bool, account: Account | None = None):
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=MAX_FRAME_BYTES - 1)
    input_transport, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer
    )
    output_transport, protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout.buffer
    )
    writer = asyncio.StreamWriter(output_transport, protocol, None, loop)
    try:
        shim = Shim(client, bindings, store, writer, receipt_lookup=receipt_lookup, account=account)
        await shim.run(reader)
    finally:
        input_transport.close()
        output_transport.close()


def default_database(config: Path) -> Path:
    home = Path(os.environ.get("GINNO_HOME") or Path.home() / ".ginno").expanduser().resolve()
    binding_config = hashlib.sha256(os.fsencode(config.resolve())).hexdigest()
    return home / "delegated-shims" / binding_config / "dws-shim.sqlite3"


def run_with_ledger(database: Path, serve) -> int:
    with private_file(
        database.with_name(database.name + ".log"), os.O_WRONLY | os.O_APPEND | os.O_CREAT
    ) as fd:
        with os.fdopen(os.dup(fd), "a", encoding="utf-8") as log_file:
            logging.basicConfig(
                stream=log_file, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
            )
            try:
                with Ledger.open(database) as store:
                    asyncio.run(serve(store))
            except _STOP_ERRORS as error:
                log.error("DWS shim stopped (%s)", error_code(error))
                return 1
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dws", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--db", type=Path, help="Ledger path. Defaults to a per-config path under GINNO_HOME.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify version, account and conversations without a listener or send.",
    )
    args = parser.parse_args()
    if not args.dws.is_absolute():
        parser.error("--dws requires an absolute path")
    os.umask(0o077)
    try:
        bindings, lookup = load_config(args.config)
        if args.check:
            asyncio.run(run(args, bindings, lookup, None))
        else:
            database = args.db if args.db is not None else default_database(args.config)
            if args.db is None:
                database.parent.mkdir(parents=True, exist_ok=True)
            return run_with_ledger(database, lambda store: run(args, bindings, lookup, store))
    except _STOP_ERRORS as error:
        summary = error_code(error)
        print(f"DWS shim stopped ({summary})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

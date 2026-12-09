"""Discover single-chat candidates and resolve an explicit selection."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from dws_client import Account, Binding, DwsClient, DwsError, _payload, stable_id

_MAX_RESULTS = 20
_MAX_CANDIDATES = 256
_CANDIDATE_TTL = 600
_SELF_ID_TTL = 120
_RECENT_CACHE_TTL = 300


@dataclass(frozen=True)
class Contact:
    name: str
    peer_id: str | None = None
    detail: str | None = None
    conversation_id: str | None = None


def _label(value: object) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and value.isprintable()
        and len(value) <= 200
    )


class ContactDirectory:
    def __init__(self, client: DwsClient, account: Account):
        self.client = client
        self.account = account
        self.candidates: dict[str, tuple[float, Contact]] = {}
        self._identity: tuple[str, float] | None = None
        self._identity_lock = asyncio.Lock()
        self._recent_cache: tuple[float, list[Contact]] | None = None

    async def self_open_id(self) -> str:
        async with self._identity_lock:
            if self._identity and time.monotonic() < self._identity[1]:
                await self.client.auth(self.account.self_user_id)
                return self._identity[0]
            identity = await self.client.self_open_id(self.account.self_user_id)
            self._identity = (identity, time.monotonic() + _SELF_ID_TTL)
            return identity

    async def invalidate_account_cache(self) -> None:
        async with self._identity_lock:
            self._identity = None
            self._recent_cache = None

    async def list(self, query: str):
        cached_until = None
        try:
            await self.client.auth(self.account.self_user_id)
            if query:
                contacts = await self.search(query)
            else:
                contacts, cached_until = await self._recent_contacts()
        except DwsError as error:
            if error.code in ("AUTH_REQUIRED", "UNKNOWN_BINDING"):
                await self.invalidate_account_cache()
            raise
        now = time.monotonic()
        self.candidates = {key: row for key, row in self.candidates.items() if row[0] > now}
        results = []
        expires = cached_until if cached_until is not None else now + _CANDIDATE_TTL
        for contact in contacts[:_MAX_RESULTS]:
            ref = uuid4().hex
            self.candidates[ref] = (expires, contact)
            candidate: dict[str, str | bool | None] = {
                "contact_ref": ref,
                "peer_label": contact.name,
                "account_label": self.account.account_label,
                "detail": contact.detail,
            }
            if cached_until is not None:
                candidate["cached"] = True
            results.append(candidate)
        while len(self.candidates) > _MAX_CANDIDATES:
            del self.candidates[next(iter(self.candidates))]
        return {"contacts": results}

    async def search(self, query: str) -> list[Contact]:
        raw = await self.client.json("contact", "user", "search", f"--query={query}")
        rows = _payload(raw, "result", "users")
        users = rows.get("result", rows.get("users"))
        if isinstance(users, dict):
            users = users.get("users")
        if not isinstance(users, list):
            raise DwsError("UNVERIFIED_DWS_RESPONSE")
        contacts = {}
        for row in users:
            if not isinstance(row, dict):
                continue
            staff, peer, name = row.get("userId"), row.get("openDingTalkId"), row.get("name")
            if (
                stable_id(staff)
                and staff != self.account.self_user_id
                and stable_id(peer)
                and peer != self.account.self_open_id
                and _label(name)
            ):
                contacts.setdefault(peer, Contact(name, peer_id=peer, detail=staff))
        exact = [contact for contact in contacts.values() if contact.detail == query]
        return exact if exact or query.isdecimal() else list(contacts.values())

    async def _recent_contacts(self) -> tuple[list[Contact], float | None]:
        try:
            contacts = await self.recent()
        except DwsError as error:
            snapshot = self._recent_cache
            if (
                error.code not in ("DWS_TIMEOUT", "DWS_NETWORK_UNAVAILABLE")
                or snapshot is None
                or snapshot[0] <= time.monotonic()
            ):
                raise
            expires, contacts = snapshot
            return contacts, expires
        self._recent_cache = (time.monotonic() + _RECENT_CACHE_TTL, contacts[:_MAX_RESULTS]) if contacts else None
        return contacts, None

    async def recent(self) -> list[Contact]:
        end = datetime.now(timezone.utc).replace(microsecond=0)
        try:
            contacts = await self._recent_window(end, timedelta(hours=2))
        except DwsError as error:
            if error.code != "HISTORY_INCOMPLETE":
                raise
            return await self._recent_window(end, timedelta(minutes=30))
        return contacts or await self._recent_window(end, timedelta(hours=24))

    async def _recent_window(self, end: datetime, lookback: timedelta) -> list[Contact]:
        raw = await self.client.json(
            "chat",
            "+recent-conversations",
            "--start",
            (end - lookback).isoformat(),
            "--end",
            end.isoformat(),
            "--limit",
            "100",
            "--page-limit",
            "16",
            "--page-delay",
            "0",
            "--total-timeout",
            "8",
            timeout=11,
        )
        result = _payload(raw, "conversations")
        rows = result["conversations"]
        if result.get("complete") is not True or not isinstance(rows, list):
            raise DwsError("HISTORY_INCOMPLETE")
        contacts = {}
        for row in rows:
            if not isinstance(row, dict) or row.get("type") != "direct":
                continue
            cid, name, when = (
                row.get("conversationId"),
                row.get("name"),
                row.get("latestMessageTime"),
            )
            if stable_id(cid) and _label(name):
                contacts.setdefault(
                    cid,
                    Contact(name, conversation_id=cid, detail=when if _label(when) else None),
                )
        return sorted(contacts.values(), key=lambda row: row.detail or "", reverse=True)

    async def resolve(self, ref: str, bindings: list[Binding]) -> tuple[Contact, str, str]:
        candidate = self.candidates.get(ref)
        if candidate is None or candidate[0] <= time.monotonic():
            raise DwsError("CONTACT_EXPIRED")
        contact = candidate[1]
        self_id = await self.self_open_id()
        if self.account.self_open_id not in (None, self_id):
            raise DwsError("CONTACT_UNVERIFIED")
        if contact.peer_id:
            if contact.peer_id == self_id:
                raise DwsError("CONTACT_UNVERIFIED")
            try:
                cid = await self.client.conversation_id(contact.peer_id)
            except DwsError as error:
                if error.code != "UNKNOWN_BINDING":
                    raise
                raise DwsError("CONTACT_UNVERIFIED") from None
            return contact, cid, self_id
        # The recent-conversation projection provides a title and a conversation
        # ID, but no peer ID. Only a matching direct conversation proves identity.
        known = next(
            (row for row in bindings if row.conversation_id == contact.conversation_id), None
        )
        if known:
            matches = [Contact(known.peer_label, peer_id=known.peer_open_id)]
        else:
            matches = await self.search(contact.name)
            exact = [row for row in matches if row.name == contact.name]
            matches = exact or matches
        matches = [row for row in matches if row.peer_id != self_id]
        if not 1 <= len(matches) <= 8:
            raise DwsError("CONTACT_UNVERIFIED")
        ids = await asyncio.gather(
            *(self.client.conversation_id(row.peer_id) for row in matches),
            return_exceptions=True,
        )
        verified = [row for row, cid in zip(matches, ids) if cid == contact.conversation_id]
        if len(verified) == 1:
            return verified[0], contact.conversation_id, self_id
        if not verified:
            # A lookup that could not run does not prove the candidate belongs to another chat.
            failures = [result for result in ids if isinstance(result, BaseException)
                        and not (isinstance(result, DwsError) and result.code == "UNKNOWN_BINDING")]
            if failures:
                authorization = next((error for error in failures
                                      if isinstance(error, DwsError) and error.code == "AUTH_REQUIRED"), None)
                raise authorization or failures[0]
        raise DwsError("CONTACT_UNVERIFIED")

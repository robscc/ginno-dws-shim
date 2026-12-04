"""Private per-instance cursors, inbox and send ledger."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path

from dws_client import Binding, DwsError, MAX_FRAME_BYTES


def wire(frame: dict) -> bytes:
    raw = (
        json.dumps(frame, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
            "utf-8"
        )
        + b"\n"
    )
    if len(raw) > MAX_FRAME_BYTES:
        raise DwsError("FRAME_TOO_LARGE")
    return raw


@contextmanager
def private_file(path: Path, flags: int = os.O_RDONLY):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise DwsError("INSECURE_LOCAL_FILE")
        yield fd
    finally:
        os.close(fd)


_SCHEMA = """
CREATE TABLE IF NOT EXISTS dws_bindings (
    ref TEXT PRIMARY KEY, identity TEXT NOT NULL, head INTEGER NOT NULL DEFAULT 0,
    floor INTEGER NOT NULL DEFAULT 0, acked INTEGER NOT NULL DEFAULT 0,
    observing INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS dws_contacts (
    ref TEXT PRIMARY KEY REFERENCES dws_bindings(ref), profile TEXT NOT NULL, contact TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dws_events (
    ref TEXT NOT NULL REFERENCES dws_bindings(ref), cursor INTEGER NOT NULL,
    event_id TEXT NOT NULL, name TEXT NOT NULL, data TEXT NOT NULL, source_event TEXT,
    PRIMARY KEY (ref, cursor), UNIQUE (ref, event_id)
);
CREATE TABLE IF NOT EXISTS dws_gaps (
    ref TEXT NOT NULL, source TEXT NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY (ref, source, reason)
);
CREATE TABLE IF NOT EXISTS dws_outbox (
    send_key TEXT PRIMARY KEY, ref TEXT NOT NULL REFERENCES dws_bindings(ref),
    text TEXT NOT NULL, state TEXT NOT NULL, task_id TEXT, remote_id TEXT, reason TEXT
);
"""


class Ledger:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript(_SCHEMA)
        with db:
            # An interrupted preparation cannot have reached the write call.
            db.execute(
                "UPDATE dws_outbox SET state='failed_before_accept', reason='SHIM_RESTARTED' WHERE state='preparing'"
            )
            db.execute("UPDATE dws_outbox SET state='unknown' WHERE state='dispatching'")
            # Reserve one cursor for every unprovable upstream interval. An old
            # host cursor and the next explicitly captured baseline differ even
            # when the listener received no messages before it stopped.
            db.execute(
                "UPDATE dws_bindings SET floor=head+1, head=head+1, observing=0 WHERE observing=1"
            )

    @classmethod
    @contextmanager
    def open(cls, path: Path):
        lock = path.with_name(path.name + ".lock")
        with private_file(lock, os.O_RDWR | os.O_CREAT) as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise DwsError("DATABASE_IN_USE") from None
            with private_file(path, os.O_RDWR | os.O_CREAT):
                pass
            db = sqlite3.connect(path)
            try:
                yield cls(db)
            finally:
                db.close()

    def register(self, binding: Binding):
        with self.db:
            self._register(binding)

    def _register(self, binding: Binding):
        identity = json.dumps(binding.identity(), separators=(",", ":"))
        self.db.execute(
            "INSERT OR IGNORE INTO dws_bindings(ref,identity) VALUES (?,?)",
            (binding.binding_ref, identity),
        )
        if self.state(binding.binding_ref)["identity"] != identity:
            raise DwsError("UNKNOWN_BINDING")

    def save_contact(self, binding: Binding):
        with self.db:
            self._register(binding)
            self.db.execute(
                "INSERT INTO dws_contacts VALUES (?,?,?)",
                (
                    binding.binding_ref,
                    binding.profile,
                    json.dumps(asdict(binding), ensure_ascii=False),
                ),
            )

    def contacts(self, profile: str) -> list[Binding]:
        rows = self.db.execute(
            "SELECT contact FROM dws_contacts WHERE profile=? ORDER BY rowid", (profile,)
        )
        return [Binding(**json.loads(row["contact"])) for row in rows]

    def state(self, ref: str):
        return self.db.execute("SELECT * FROM dws_bindings WHERE ref=?", (ref,)).fetchone()

    def observe(self, ref: str):
        with self.db:
            self.db.execute("UPDATE dws_bindings SET observing=1 WHERE ref=?", (ref,))

    def gap(self, ref: str, code: str, source: str):
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO dws_gaps VALUES (?,?,?)", (ref, source, code))
            self.db.execute(
                "UPDATE dws_bindings SET floor=head+1, head=head+1, observing=0 "
                "WHERE ref=? AND observing=1",
                (ref,),
            )

    def ack(self, ref: str, cursor: int) -> int:
        with self.db:
            return self.db.execute(
                "UPDATE dws_bindings SET acked=max(acked,?) WHERE ref=? RETURNING acked",
                (cursor, ref),
            ).fetchone()[0]

    def frames(self, ref: str, after: int, through: int):
        rows = self.db.execute(
            "SELECT * FROM dws_events WHERE ref=? AND cursor>? AND cursor<=? ORDER BY cursor",
            (ref, after, through),
        )
        for row in rows:
            yield dict(
                type="event",
                name=row["name"],
                binding_ref=ref,
                cursor=row["cursor"],
                event_id=row["event_id"],
                data=json.loads(row["data"]),
            )

    def _append(
        self, ref: str, event_id: str, name: str, data: dict, source_event: str | None = None
    ):
        row = self.db.execute(
            "SELECT data FROM dws_events WHERE ref=? AND event_id=?", (ref, event_id)
        ).fetchone()
        if row is not None:
            previous = json.loads(row["data"])
            if previous.get("text") != data.get("text") or (previous.get("author") == "peer") != (
                data.get("author") == "peer"
            ):
                raise DwsError("EVENT_CONFLICT")
            if source_event:
                self.db.execute(
                    "UPDATE dws_events SET source_event=coalesce(source_event, ?) WHERE ref=? AND event_id=?",
                    (source_event, ref, event_id),
                )
            return
        cursor = self.db.execute(
            "UPDATE dws_bindings SET head=head+1 WHERE ref=? RETURNING head", (ref,)
        ).fetchone()[0]
        frame = dict(
            type="event", name=name, binding_ref=ref, cursor=cursor, event_id=event_id, data=data
        )
        wire(frame)
        self.db.execute(
            "INSERT INTO dws_events VALUES (?,?,?,?,?,?)",
            (ref, cursor, event_id, name, json.dumps(data, ensure_ascii=False), source_event),
        )

    def message(self, ref: str, message_id: str, data: dict, source_event: str | None):
        with self.db:
            # Store only the author classification and body in the replay payload.
            # Stable sender matching is performed against the binding before insert.
            self._append(ref, "dws:msg:" + message_id, "message", data, source_event)

    def has_message(self, ref: str, message_id: str) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM dws_events WHERE ref=? AND event_id=?",
                (ref, "dws:msg:" + message_id),
            ).fetchone()
            is not None
        )

    def claim(self, ref: str, key: str, text: str, *, approved: bool):
        row = self.delivery(key)
        if row:
            if row["ref"] != ref or row["text"] != text:
                raise DwsError("KEY_CONFLICT")
            return self.result(row)
        if not approved:
            return {"state": "failed_before_accept", "reason_code": "CONFIRMATION_REQUIRED"}
        with self.db:
            self.db.execute(
                "INSERT INTO dws_outbox(send_key,ref,text,state) VALUES (?,?,?,'preparing')",
                (key, ref, text),
            )
        return None

    def dispatch(self, key: str):
        with self.db:
            self.db.execute(
                "UPDATE dws_outbox SET state='dispatching' WHERE send_key=? AND state='preparing'",
                (key,),
            )

    def delivery(self, key: str):
        return self.db.execute("SELECT * FROM dws_outbox WHERE send_key=?", (key,)).fetchone()

    def remote_key(self, ref: str, remote_id: str) -> str | None:
        row = self.db.execute(
            "SELECT send_key FROM dws_outbox WHERE ref=? AND remote_id=? AND state='accepted'",
            (ref, remote_id),
        ).fetchone()
        return row["send_key"] if row else None

    @staticmethod
    def result(row) -> dict:
        if row is None or row["state"] in ("preparing", "dispatching", "unknown"):
            return {"state": "unknown"}
        result = {"state": row["state"]}
        if row["remote_id"]:
            result["remote_id"] = row["remote_id"]
        if row["reason"]:
            result["reason_code"] = row["reason"]
        return result

    def save_result(
        self, key: str, state: str, *, task_id=None, remote_id=None, reason=None
    ) -> dict:
        row = self.delivery(key)
        if row["state"] in ("accepted", "failed_before_accept"):
            return self.result(row)
        result = {"state": state}
        if remote_id:
            result["remote_id"] = remote_id
        if reason and state != "unknown":
            result["reason_code"] = reason
        with self.db:
            self.db.execute(
                "UPDATE dws_outbox SET state=?, task_id=coalesce(task_id,?), remote_id=?, reason=? "
                "WHERE send_key=?",
                (state, task_id, remote_id, reason, key),
            )
            if state != "unknown":
                self._append(
                    row["ref"],
                    f"dws:ack:{key}:{state}",
                    "send.receipt",
                    {"send_key": key, **result},
                )
        return result

    def pending_lookups(self, ref: str, text: str | None = None):
        return self.db.execute(
            "SELECT send_key FROM dws_outbox WHERE ref=? AND state='unknown' AND task_id IS NOT NULL "
            "AND (? IS NULL OR text=?)",
            (ref, text, text),
        ).fetchall()

"""Bounded samples of the work done by an enrichment, in input order."""

import heapq
import json
import random
from contextvars import ContextVar
from dataclasses import dataclass

from datasette.utils import decode_write_json_cell

CREATE_ACTIVITY_TABLE_SQL = """
create table if not exists _enrichment_activity (
    job_id integer primary key references _enrichment_jobs(id) on delete cascade,
    data text not null
)
"""

SAMPLE_SIZE = 100
RECENT_SIZE = 10
ERROR_SIZE = 10

# Several jobs may share an enrichment instance. Scope log_error() and
# self.activity() to the task that is currently running enrich_batch().
current_batch = ContextVar("enrichment_activity", default=None)


def _clip(value, length=160):
    text = str(value)
    return " ".join(text[:length].split()) + ("…" if len(text) > length else "")


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def _key(values):
    return tuple(decode_write_json_cell(value) for value in values)


@dataclass
class Entry:
    seq: int
    priority: float
    key: str = ""
    message: str = ""
    error: bool = False


class Activity:
    """One random entry per consecutive block, plus recent rows and errors."""

    def __init__(self, data=None):
        saved = json.loads(data) if data else {}
        self.sample = [Entry(**item) for item in saved.get("sample", [])]
        self.recent = [Entry(**item) for item in saved.get("recent", [])]
        self.errors = [Entry(**item) for item in saved.get("errors", [])]

    def entries(self):
        entries = {e.seq: e for e in self.sample + self.recent + self.errors}
        return [entries[n] for n in sorted(entries)]

    def since(self, seq):
        """Spread a fast burst across the refresh, always ending on the latest row."""
        entries = [e for e in self.entries() if e.seq > seq]
        if len(entries) <= RECENT_SIZE:
            return entries
        # Select the last available row at each interval. Gaps in the saved
        # sample may span several intervals, so fill spare slots from the tail.
        width = (entries[-1].seq - seq) / RECENT_SIZE
        selected = {}
        for e in entries:
            selected[int((e.seq - seq - 1) / width)] = e
        result = {e.seq: e for e in selected.values()}
        for e in reversed(entries):
            if len(result) >= RECENT_SIZE:
                break
            result[e.seq] = e
        return [result[n] for n in sorted(result)]

    def save(self, conn, job_id):
        conn.execute(
            "insert or replace into _enrichment_activity (job_id, data) values (?, ?)",
            (job_id, json.dumps(vars(self), default=vars, separators=(",", ":"))),
        )

    def add(self, entries):
        # Double block width when 100 blocks would overflow. The smallest
        # random priority in a pair of blocks is a uniform sample of their
        # union. This also works for partial blocks and across job restarts.
        width = 1 << ((entries[-1].seq - 1) // SAMPLE_SIZE).bit_length()
        blocks = {}
        for entry in self.sample + entries:
            block = (entry.seq - 1) // width
            if block not in blocks or entry.priority < blocks[block].priority:
                blocks[block] = entry
        self.sample = list(blocks.values())
        self.errors = heapq.nsmallest(
            ERROR_SIZE,
            self.errors + [e for e in entries if e.error],
            key=lambda e: e.priority,
        )
        self.recent = (self.recent + entries)[-RECENT_SIZE:]


class BatchActivity:
    """Callback passed to enrich_batch. Publish results only once it returns."""

    def __init__(self, job_id, rows, pks):
        self.job_id = job_id
        self.pks = pks
        # Plugins can change the input dictionaries in place.
        self.before = [(id(row), row.copy()) for row in rows]
        self.messages = {}
        self.errors = set()

    def __call__(self, row, message):
        self.messages[id(row)] = message

    def log_errors(self, ids):
        for key in ids:
            self.errors.add(_key(key if isinstance(key, (list, tuple)) else (key,)))

    async def finish(self, db, table, activity, offset):
        keys = [_key(row.get(pk) for pk in self.pks) for _, row in self.before]
        activity.add(
            [
                Entry(seq, random.random(), error=key in self.errors)
                for seq, key in enumerate(keys, offset + 1)
            ]
        )
        # Only read back rows that will actually be displayed or saved.
        compare = {}
        for entry in activity.entries():
            if entry.seq <= offset:
                continue
            index = entry.seq - offset - 1
            row_id, row = self.before[index]
            key = keys[index]
            entry.key = _clip(
                ", ".join(
                    "0x" + v[:20].hex() if isinstance(v, bytes) else _clip(v, 60)
                    for v in key
                ),
                80,
            )
            if entry.error:
                entry.message = "Error"
            elif row_id in self.messages:
                entry.message = _clip(self.messages[row_id])
            else:
                entry.message = "Processed"
                if None not in key:
                    compare[key] = (row, entry)
        if compare:
            await self._compare(db, table, compare)

    async def _compare(self, db, table, compare):
        # Look up by key even when an enrichment changed a filtered column.
        keys = ", ".join(map(_quote, self.pks))
        group = "({})".format(", ".join("?" for _ in self.pks))
        values = ", ".join([group] * len(compare))
        rows = await db.execute(
            f"select {keys}, * from {_quote(table)} where ({keys}) in (values {values})",
            [value for key in compare for value in key],
        )
        for row in rows:
            key = tuple(row[pk] for pk in self.pks)
            if key not in compare:
                continue
            before, entry = compare.pop(key)
            changed = []
            for column, value in dict(row).items():
                if decode_write_json_cell(before.get(column)) != value:
                    changed.append(column)
            entry.message = (
                _clip("Changed " + ", ".join(changed))
                if changed
                else "No change to this row"
            )
        for _, entry in compare.values():
            entry.message = "Row no longer at this key"

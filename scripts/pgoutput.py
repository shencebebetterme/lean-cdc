"""Strict protocol-v1 pgoutput decoder for the single published inventory table.

Consume bytea from the logical slot SQL interface, without an XLogData envelope.
All offsets remain native uint64 end LSNs until the recording boundary.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
import struct

Row = tuple[int, int, int]
Change = tuple[Row | None, Row | None]
SCHEMA = (("tenant", 23), ("sku", 23), ("units", 20))  # int4, int4, int8


@dataclass(frozen=True)
class Transaction:
    xid: int
    end: int
    changes: tuple[Change, ...]


def need(test, message):
    if not test:
        raise ValueError(message)


class Message:
    def __init__(self, content: bytes):
        self.data = content
        self.pos = 0

    def read(self, n):
        end = self.pos + n
        need(end <= len(self.data), "truncated pgoutput")
        self.pos, start = end, self.pos
        return self.data[start:end]

    def uint(self, width):
        return int.from_bytes(self.read(width), "big")

    def name(self):
        end = self.data.find(b"\0", self.pos)
        need(end >= 0, "unterminated pgoutput string")
        return self.read(end - self.pos + 1)[:-1].decode("utf-8")

    def relation(self):
        oid = self.uint(4)
        need((self.name(), self.name()) == ("public", "inventory"), "unexpected relation")
        need(self.read(1) == b"f", "need REPLICA IDENTITY FULL")
        need(self.uint(2) == len(SCHEMA), "inventory column count")
        for column in SCHEMA:
            need(self.uint(1) in (0, 1), "unknown column flag")
            need((self.name(), self.uint(4)) == column, "inventory schema changed")
            need(self.uint(4) == 0xffffffff, "expected typmod -1")
        return oid

    def row(self, marker) -> Row:
        need(self.read(1) == marker and self.uint(2) == 3, "expected full tuple")
        fields = []
        for limit in (2**31, 65536, 2**63):
            need(self.read(1) == b"t", "expected text field")
            raw = self.read(self.uint(4))
            need(re.fullmatch(rb"0|[1-9][0-9]{0,18}", raw), "invalid field")
            value = int(raw)
            need(value < limit, "field out of range")
            fields.append(value)
        return tuple(fields)


def decode(messages) -> list[Transaction]:
    """Reject other relations, unsupported event types and partial transactions."""
    out = []
    oid = begin = None
    changes = []
    for content in messages:
        m = Message(content)
        kind = m.read(1)
        if kind == b"B":
            need(begin is None, "nested BEGIN")
            begin = struct.unpack("!QQI", m.read(20))
            changes = []
        else:
            need(begin is not None, "message outside BEGIN")
            if kind == b"R":
                relation = m.relation()
                need(oid is None or oid == relation, "relation identity changed")
                oid = relation
            elif kind in (b"I", b"U", b"D"):
                need(m.uint(4) == oid, "unknown relation ID")
                old = None if kind == b"I" else m.row(b"O")
                new = None if kind == b"D" else m.row(b"N")
                changes.append((old, new))
            elif kind == b"C":
                flags, commit, end, stamp = struct.unpack("!BQQQ", m.read(25))
                need(flags == 0 and (commit, stamp) == begin[:2], "mismatched COMMIT")
                need(commit < end and (not out or out[-1].end <= commit), "unordered WAL")
                need(changes, "empty transaction")
                out.append(Transaction(begin[2], end, tuple(changes)))
                begin = None
            else:
                raise ValueError(f"unsupported pgoutput tag {kind!r}")
        need(m.pos == len(content), "trailing pgoutput bytes")
    need(begin is None, "incomplete transaction")
    return out

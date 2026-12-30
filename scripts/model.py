"""Strict recording schema, diagnostics, and closed Lean terms for CDC.lean."""
from verify import array, fields, integer, require

FORMAT = "pgoutput-inventory-v1"
ROWS, COMMITS, CHANGES, SESSIONS, DELIVERIES = 16, 12, 48, 12, 24


def row(r):
    tenant, sku, units = array(r, 3, 3)
    integer(tenant, 0, 2**31-1)
    integer(sku, 0, 65535)
    integer(units)


def table(rows):
    for r in array(rows, 0, ROWS):
        row(r)


def cut(c):
    fields(c, "cursor", "rows")
    integer(c["cursor"])
    for pair in array(c["rows"], 0, ROWS):
        key, units = array(pair, 2, 2)
        integer(key)
        integer(units)


def validate(t):
    fields(t, "format", "initial", "bootstrap", "commits", "sessions")
    require(t["format"] == FORMAT, f"expected {FORMAT}")
    table(t["initial"])
    cut(t["bootstrap"])
    changes = deliveries = 0
    for tx in array(t["commits"], 0, COMMITS):
        fields(tx, "changes", "source")
        table(tx["source"])
        for c in array(tx["changes"], 0, CHANGES):
            for image in fields(c, "old", "new").values():
                if image is not None:
                    row(image)
            changes += 1
    require(changes <= CHANGES, "too many changes")
    for s in array(t["sessions"], 0, SESSIONS):
        fields(s, "start", "confirmed", "deliveries")
        integer(s["start"])
        integer(s["confirmed"])
        for d in array(s["deliveries"], 0, DELIVERIES):
            fields(d, "commit", "writes", "cut")
            integer(d["commit"])
            integer(d["writes"])
            cut(d["cut"])
            deliveries += 1
    require(deliveries <= DELIVERIES, "too many deliveries")


def history_ok(t):
    # Rebuild a composite-key SQL table from full before/after images.
    state = {(a, b): c for a, b, c in t["initial"]}

    def observed():
        return [[a, b, state[a, b]] for a, b in sorted(state)]

    if observed() != t["initial"]:
        return False
    for tx in t["commits"]:
        if not tx["changes"]:
            return False
        for c in tx["changes"]:
            old, new = c["old"], c["new"]
            if old is None and new is None:
                return False
            if old is not None and state.pop(tuple(old[:2]), None) != old[2]:
                return False
            if new is not None:
                k = tuple(new[:2])
                if k in state:
                    return False
                state[k] = new[2]
        if observed() != tx["source"]:
            return False
    return True


def sessions_ok(t):
    ack = 0
    for s in t["sessions"]:
        commits = [d["commit"] for d in s["deliveries"]]
        if s["start"] != ack or not commits or commits != list(range(ack+1, ack+len(commits)+1)):
            return False
        if not ack <= s["confirmed"] <= commits[-1]:
            return False
        ack = s["confirmed"]
    return ack == len(t["commits"])


def writes(tx):
    # One checkpoint write, and one write per change plus an erase for a key move.
    return 1 + len(tx["changes"]) + sum(
        c["old"] is not None and c["new"] is not None and c["old"][:2] != c["new"][:2]
        for c in tx["changes"])


def delivery_list(t):
    return [d for s in t["sessions"] for d in s["deliveries"]]


def audit(t):
    validate(t)
    source = [t["initial"]] + [c["source"] for c in t["commits"]]
    n = len(source)-1
    events = delivery_list(t)
    ranks = [0]
    effects, bad_writes = [], []
    coverage = True
    for index, d in enumerate(events, 1):
        commit, previous = d["commit"], ranks[-1]
        ranks.append(max(previous, commit))
        if not 1 <= commit <= n or commit > previous+1:
            coverage = False
        expected = 0 if commit <= previous else (writes(t["commits"][commit-1]) if commit <= n else 1)
        if d["writes"] != expected:
            bad_writes.append(index)
        if d["writes"]:
            effects.append(commit)

    def wanted(rank):
        data = source[rank] if rank <= n else []
        return dict(cursor=rank, rows=[[a*65536 + b, c] for a, b, c in data])

    cuts = [t["bootstrap"]] + [d["cut"] for d in events]
    bad_cuts = [i for i, rank in enumerate(ranks) if cuts[i] != wanted(rank)]
    checks = dict(source=history_ok(t), slots=sessions_ok(t), coverage=coverage and ranks[-1] == n,
                  cuts=not bad_cuts, writes=not bad_writes)
    conflict = None
    if bad_cuts:
        i = bad_cuts[0]
        expected, actual = wanted(ranks[i]), cuts[i]
        conflict = dict(delivery=i, expected=expected, observed=actual,
                        sameCount=len(actual["rows"]) == len(expected["rows"]),
                        sameTotal=sum(v for _, v in actual["rows"]) == sum(v for _, v in expected["rows"]))
    return dict(accepted=all(checks.values()), failed=[k for k in checks if not checks[k]],
                arrivals=[d["commit"] for d in events], writes=[d["writes"] for d in events],
                effects=effects, badCuts=bad_cuts, badWrites=bad_writes, firstConflict=conflict,
                finalMatches=cuts[-1] == wanted(n))


def seq(items, render=str):
    return "[" + ", ".join(map(render, items)) + "]"


def pair(xs):
    return "⟨" + ", ".join(map(str, xs)) + "⟩"


def optional(image):
    return "none" if image is None else "some " + pair(image)


def change(c):
    return f'⟨{optional(c["old"])}, {optional(c["new"])}⟩'


def commit(tx):
    return f'⟨{seq(tx["changes"], change)}, {seq(tx["source"], pair)}⟩'


def snapshot(s):
    return f'⟨{s["cursor"]}, {seq(s["rows"], pair)}⟩'


def delivery(d):
    return f'⟨{d["commit"]}, {snapshot(d["cut"])}, {d["writes"]}⟩'


def session(s):
    return f'⟨{s["start"]}, {s["confirmed"]}, {seq(s["deliveries"], delivery)}⟩'


def sample(t):
    # Only validated integers and fixed constructors enter the term.
    return f"""def sample : CDC.Trace where
  initial := {seq(t["initial"], pair)}
  bootstrap := {snapshot(t["bootstrap"])}
  commits := {seq(t["commits"], commit)}
  sessions := {seq(t["sessions"], session)}
"""


def boolean(b):
    return "true" if b else "false"


def issue(data):
    r = audit(data)
    failed = r["failed"]
    body = f"""import CDC
set_option maxRecDepth 65536
set_option maxHeartbeats 20000000
namespace Replay

{sample(data)}
theorem observations :
    CDC.auditSource sample.initial sample.commits = {boolean("source" not in failed)} ∧
    CDC.auditSlots sample.commits.length 0 sample.sessions = {boolean("slots" not in failed)} ∧
    CDC.auditRanks sample.commits.length 0 sample.events = {boolean("coverage" not in failed)} ∧
    sample.events.map CDC.Delivery.commit = {seq(r["arrivals"])} ∧
    sample.events.map CDC.Delivery.writes = {seq(r["writes"])} ∧
    CDC.effects sample.events = {seq(r["effects"])} ∧
    sample.badCuts = {seq(r["badCuts"])} ∧
    sample.badWrites = {seq(r["badWrites"])} ∧
    (CDC.observed sample.bootstrap sample.events == sample.expected sample.commits.length) =
      {boolean(r["finalMatches"])} := by decide +kernel
"""
    if r["accepted"]:
        body += """
theorem checked : CDC.check sample = true := by decide +kernel

theorem result : CDC.Valid sample := CDC.sound checked

theorem once : CDC.effects sample.events = List.range' 1 sample.commits.length := result.once

theorem everyCut (i : Nat) : sample.cutAt i = sample.expected (sample.rankAt i) :=
  result.atIndex i
"""
    else:
        body += """
theorem rejected : CDC.check sample = false := by decide +kernel
"""
        if (c := r["firstConflict"]) is not None:
            body += f"""
def index : Nat := {c["delivery"]}
def observed := sample.cutAt index
def expected := sample.expected (sample.rankAt index)

theorem conflict :
    sample.badCuts.head? = some index ∧
    observed = {snapshot(c["observed"])} ∧
    expected = {snapshot(c["expected"])} ∧
    (observed.rows.length == expected.rows.length) = {boolean(c["sameCount"])} ∧
    (observed.total == expected.total) = {boolean(c["sameTotal"])} := by decide +kernel

theorem diverged : observed ≠ expected := by decide +kernel

theorem refuted : ¬ CDC.Valid sample := fun h => diverged (h.atIndex index)
"""
        else:
            body += """
theorem refuted : ¬ CDC.Valid sample := by
  intro ok
  have yes := CDC.complete ok
  rw [rejected] at yes
  contradiction
"""
        if r["effects"] != list(range(1, len(data["commits"])+1)):
            body += """
theorem effectsRefute : ¬ CDC.Valid sample := by
  intro ok
  have unexpected : CDC.effects sample.events ≠ List.range' 1 sample.commits.length :=
    by decide +kernel
  exact unexpected ok.once
"""
    return r, body + "\nend Replay\n"

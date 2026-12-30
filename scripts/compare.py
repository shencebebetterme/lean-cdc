"""Align independent replication runs by the covered source prefix."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from model import boolean, delivery_list
from verify import MAX_INPUT, ROOT, _read, replay, require


def wrap(namespace, source):
    lines = source.decode().splitlines()
    require(lines[1] == "import CDC", "unexpected certificate layout")
    return "\n".join([f"namespace {namespace}", lines[0], *lines[2:], f"end {namespace}"])


def timeline(t):
    rank = 0
    yield rank, t["bootstrap"]
    for d in delivery_list(t):
        rank = max(rank, d["commit"])
        yield rank, d["cut"]


def compare(reference, candidate):
    left, a = replay(reference)
    require(left["accepted"], "reference failed verification")
    right, b = replay(candidate)
    x, y = map(json.loads, (reference, candidate))
    require(x["initial"] == y["initial"] and x["commits"] == y["commits"],
            "expected the same snapshot and publication")

    before = list(timeline(x))
    after = list(timeline(y))
    # Choose the first disagreement, even if a later delivery repairs it.
    by_rank = {}
    for i, (rank, cut) in enumerate(before):
        by_rank.setdefault(rank, (i, cut))
    mismatch = None
    for j, (rank, cut) in enumerate(after):
        if rank in by_rank and by_rank[rank][1] != cut:
            mismatch = dict(reference=by_rank[rank][0], candidate=j, commit=rank)
            break
    same_end = before[-1][1] == after[-1][1]
    source = f"""import CDC
{wrap("Before", a)}

{wrap("After", b)}

namespace Comparison

def a := Before.Replay.sample
def b := After.Replay.sample

theorem initial : a.initial = b.initial := by decide +kernel
theorem publication : a.commits = b.commits := by decide +kernel
theorem terminal :
    (CDC.observed a.bootstrap a.events == CDC.observed b.bootstrap b.events) =
      {boolean(same_end)} := by decide +kernel
"""
    if right["accepted"]:
        source += """
theorem agree (i j : Nat) (h : a.rankAt i = b.rankAt j) : a.cutAt i = b.cutAt j :=
  Before.Replay.result.compare After.Replay.result initial publication h
"""
    elif mismatch:
        i, j, rank = mismatch.values()
        source += f"""
theorem samePrefix : a.rankAt {i} = {rank} ∧ b.rankAt {j} = {rank} := by decide +kernel

theorem different : a.cutAt {i} ≠ b.cutAt {j} := by decide +kernel

theorem refuteCandidate : ¬ CDC.Valid b := fun ok =>
  different (Before.Replay.result.compare ok initial publication
    (samePrefix.1.trans samePrefix.2.symm))
"""
    source += "\nend Comparison\n"
    proc = subprocess.run(
        ["lake", "env", "lean", "--trust=0", "-s64000", "-DwarningAsError=true", "--stdin"],
        input=source.encode(), cwd=ROOT, timeout=180, capture_output=True,
        env={**os.environ, "LEAN_NUM_THREADS": os.environ.get("LEAN_NUM_THREADS", "4")},
    )
    require(proc.returncode == 0, "comparison failed: " +
            (proc.stdout + proc.stderr).decode(errors="replace")[-2000:])
    return dict(accepted=right["accepted"], verified=True, sameFinal=same_end, firstDivergence=mismatch,
                candidateBadWrites=right["badWrites"], failed=right["failed"]), source


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("reference", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--write", type=Path, metavar="NEW.lean")
    args = parser.parse_args()
    try:
        report, proof = compare(_read(args.reference, MAX_INPUT), _read(args.candidate, MAX_INPUT))
        if args.write:
            with args.write.open("xb") as out:
                out.write(proof.encode())
        print(json.dumps(report, sort_keys=True))
        return 0 if report["accepted"] else 1
    except (OSError, ValueError, TypeError, KeyError, IndexError, ArithmeticError, RuntimeError,
            AttributeError, subprocess.TimeoutExpired) as error:
        parser.error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())

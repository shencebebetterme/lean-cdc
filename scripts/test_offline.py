"""Adversarial replays on the saved stream plus new valid input shapes."""
import json
from pathlib import Path
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from compare import compare
from model import FORMAT, audit, issue
from pgoutput import decode, Transaction
from verify import replay, ROOT


def raw(name="good"):
    return (ROOT / f"examples/{name}.json").read_bytes()


def load(name="good"):
    return json.loads(raw(name))


def check(doc):
    return replay(json.dumps(doc).encode())[0]


class Semantics(unittest.TestCase):
    def test_all_recordings(self):
        for name, arrivals, counts in (
            ("good", [1, 2, 1, 2, 3], [3, 3, 0, 0, 6]),
            ("bad", [1, 2, 1, 2, 3], [3, 3, 3, 3, 6]),
            ("alternate", [1, 2, 3, 2, 3], [3, 3, 6, 0, 0]),
            ("baseline", [1, 2, 3], [3, 3, 6]),
        ):
            r, cert = replay(raw(name))
            self.assertTrue(r["verified"] and r["finalMatches"])
            self.assertEqual(r["accepted"], name != "bad")
            self.assertEqual(r["arrivals"], arrivals)
            self.assertEqual(r["writes"], counts)
            if name == "bad":
                self.assertEqual(r["failed"], ["cuts", "writes"])
                self.assertEqual(r["badCuts"], [3])
                self.assertEqual(r["badWrites"], [3, 4])
                self.assertTrue(r["firstConflict"]["sameCount"] and r["firstConflict"]["sameTotal"])
                self.assertIn(b"theorem effectsRefute", cert)
                self.assertIn(b"theorem refuted", cert)
            else:
                self.assertEqual(r["effects"], [1, 2, 3])
                self.assertIn(b"CDC.sound checked", cert)

    def test_comparison(self):
        r, proof = compare(raw("baseline"), raw("alternate"))
        self.assertTrue(r["accepted"] and r["sameFinal"])
        self.assertIn("theorem agree", proof)
        r, proof = compare(raw(), raw("bad"))
        self.assertEqual(r["firstDivergence"], dict(reference=2, candidate=3, commit=2))
        self.assertFalse(r["accepted"])
        self.assertTrue(r["sameFinal"])
        self.assertIn("theorem refuteCandidate", proof)

    def test_before_images_and_key_collisions(self):
        t = load()
        t["commits"][0]["changes"][0]["old"][2] = 61
        self.assertEqual(check(t)["failed"], ["source"])
        t = load()
        # Moving to the still-occupied key must fail *before* the later erase.
        t["commits"][2]["changes"][0]["new"] = [2, 7, 5]
        self.assertEqual(check(t)["failed"], ["source"])
        t = load()
        t["commits"][2]["changes"][1:3] = t["commits"][2]["changes"][1:3][::-1]
        self.assertEqual(check(t)["failed"], ["source"])
        t = load()
        t["commits"][2]["changes"][2] = dict(old=None, new=None)
        self.assertEqual(check(t)["failed"], ["source"])

    def test_source_and_sink_collusion(self):
        # Synchronize a falsified final snapshot with a correspondingly changed sink.
        t = load()
        t["commits"][-1]["source"][0][2] += 1
        t["sessions"][-1]["deliveries"][-1]["cut"]["rows"][0][1] += 1
        r = check(t)
        self.assertTrue(r["finalMatches"])
        self.assertEqual(r["failed"], ["source"])

    def test_acknowledgement_and_coverage(self):
        t = load()
        t["sessions"][0]["confirmed"] = 1
        self.assertEqual(check(t)["failed"], ["slots"])
        t = load("baseline")
        del t["sessions"][0]["deliveries"][0]
        self.assertEqual(check(t)["failed"], ["slots", "coverage"])
        t = load()
        t["sessions"][-1]["confirmed"] = 2
        self.assertEqual(check(t)["failed"], ["slots"])
        t = load()
        t["sessions"][1]["deliveries"][0]["commit"] = 2**63-1
        self.assertIn("coverage", check(t)["failed"])
        t = load()
        t["sessions"] = []
        self.assertEqual(check(t)["failed"], ["slots", "coverage"])

    def test_rewriting_same_rows(self):
        t = load()
        t["sessions"][1]["deliveries"][1]["writes"] = 3
        r = check(t)
        self.assertEqual(r["failed"], ["writes"])
        self.assertEqual(r["badWrites"], [4])
        self.assertEqual(r["badCuts"], [])
        # Checkpoint itself is part of the cut even if no row has changed.
        t = load()
        t["sessions"][1]["deliveries"][0]["cut"]["cursor"] = 1
        self.assertEqual(check(t)["failed"], ["cuts"])

    def test_bootstrap_and_order(self):
        t = load()
        t["bootstrap"]["rows"][1][0] -= 4
        self.assertEqual(check(t)["badCuts"], [0])
        t = load()
        t["initial"].reverse()
        self.assertEqual(check(t)["failed"], ["source", "cuts"])
        t = load()
        t["sessions"][0]["deliveries"][0]["cut"]["rows"].reverse()
        self.assertEqual(check(t)["badCuts"], [1])

    def test_empty_stream_and_empty_tables(self):
        t = dict(format=FORMAT, initial=[], bootstrap=dict(cursor=0, rows=[]),
                 commits=[], sessions=[])
        self.assertTrue(check(t)["accepted"])
        t["commits"] = [
            dict(source=[[0, 0, 0]], changes=[dict(old=None, new=[0, 0, 0])]),
            dict(source=[], changes=[dict(old=[0, 0, 0], new=None)]),
        ]
        t["sessions"] = [dict(start=0, confirmed=2, deliveries=[
            dict(commit=1, cut=dict(cursor=1, rows=[[0, 0]]), writes=2),
            dict(commit=2, cut=dict(cursor=2, rows=[]), writes=2)])]
        self.assertTrue(check(t)["accepted"])

    def test_stress(self):
        rows = [[2**31-1, 65535-i, 2**63-1-i] for i in range(15, -1, -1)]
        packed = [[a*65536+b, c] for a, b, c in rows]
        log = [dict(changes=[dict(old=r, new=r) for r in rows[12:]], source=rows)]*12
        sessions = [dict(start=0, confirmed=ack, deliveries=[
            dict(commit=i, cut=dict(cursor=max(ack, i), rows=packed), writes=w)
            for i in range(1, 13)]) for ack, w in [(0, 5), (12, 0)]]
        t = dict(format=FORMAT, initial=rows, bootstrap=dict(cursor=0, rows=packed),
                 commits=log, sessions=sessions)
        self.assertTrue(check(t)["accepted"])
        t["commits"].append(log[0])
        with self.assertRaises(ValueError):
            audit(t)


class InputSafety(unittest.TestCase):
    def test_schema(self):
        for key, bad in (("commit", True), ("cut", []), ("writes", -1), ("writes", 2**63),
                         ("extra", None), ("writes", "0\n#eval 7")):
            t = load()
            t["sessions"][0]["deliveries"][0][key] = bad
            with self.assertRaises(ValueError):
                issue(t)
        for tenant, sku, units in [[2**31, 0, 0], [0, 65536, 0], [1, 0, False], [0, -1, 0]]:
            t = load()
            t["commits"][1]["changes"][0]["old"] = [tenant, sku, units]
            with self.assertRaises(ValueError):
                issue(t)
        for body in (b"null", b"{", b'{"v":1,"v":1}', b'{"x":NaN}', b'{"a":1.0}', b"\xff"):
            with self.assertRaises(ValueError):
                replay(body)
        t = load()
        self.assertEqual(issue(t), issue(json.loads(json.dumps(t, sort_keys=True))))

    def test_binding(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "proof.lean"

            def call(name, option, expected):
                result = subprocess.run([sys.executable, "-S", "scripts/verify.py", f"examples/{name}.json",
                                         option, path], cwd=ROOT, capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                return result

            call("good", "--write", 0)
            call("good", "--verify", 0)
            self.assertIn("certificate mismatch", call("alternate", "--verify", 2).stderr)
            path.write_text(path.read_text() + "\n#eval 0\n")
            self.assertIn("certificate mismatch", call("good", "--verify", 2).stderr)
            call("good", "--write", 2)
            path.unlink()
            call("bad", "--write", 1)
            call("bad", "--verify", 1)


class Protocol(unittest.TestCase):
    def test_wire_shape(self):
        begin = b"B" + struct.pack("!QQI", 130, 1200, 99)
        oid = struct.pack("!I", 33)
        relation = b"R" + oid + b"public\x00inventory\x00f\x00\x03"
        for name, typ in ((b"tenant", 23), (b"sku", 23), (b"units", 20)):
            relation += b"\1" + name + b"\0" + struct.pack("!Ii", typ, -1)
        row = b"\0\3" + b"".join(b"t\0\0\0\1" + c for c in (b"1", b"7", b"9"))
        insert = b"I" + oid + b"N" + row
        commit = b"C" + struct.pack("!BQQQ", 0, 130, 152, 1200)
        self.assertEqual(decode([begin, relation, insert, commit]),
                         [Transaction(99, 152, ((None, (1, 7, 9)),))])
        for seq in (
            [begin, relation, insert], [begin, insert, commit],
            [begin, relation, insert, commit[:-1]], [begin, relation, insert, commit+b"x"],
            [begin, relation, insert, commit[:-1]+b"x"], [begin, begin, commit],
            [begin, relation, b"T", commit], [begin, relation.replace(b"inventory", b"other")],
            [begin, relation, b"D"+oid+b"K"+row, commit],
            [begin, relation, b"I"+oid+b"N"+row[:-1]+b"-", commit],
        ):
            with self.assertRaises(ValueError):
                decode(seq)


if __name__ == "__main__":
    unittest.main()

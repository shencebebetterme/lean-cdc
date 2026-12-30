"""End-to-end tests on private PostgreSQL databases, including alternate workloads."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from capture import cluster, NAMES, SOURCE
from verify import ROOT, replay


class Postgres(unittest.TestCase):
    def test_private_cluster(self):
        with cluster() as connect:
            with connect(SOURCE) as conn:
                self.assertEqual(conn.execute("SHOW listen_addresses").fetchone(), ("",))
                self.assertEqual(conn.execute("SHOW wal_level").fetchone(), ("logical",))
                self.assertEqual(conn.execute("SELECT inet_server_addr()").fetchone(), (None,))
                host = Path(conn.info.host)
                self.assertEqual(host.stat().st_mode & 0o777, 0o700)
        self.assertFalse(host.exists())

    def capture(self, workload=None, restart_after=2):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp) / "cases"
            cmd = [sys.executable, "scripts/capture.py", folder, "--restart-after", str(restart_after)]
            if workload is not None:
                source = Path(tmp) / "workload.json"
                source.write_text(json.dumps(workload))
                cmd.extend(["--workload", source])
            # Ensure a selected libpq service cannot override the private connections.
            subprocess.run(cmd, cwd=ROOT, check=True, timeout=120,
                           env=dict(os.environ, PGSERVICE="deliberately_absent"))
            self.assertEqual(sorted(p.stem for p in folder.iterdir()), sorted(NAMES))
            return {name: (folder / f"{name}.json").read_bytes() for name in NAMES}

    def test_archives(self):
        for name, raw in self.capture().items():
            self.assertEqual((ROOT / f"examples/{name}.json").read_bytes(), raw)

    def test_writes_without_data_drift(self):
        workload = dict(initial=[[0, 0, 5]], transactions=[
            [["add", 0, 0, 0]], [["add", 0, 0, 0]], [["drop", 0, 0]]])
        docs = self.capture(workload)
        self.assertTrue(replay(docs["good"])[0]["accepted"])
        r, proof = replay(docs["bad"])
        self.assertEqual(r["failed"], ["writes"])
        self.assertEqual(r["badWrites"], [3, 4])
        self.assertEqual(r["badCuts"], [])
        self.assertIn(b"theorem effectsRefute", proof)

    def test_boundary_keys_and_reinsert(self):
        workload = dict(initial=[], transactions=[
            [["put", 2**31-1, 65535, 2**63-1]],
            [["move", 2**31-1, 65535, 0, 0]],
            [["drop", 0, 0], ["put", 0, 0, 0]],
            [["drop", 0, 0]],
        ])
        docs = self.capture(workload, restart_after=3)
        r, _ = replay(docs["good"])
        self.assertTrue(r["accepted"] and r["finalMatches"])
        self.assertEqual(r["writes"], [2, 3, 3, 0, 0, 0, 2])
        self.assertTrue(replay(docs["alternate"])[0]["accepted"])
        self.assertEqual(replay(docs["bad"])[0]["badWrites"], [4, 5, 6])


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
TOOLS = ROOT / "tools"
PARITY_HARNESS = TOOLS / "parity_harness.py"
FPGA_ADAPTER = TOOLS / "fpga_adapter.py"


class QualityGuardTests(unittest.TestCase):
    def test_parity_harness_rejects_non_ok_status_even_when_equal(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            temp = Path(temp_dir)
            capture = temp / "capture.jsonl"
            report = temp / "report.json"
            cpu_exec = temp / "cpu_exec.py"
            fpga_exec = temp / "fpga_exec.py"

            capture.write_text(
                json.dumps(
                    {
                        "slot": 1,
                        "transactions": [
                            {"transaction": {"signatures": ["sig-1"]}},
                        ],
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            error_result = {
                "status": "error",
                "error": "deterministic failure",
                "computeUnits": 0,
                "writeSetHash": "aa",
                "logHash": "bb",
                "adapterStats": {
                    "cacheHit": False,
                    "rpcRetries": 0,
                    "rpcErrors": 0,
                    "backendFailures": 0,
                },
            }
            for script in (cpu_exec, fpga_exec):
                script.write_text(
                    "import json\n"
                    f"print(json.dumps({repr(error_result)}))\n",
                    encoding="utf-8",
                )

            run = subprocess.run(
                [
                    sys.executable,
                    str(PARITY_HARNESS),
                    "--capture",
                    str(capture),
                    "--cpu-cmd",
                    f"{sys.executable} {cpu_exec}",
                    "--fpga-cmd",
                    f"{sys.executable} {fpga_exec}",
                    "--report",
                    str(report),
                    "--limit",
                    "1",
                ],
                text=True,
                capture_output=True,
                check=False,
            )

            self.assertEqual(run.returncode, 1)
            self.assertTrue(report.exists(), msg=run.stderr or run.stdout)
            payload = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual(payload["checked"], 1)
            self.assertEqual(payload["mismatchCount"], 1)
            self.assertEqual(payload["nonOkCases"], 1)
            self.assertEqual(payload["mismatches"][0]["reason"], "non_ok_status")

    def test_fpga_adapter_does_not_execute_shell_injection(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            temp = Path(temp_dir)
            backend = temp / "backend.py"
            marker = temp / "marker.txt"

            backend.write_text(
                "import json\n"
                "print(json.dumps({"
                "'status':'ok',"
                "'error':None,"
                "'computeUnits':1,"
                "'writeSetHash':'w',"
                "'logHash':'l'"
                "}))\n",
                encoding="utf-8",
            )

            cmd = f"{sys.executable} {backend} ; touch {marker}"
            run = subprocess.run(
                [sys.executable, str(FPGA_ADAPTER), "--backend-cmd", cmd],
                input=json.dumps({"signature": "sig-2"}),
                text=True,
                capture_output=True,
                check=False,
            )

            self.assertEqual(run.returncode, 0)
            self.assertFalse(marker.exists(), "shell injection marker should not be created")
            payload = json.loads(run.stdout)
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(payload["adapterStats"]["backendFailures"], 0)

    def test_fpga_adapter_times_out_hanging_backend(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            temp = Path(temp_dir)
            backend = temp / "backend_sleep.py"
            backend.write_text(
                "import json, time\n"
                "time.sleep(1.0)\n"
                "print(json.dumps({'status':'ok','error':None,'computeUnits':1,'writeSetHash':'w','logHash':'l'}))\n",
                encoding="utf-8",
            )

            run = subprocess.run(
                [
                    sys.executable,
                    str(FPGA_ADAPTER),
                    "--backend-cmd",
                    f"{sys.executable} {backend}",
                    "--backend-timeout-s",
                    "0.1",
                ],
                input=json.dumps({"signature": "sig-timeout"}),
                text=True,
                capture_output=True,
                check=False,
            )

            self.assertEqual(run.returncode, 0)
            payload = json.loads(run.stdout)
            self.assertEqual(payload["status"], "error")
            self.assertEqual(payload["adapterStats"]["backendFailures"], 1)
            self.assertIn("timed out", payload["error"])

    def test_parity_harness_records_executor_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            temp = Path(temp_dir)
            capture = temp / "capture.jsonl"
            report = temp / "report-timeout.json"
            cpu_exec = temp / "cpu_ok.py"
            fpga_exec = temp / "fpga_sleep.py"

            capture.write_text(
                json.dumps(
                    {
                        "slot": 7,
                        "transactions": [
                            {"transaction": {"signatures": ["sig-timeout-1"]}},
                        ],
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            cpu_exec.write_text(
                "import json\n"
                "print(json.dumps({'status':'ok','error':None,'computeUnits':1,'writeSetHash':'a','logHash':'b'}))\n",
                encoding="utf-8",
            )
            fpga_exec.write_text(
                "import json, time\n"
                "time.sleep(1.0)\n"
                "print(json.dumps({'status':'ok','error':None,'computeUnits':1,'writeSetHash':'a','logHash':'b'}))\n",
                encoding="utf-8",
            )

            run = subprocess.run(
                [
                    sys.executable,
                    str(PARITY_HARNESS),
                    "--capture",
                    str(capture),
                    "--cpu-cmd",
                    f"{sys.executable} {cpu_exec}",
                    "--fpga-cmd",
                    f"{sys.executable} {fpga_exec}",
                    "--executor-timeout-s",
                    "0.1",
                    "--report",
                    str(report),
                    "--limit",
                    "1",
                ],
                text=True,
                capture_output=True,
                check=False,
            )

            self.assertEqual(run.returncode, 1)
            payload = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual(payload["checked"], 1)
            self.assertEqual(payload["mismatchCount"], 1)
            self.assertEqual(payload["nonOkCases"], 1)
            self.assertEqual(payload["mismatches"][0]["reason"], "non_ok_status")
            self.assertIn("timed out", payload["mismatches"][0]["fpga"]["error"])


if __name__ == "__main__":
    unittest.main()

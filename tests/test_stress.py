"""连续收 200 张样图的资源预算验收。

验收口径
========
* data 卷内原图 + 日志(WAL/检查点) + 临时文件长度合计全程 <= 64 MiB；
* 服务进程峰值 RSS 较空载基线增量 <= 24 MiB；
* 200 张后在库恰为 62 张、标记 <= 61，且每张回读 CRC 与元数据一致；
* 重启两次，状态指纹保持一致，并能继续收图。
"""

import shutil
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.helpers import (DISK_BUDGET, RSS_BUDGET_MIB, SIZE, Server, crc,
                           dir_size, fetch_raw_bytes, http, list_data_files,
                           make_gray)  # noqa: E402
from app.storage import MAX_IMAGES, MAX_MARKED  # noqa: E402

RUNS = Path(__file__).resolve().parents[1] / "test-runs" / "stress"
N_IMAGES = 200


class TestStress200(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.data = RUNS / "stress200"
        shutil.rmtree(cls.data, ignore_errors=True)
        cls.srv = Server(cls.data)
        cls.srv.start(sample=True)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.cleanup()

    def test_01_upload_200_under_budgets(self):
        over_budget = []
        for n in range(N_IMAGES):
            payload = make_gray(n)
            status, body = http(
                "POST", f"{self.srv.base}/api/images", body=payload,
                headers={"Content-Type": "application/x-raw-gray"})
            self.assertEqual(status, 201, body)
            self.assertEqual(body["image"]["crc32"], crc(payload))
            used = dir_size(self.data)
            self.srv.disk_peak = max(self.srv.disk_peak, used)
            if used > DISK_BUDGET:
                over_budget.append((n, used))
                break

        self.assertEqual(over_budget, [],
                         f"磁盘超 64 MiB: {over_budget[:3]}")

        # 给后台采样器几个周期捕捉峰值
        time.sleep(0.4)
        peak = self.srv.rss_peak_kib
        base = self.srv.rss_base_kib
        delta_mib = (peak - base) / 1024
        print(f"\n[资源] RSS 基线={base / 1024:.2f} MiB "
              f"峰值={peak / 1024:.2f} MiB 增量={delta_mib:.2f} MiB "
              f"(预算 {RSS_BUDGET_MIB} MiB)")
        print(f"[资源] data 卷峰值={self.srv.disk_peak / 1024 / 1024:.2f} MiB "
              f"(预算 64 MiB)，文件={list_data_files(self.data)}")
        self.assertLessEqual(delta_mib, RSS_BUDGET_MIB)
        self.assertLessEqual(self.srv.disk_peak, DISK_BUDGET)

    def test_02_final_state_and_content(self):
        status, body = http("GET", f"{self.srv.base}/api/images")
        self.assertEqual(status, 200)
        stats = body["stats"]
        self.assertEqual(stats["count"], MAX_IMAGES)
        self.assertLessEqual(stats["marked"], MAX_MARKED)
        self.assertEqual(len(body["images"]), MAX_IMAGES)

        # 最早 138 张应已淘汰，保留的是最后 62 个入库序号
        arrivals = sorted(m["arrival"] for m in body["images"])
        self.assertEqual(arrivals, list(range(N_IMAGES - MAX_IMAGES + 1,
                                             N_IMAGES + 1)))
        for m in body["images"]:
            raw = fetch_raw_bytes(self.srv, m["id"])
            self.assertEqual(len(raw), SIZE)
            self.assertEqual(crc(raw), m["crc32"])

        # 终态文件结构：62 个 raw + wal.log + index.json，无 tmp
        files = list_data_files(self.data)
        raws = [f for f in files if f.endswith(".raw")]
        self.assertEqual(len(raws), MAX_IMAGES)
        self.assertIn("wal.log", files)
        self.assertIn("index.json", files)
        self.assertEqual([f for f in files if f.endswith(".tmp")], [])
        total = dir_size(self.data)
        self.assertLessEqual(total, DISK_BUDGET)
        print(f"[资源] 终态合计={total / 1024 / 1024:.2f} MiB，"
              f"WAL={(self.data / 'wal.log').stat().st_size} B，"
              f"index={(self.data / 'index.json').stat().st_size} B")

    def test_03_restart_twice_then_continue(self):
        _, body = http("GET", f"{self.srv.base}/api/images")
        fingerprint = sorted(
            (m["id"], m["arrival"], m["crc32"], m["marked"])
            for m in body["images"])

        for round_no in (1, 2):
            self.srv.restart(sig=9)           # 同卷强杀重启
            _, body2 = http("GET", f"{self.srv.base}/api/images")
            fp2 = sorted(
                (m["id"], m["arrival"], m["crc32"], m["marked"])
                for m in body2["images"])
            self.assertEqual(fp2, fingerprint,
                             f"第 {round_no} 次重启状态漂移")
            for m in body2["images"][:3]:
                raw = fetch_raw_bytes(self.srv, m["id"])
                self.assertEqual(crc(raw), m["crc32"])

        # 重启后继续收图，淘汰仍按规则工作
        before = {m["id"] for m in body2["images"]}
        status, resp = http(
            "POST", f"{self.srv.base}/api/images", body=make_gray(9999),
            headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(status, 201, resp)
        _, body3 = http("GET", f"{self.srv.base}/api/images")
        after = {m["id"] for m in body3["images"]}
        self.assertEqual(len(after), MAX_IMAGES)
        self.assertEqual(len(before - after), 1)
        self.assertIn(resp["image"]["id"], after)
        self.assertLessEqual(dir_size(self.data), DISK_BUDGET)


if __name__ == "__main__":
    unittest.main(verbosity=2)

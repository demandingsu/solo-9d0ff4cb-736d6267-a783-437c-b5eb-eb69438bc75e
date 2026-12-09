"""HTTP 端到端测试：收图、打开原图、标记、容量淘汰、并发顺序、错误语义。"""

import shutil
import sys
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.helpers import (DISK_BUDGET, SIZE, Server, crc, dir_size,
                           fetch_raw_bytes, http, make_gray)  # noqa: E402
from app.storage import MAX_IMAGES, MAX_MARKED  # noqa: E402

RUNS = Path(__file__).resolve().parents[1] / "test-runs" / "http"


class HttpTestBase(unittest.TestCase):
    def setUp(self) -> None:
        # 每个测试方法独立数据卷与服务，互不污染
        self.data = RUNS / self.id().replace(".", "_")
        shutil.rmtree(self.data, ignore_errors=True)
        self.srv = Server(self.data)
        self.srv.start()

    def tearDown(self) -> None:
        self.srv.cleanup()

    def upload(self, n: int):
        payload = make_gray(n)
        status, body = http("POST", f"{self.srv.base}/api/images",
                            body=payload,
                            headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(status, 201, body)
        self.assertEqual(body["image"]["crc32"], crc(payload))
        return payload, body


class TestFunctional(HttpTestBase):
    def test_01_health_and_page(self):
        status, body = http("GET", f"{self.srv.base}/healthz")
        self.assertEqual(status, 200)
        self.assertEqual(body["max_images"], MAX_IMAGES)
        self.assertEqual(body["max_marked"], MAX_MARKED)
        import urllib.request
        with urllib.request.urlopen(f"{self.srv.base}/") as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn("显微留图", resp.read().decode())

    def test_02_reject_bad_sizes(self):
        status, body = http(
            "POST", f"{self.srv.base}/api/images", body=b"too short",
            headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(status, 400)
        self.assertEqual(body["code"], "bad_size")

        status, body = http(
            "POST", f"{self.srv.base}/api/images", body=b"\x00" * (SIZE + 1),
            headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(status, 400)
        # 拒收不留临时文件
        self.assertEqual(
            [n for n in __import__("os").listdir(self.data)
             if n.endswith(".tmp")], [])

    def test_03_upload_open_mark_cycle(self):
        payload, body = self.upload(1)
        image_id = body["image"]["id"]

        # 打开原图：长度与内容逐字节一致
        raw = fetch_raw_bytes(self.srv, image_id)
        self.assertEqual(len(raw), SIZE)
        self.assertEqual(raw, payload)

        # 标记
        status, body = http("POST",
                            f"{self.srv.base}/api/images/{image_id}/mark",
                            {"marked": True})
        self.assertEqual(status, 200)
        self.assertTrue(body["image"]["marked"])
        self.assertEqual(body["stats"]["marked"], 1)

        # 取消标记
        status, body = http("POST",
                            f"{self.srv.base}/api/images/{image_id}/mark",
                            {"marked": False})
        self.assertEqual(status, 200)
        self.assertFalse(body["image"]["marked"])

        # 不存在的图 -> 404 gone，提示重选
        status, body = http("POST",
                            f"{self.srv.base}/api/images/999999/mark",
                            {"marked": True})
        self.assertEqual(status, 404)
        self.assertEqual(body["code"], "gone")
        self.assertIn("重新选择", body["error"])

    def test_04_eviction_order_and_mark_protection(self):
        # 填满 62 张
        ids = []
        for n in range(MAX_IMAGES):
            _, body = self.upload(100 + n)
            ids.append(body["image"]["id"])
        status, body = http("GET", f"{self.srv.base}/api/images")
        self.assertEqual(body["stats"]["count"], MAX_IMAGES)

        # 标记前 3 张
        for image_id in ids[:3]:
            st, b = http("POST",
                         f"{self.srv.base}/api/images/{image_id}/mark",
                         {"marked": True})
            self.assertEqual(st, 200, b)

        # 再收 5 张：被淘汰的应是 id 顺序中最早的未标记图
        for k in range(5):
            _, body = self.upload(900 + k)
        status, body = http("GET", f"{self.srv.base}/api/images")
        alive = {m["id"] for m in body["images"]}
        self.assertEqual(len(alive), MAX_IMAGES)
        for image_id in ids[:3]:
            self.assertIn(image_id, alive, "标记图不得被淘汰")
        for image_id in ids[3:8]:
            self.assertNotIn(image_id, alive, "最早未标记图应被淘汰")
        for image_id in ids[3:8]:
            st, b = http("POST",
                         f"{self.srv.base}/api/images/{image_id}/mark",
                         {"marked": True})
            self.assertEqual(st, 404)
            self.assertEqual(b["code"], "gone")

    def test_05_mark_cap_61(self):
        # 全新数据卷填满 62 张
        ids = []
        for n in range(MAX_IMAGES):
            _, body = self.upload(500 + n)
            ids.append(body["image"]["id"])

        # 先标 61 张，全部成功
        for image_id in ids[:MAX_MARKED]:
            st, b = http("POST",
                         f"{self.srv.base}/api/images/{image_id}/mark",
                         {"marked": True})
            self.assertEqual(st, 200, b)
        _, body = http("GET", f"{self.srv.base}/api/state")
        self.assertEqual(body["marked"], MAX_MARKED)

        # 第 62 个标记必须被容量规则拒绝（409）
        st, b = http("POST",
                     f"{self.srv.base}/api/images/{ids[MAX_MARKED]}/mark",
                     {"marked": True})
        self.assertEqual(st, 409)
        self.assertEqual(b["code"], "capacity")

        # 取消一张后，应能再标
        st, b = http("POST",
                     f"{self.srv.base}/api/images/{ids[0]}/mark",
                     {"marked": False})
        self.assertEqual(st, 200, b)
        st, b = http("POST",
                     f"{self.srv.base}/api/images/{ids[MAX_MARKED]}/mark",
                     {"marked": True})
        self.assertEqual(st, 200, b)

        # 磁盘预算巡检（功能测试期间同样不得超 64 MiB）
        self.assertLessEqual(dir_size(self.data), DISK_BUDGET)


class TestConcurrency(HttpTestBase):
    """并发收图 + 并发标记，按 WAL 提交顺序串行生效。"""

    def test_concurrent_upload_and_marks(self):
        errors: list[str] = []
        lock = threading.Lock()

        def uploader(base, seq):
            for k in range(40):
                payload = make_gray(seq * 1000 + k)
                st, body = http("POST", f"{base}/api/images", body=payload,
                                headers={"Content-Type": "application/x-raw-gray"})
                if st != 201:
                    with lock:
                        errors.append(f"upload {seq}-{k}: {st} {body}")

        def marker(base, stop):
            import random
            rnd = random.Random(7)
            while not stop.is_set():
                _, body = http("GET", f"{base}/api/images")
                if body["images"]:
                    m = rnd.choice(body["images"])
                    st, resp = http(
                        "POST",
                        f"{base}/api/images/{m['id']}/mark",
                        {"marked": rnd.random() < 0.5})
                    if st not in (200, 404, 409):
                        with lock:
                            errors.append(f"mark: {st} {resp}")

        stop = threading.Event()
        markers = [threading.Thread(target=marker,
                                    args=(self.srv.base, stop))
                   for _ in range(4)]
        uploaders = [threading.Thread(target=uploader,
                                      args=(self.srv.base, s))
                     for s in range(4)]
        for t in markers + uploaders:
            t.start()
        for t in uploaders:
            t.join()
        stop.set()
        for t in markers:
            t.join()

        self.assertEqual(errors, [])

        status, body = http("GET", f"{self.srv.base}/api/images")
        stats = body["stats"]
        self.assertLessEqual(stats["count"], MAX_IMAGES)
        self.assertLessEqual(stats["marked"], MAX_MARKED)
        self.assertEqual(stats["count"], len(body["images"]))

        # 所有在库图内容回读 CRC 与元数据一致
        for m in body["images"]:
            raw = fetch_raw_bytes(self.srv, m["id"])
            self.assertEqual(crc(raw), m["crc32"])

        # 重启后状态不变（WAL/检查点可重放）
        self.srv.restart(sig=15)
        status2, body2 = http("GET", f"{self.srv.base}/api/images")
        self.assertEqual(
            [(m["id"], m["arrival"], m["marked"]) for m in body["images"]],
            [(m["id"], m["arrival"], m["marked"]) for m in body2["images"]])


if __name__ == "__main__":
    unittest.main(verbosity=2)

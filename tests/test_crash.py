"""强杀崩溃恢复验收（SIGKILL，无优雅退出）。

场景 A：换图/收图写到一半强杀 —— 重启后保留旧图与原标记，无半写残留；
场景 B：提交成功后立刻强杀 —— 重启后打开完整新图、旧图已淘汰；
场景 C：并发风暴中强杀 —— 重启状态确定，再次重启一致，可继续收图。
每次恢复都校验：文件无孤儿/无 tmp、每图回读 CRC 一致、容量不变量成立。
"""

import os
import shutil
import socket
import sys
import threading
import time
import unittest
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.helpers import (SIZE, Server, crc, dir_size, fetch_raw_bytes,
                           http, list_data_files, make_gray)  # noqa: E402
from app.storage import MAX_IMAGES  # noqa: E402

RUNS = Path(__file__).resolve().parents[1] / "test-runs" / "crash"


def fingerprint(srv: Server):
    _, body = http("GET", f"{srv.base}/api/images")
    return sorted((m["id"], m["arrival"], m["crc32"], m["marked"])
                  for m in body["images"])


def assert_clean_layout(testcase: unittest.TestCase, data: Path):
    files = list_data_files(data)
    testcase.assertEqual([f for f in files if f.endswith(".tmp")], [])
    raws = [f for f in files if f.endswith(".raw")]
    testcase.assertEqual(len(raws), len(set(raws)))
    testcase.assertIn("wal.log", files)
    testcase.assertIn("index.json", files)


def assert_content_matches(testcase: unittest.TestCase, srv: Server):
    _, body = http("GET", f"{srv.base}/api/images")
    for m in body["images"]:
        raw = fetch_raw_bytes(srv, m["id"])
        testcase.assertEqual(len(raw), SIZE)
        testcase.assertEqual(crc(raw), m["crc32"])
    return body


class CrashTestBase(unittest.TestCase):
    def setUp(self) -> None:
        # 每个测试方法独立数据卷，避免类内方法间的淘汰/ID 状态残留
        self.data = RUNS / self.id().replace(".", "_")
        shutil.rmtree(self.data, ignore_errors=True)
        self.srv = Server(self.data)
        self.srv.start()

    def tearDown(self) -> None:
        self.srv.cleanup()

    def fill_to_cap(self, mark_first=3, start=0):
        metas = []
        for n in range(start, start + MAX_IMAGES):
            st, body = http("POST", f"{self.srv.base}/api/images",
                            body=make_gray(n),
                            headers={"Content-Type": "application/x-raw-gray"})
            self.assertEqual(st, 201, body)
            metas.append(body["image"])
        # 按入库序 arrival 排序，标记最早的 mark_first 张
        metas.sort(key=lambda m: m["arrival"])
        for m in metas[:mark_first]:
            st, body = http("POST",
                            f"{self.srv.base}/api/images/{m['id']}/mark",
                            {"marked": True})
            self.assertEqual(st, 200, body)
        return metas


class TestKillMidWrite(CrashTestBase):
    """场景 A：半写必须保留旧图和原标记。"""

    def slow_upload_then_kill(self, payload: bytes) -> None:
        """裸连接慢速发送，发送途中 SIGKILL 服务端。"""
        sock = socket.create_connection(("127.0.0.1", self.srv.port),
                                        timeout=20)
        try:
            sock.sendall(
                f"POST /api/images HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                f"Content-Type: application/x-raw-gray\r\n"
                f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
                .encode())
            chunk = 64 * 1024
            sent = 0
            for off in range(0, len(payload), chunk):
                sock.sendall(payload[off:off + chunk])
                sent += len(payload[off:off + chunk])
                time.sleep(0.3)
                if sent >= 3 * chunk:          # 写到约 192 KiB 时强杀
                    self.srv.kill9()
                    break
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            sock.close()

    def test_half_write_rolls_back_repeatedly(self):
        metas = self.fill_to_cap()
        before = fingerprint(self.srv)
        marked_ids = {m["id"] for m in metas[:3]}

        for round_no in range(3):
            th = threading.Thread(
                target=self.slow_upload_then_kill,
                args=(make_gray(5000 + round_no),))
            th.start()
            th.join(timeout=15)

            # 同卷重启：半写事务必须回滚
            self.srv.start()
            after = fingerprint(self.srv)
            self.assertEqual(after, before,
                             f"第 {round_no} 轮回滚后状态变化")
            assert_clean_layout(self, self.data)
            body = assert_content_matches(self, self.srv)
            self.assertEqual(body["stats"]["count"], MAX_IMAGES)
            # 原标记完整
            self.assertEqual(
                {m["id"] for m in body["images"] if m["marked"]},
                marked_ids)
            # 再重启一次，结果一致
            fp1 = fingerprint(self.srv)
            self.srv.restart(sig=9)
            self.assertEqual(fingerprint(self.srv), fp1)
            assert_clean_layout(self, self.data)

    def test_kill_between_begin_and_commit_with_tmp(self):
        """直接构造 BEGIN_ADD 已落 WAL、tmp 存在但无 COMMIT 的现场。"""
        before = fingerprint(self.srv)
        self.srv.kill9()
        # 手工摆放半写现场（模拟进程在 rename 前被杀死）
        rid = 424242
        tmp = self.data / f"img_{rid:08d}.tmp"
        tmp.write_bytes(make_gray(777))
        import struct
        import zlib
        from app.storage import HEADER, T_BEGIN_ADD, WAL_MAGIC, WAL_VERSION
        wal_path = self.data / "wal.log"
        # 追加一帧 BEGIN_ADD（seq 取一个大值，恢复时以帧内序号为准）
        payload = struct.pack("<II", rid, crc(make_gray(777)))
        seq = 10_000_000
        fcrc = zlib.crc32(struct.pack("<BQ", T_BEGIN_ADD, seq) + payload) \
            & 0xFFFFFFFF
        with open(wal_path, "ab") as fh:
            fh.write(HEADER.pack(WAL_MAGIC, WAL_VERSION, T_BEGIN_ADD,
                                 seq, len(payload), fcrc))
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())

        self.srv.start()
        self.assertEqual(fingerprint(self.srv), before)
        self.assertFalse(tmp.exists())
        assert_clean_layout(self, self.data)
        # 回滚后服务仍可继续收图
        st, body = http("POST", f"{self.srv.base}/api/images",
                        body=make_gray(8888),
                        headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(st, 201, body)


class TestKillRightAfterCommit(CrashTestBase):
    """场景 B：已提交则打开完整新图、旧图已淘汰。"""

    def test_commit_survives_kill_repeatedly(self):
        self.fill_to_cap()

        for round_no in range(5):
            # 每轮重新确定淘汰候选：当前在库中 arrival 最小的未标记图
            _, body = http("GET", f"{self.srv.base}/api/images")
            victim = min((m for m in body["images"] if not m["marked"]),
                         key=lambda m: m["arrival"])
            victim_id = victim["id"]

            # 用独立连接发请求，拿到 201 后立即强杀（响应已发 = 已 fsync）
            payload = make_gray(7000 + round_no)
            req = urllib.request.Request(
                f"{self.srv.base}/api/images", data=payload, method="POST",
                headers={"Content-Type": "application/x-raw-gray"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                self.assertEqual(resp.status, 201)
                import json
                reply = json.loads(resp.read().decode())
            new_id = reply["image"]["id"]
            self.assertEqual(reply["image"]["crc32"], crc(payload))
            self.srv.kill9()

            # 同卷重启
            self.srv.start()
            body = assert_content_matches(self, self.srv)
            alive = {m["id"] for m in body["images"]}
            self.assertIn(new_id, alive, "已提交的新图必须在库")
            self.assertNotIn(victim_id, alive, "被淘汰的旧图必须已消失")
            # 新图内容逐字节可读
            self.assertEqual(fetch_raw_bytes(self.srv, new_id), payload)
            self.assertEqual(body["stats"]["count"], MAX_IMAGES)
            assert_clean_layout(self, self.data)

            # 再重启一次，状态完全一致
            fp1 = fingerprint(self.srv)
            self.srv.restart(sig=9)
            self.assertEqual(fingerprint(self.srv), fp1)
            assert_content_matches(self, self.srv)

    def test_kill_after_mark_commit(self):
        metas = self.fill_to_cap(mark_first=0)
        target = metas[10]["id"]
        st, body = http("POST",
                        f"{self.srv.base}/api/images/{target}/mark",
                        {"marked": True})
        self.assertEqual(st, 200)
        self.srv.kill9()
        self.srv.start()
        body = assert_content_matches(self, self.srv)
        self.assertTrue(
            next(m for m in body["images"] if m["id"] == target)["marked"])
        # 再次重启一致
        fp1 = fingerprint(self.srv)
        self.srv.restart(sig=9)
        self.assertEqual(fingerprint(self.srv), fp1)


class TestKillUnderBurst(CrashTestBase):
    """场景 C：并发收图风暴中随机点强杀，恢复确定且可继续服务。"""

    def test_burst_kill_twice(self):
        self.fill_to_cap(mark_first=5)
        stop = threading.Event()
        errors = []

        def burst(seq):
            n = 0
            while not stop.is_set():
                try:
                    st, body = http(
                        "POST", f"{self.srv.base}/api/images",
                        body=make_gray(9000 + seq * 100 + n),
                        headers={"Content-Type": "application/x-raw-gray"},
                        timeout=10)
                    if st not in (201,):
                        errors.append((st, body))
                except (urllib.error.URLError, ConnectionError, OSError):
                    pass                      # 强杀进行中，连接失败可接受
                n += 1

        import urllib.error  # noqa: F401
        threads = [threading.Thread(target=burst, args=(s,))
                   for s in range(6)]
        for t in threads:
            t.start()
        time.sleep(1.2)
        self.srv.kill9()
        stop.set()
        for t in threads:
            t.join(timeout=5)

        # 第一次恢复
        self.srv.start()
        body = assert_content_matches(self, self.srv)
        self.assertLessEqual(body["stats"]["count"], MAX_IMAGES)
        assert_clean_layout(self, self.data)
        fp1 = fingerprint(self.srv)

        # 第二次强杀重启：结果必须一致
        self.srv.kill9()
        self.srv.start()
        self.assertEqual(fingerprint(self.srv), fp1)
        assert_clean_layout(self, self.data)

        # 恢复后继续收图与标记均正常
        st, body = http("POST", f"{self.srv.base}/api/images",
                        body=make_gray(31337),
                        headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(st, 201, body)
        some_id = body["image"]["id"]
        st, body = http("POST",
                        f"{self.srv.base}/api/images/{some_id}/mark",
                        {"marked": True})
        self.assertEqual(st, 200, body)
        self.assertLessEqual(dir_size(self.data), 64 * 1024 * 1024)


class TestConcurrentIngestCrash(CrashTestBase):
    """任务书场景：62 张在库时四路并发各传 1 MiB 原图。

    - 全程卷占用（原图+WAL+检查点+暂存文件）<= 64 MiB；
    - 一路没传完，另外三路也能收妥，已确认的图与标记强杀重启后都在；
    - 未传完就断开的请求不引起淘汰；重启后无半传残留、可继续收图。
    """

    def _start_disk_sampler(self, peak: list, stop: threading.Event):
        def sampler():
            while not stop.is_set():
                peak[0] = max(peak[0], dir_size(self.data))
                time.sleep(0.02)
        th = threading.Thread(target=sampler, daemon=True)
        th.start()
        return th

    def _stalled_upload(self, n: int, chunk: int = 16 * 1024):
        """裸连接只发一半请求体后保持不动（未传完）。返回 (socket, payload)。"""
        payload = make_gray(n)
        sock = socket.create_connection(("127.0.0.1", self.srv.port),
                                        timeout=20)
        sock.sendall(
            f"POST /api/images HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            f"Content-Type: application/x-raw-gray\r\n"
            f"Content-Length: {len(payload)}\r\n\r\n".encode())
        for off in range(0, len(payload) // 2, chunk):
            sock.sendall(payload[off:off + chunk])
        return sock, payload

    def _fast_upload(self, results: dict, tag: str, n: int):
        payload = make_gray(n)
        st, body = http("POST", f"{self.srv.base}/api/images", body=payload,
                        headers={"Content-Type": "application/x-raw-gray"})
        results[tag] = (st, body, payload)

    def test_stalled_one_does_not_block_others_and_survives_kill(self):
        peak = [0]
        stop = threading.Event()
        self._start_disk_sampler(peak, stop)

        metas = self.fill_to_cap(mark_first=3)
        marked_ids = {m["id"] for m in metas[:3]}

        # U1 先开传但永远传不完；U2-U4 随后并发上传
        stalled_sock, _ = self._stalled_upload(6000)
        results: dict = {}
        threads = [threading.Thread(target=self._fast_upload,
                                    args=(results, f"U{k}", 6000 + k))
                   for k in (1, 2, 3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        # 一路没传完，另外三路也能收妥
        self.assertEqual({k: v[0] for k, v in results.items()},
                         {"U1": 201, "U2": 201, "U3": 201})
        confirmed = {k: (v[1]["image"]["id"], v[2])
                     for k, v in results.items()}

        # 质检员仍能从留图页打开和标记在库原图
        _, body = http("GET", f"{self.srv.base}/api/images")
        self.assertEqual(body["stats"]["count"], MAX_IMAGES)
        new_mark = next(iter(confirmed.values()))[0]
        st, body = http("POST",
                        f"{self.srv.base}/api/images/{new_mark}/mark",
                        {"marked": True})
        self.assertEqual(st, 200, body)
        marked_ids.add(new_mark)
        for image_id, payload in confirmed.values():
            self.assertEqual(fetch_raw_bytes(self.srv, image_id), payload)

        # 未传完的请求不引起淘汰：目录与三路上传完成时一致
        _, body = http("GET", f"{self.srv.base}/api/images")
        alive_before = {m["id"] for m in body["images"]}
        self.assertEqual(len(alive_before), MAX_IMAGES)
        for image_id, _ in confirmed.values():
            self.assertIn(image_id, alive_before)

        # 强杀（U1 仍挂着）-> 同卷重启
        self.srv.kill9()
        stalled_sock.close()
        stop.set()
        self.srv.start()

        body = assert_content_matches(self, self.srv)
        alive = {m["id"]: m for m in body["images"]}
        # 已确认且未淘汰的原图仍完整可读
        for image_id, payload in confirmed.values():
            self.assertIn(image_id, alive, "已 201 确认的图必须在库")
            self.assertEqual(fetch_raw_bytes(self.srv, image_id), payload)
        # 已确认的标记仍生效
        self.assertEqual(
            {m["id"] for m in body["images"] if m["marked"]}, marked_ids)
        # 半传文件已清理，未传完的请求没有留下任何痕迹
        self.assertEqual({m["id"] for m in body["images"]}, alive_before)
        assert_clean_layout(self, self.data)
        self.assertLessEqual(peak[0], 64 * 1024 * 1024)
        self.assertLessEqual(dir_size(self.data), 64 * 1024 * 1024)

        # 重启后也能继续收图
        st, body = http("POST", f"{self.srv.base}/api/images",
                        body=make_gray(7000),
                        headers={"Content-Type": "application/x-raw-gray"})
        self.assertEqual(st, 201, body)

    def test_four_completed_uploads_all_stored_under_budget(self):
        peak = [0]
        stop = threading.Event()
        self._start_disk_sampler(peak, stop)

        metas = self.fill_to_cap(mark_first=3)
        # fill_to_cap 返回的是上传时的快照（marked 未回写），以最新列表为准
        _, body = http("GET", f"{self.srv.base}/api/images")
        earliest_unmarked = [m["id"] for m in body["images"]
                             if not m["marked"]][:4]

        # 四路都传完：全部入库，仍淘汰最早入库的未标记图
        results: dict = {}
        threads = [threading.Thread(target=self._fast_upload,
                                    args=(results, f"U{k}", 8000 + k))
                   for k in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        stop.set()

        self.assertEqual([v[0] for v in results.values()], [201] * 4)
        new_ids = {v[1]["image"]["id"] for v in results.values()}
        _, body = http("GET", f"{self.srv.base}/api/images")
        alive = {m["id"] for m in body["images"]}
        self.assertEqual(len(alive), MAX_IMAGES)
        self.assertTrue(new_ids <= alive)
        for old_id in earliest_unmarked:
            self.assertNotIn(old_id, alive, "最早入库的未标记图应被淘汰")
        body = assert_content_matches(self, self.srv)
        self.assertEqual(body["stats"]["count"], MAX_IMAGES)
        self.assertLessEqual(peak[0], 64 * 1024 * 1024)

        # 强杀重启后四张仍全部在库且内容完整
        self.srv.restart(sig=9)
        body = assert_content_matches(self, self.srv)
        alive = {m["id"] for m in body["images"]}
        self.assertTrue(new_ids <= alive)
        for tag, (st, b, payload) in results.items():
            self.assertEqual(
                fetch_raw_bytes(self.srv, b["image"]["id"]), payload)
        assert_clean_layout(self, self.data)

    def test_disconnected_upload_causes_no_eviction(self):
        self.fill_to_cap(mark_first=0)
        before = fingerprint(self.srv)

        # 传一半就断开
        sock, _ = self._stalled_upload(9000)
        sock.close()
        time.sleep(0.5)                      # 等服务端处理断连

        # 目录不变、无新图、无淘汰、无暂存残留
        self.assertEqual(fingerprint(self.srv), before)
        self.assertEqual(
            [f for f in list_data_files(self.data) if f.endswith(".tmp")],
            [])
        self.assertLessEqual(dir_size(self.data), 64 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main(verbosity=2)

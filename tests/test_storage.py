"""WAL 引擎单元测试：事务、半写恢复、检查点、容量规则、并发顺序。"""

import os
import random
import shutil
import struct
import threading
import time
import unittest
import zlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.storage import (HEADER, HEADER_SIZE, IMAGE_SIZE, MAX_IMAGES,
                         MAX_MARKED, T_BEGIN_ADD, T_COMMIT, T_MARK, WAL_MAGIC,
                         WAL_VERSION, CapacityError, ImageNotFound,
                         ImageStore)

DATA = Path(__file__).resolve().parent.parent / "test-runs" / "unit"


def payload_img(n: int) -> bytes:
    return bytes([n & 0xFF]) * IMAGE_SIZE


class StoreTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = DATA / self.id()
        shutil.rmtree(self.dir, ignore_errors=True)
        self.dir.mkdir(parents=True)
        self.store = ImageStore(str(self.dir))

    def tearDown(self) -> None:
        self.store.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def add(self, n: int):
        image_id = self.store.reserve_id()
        tmp = Path(self.store.data_dir) / f"img_{image_id:08d}.tmp"
        payload = payload_img(n)
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        return image_id, self.store.add_image(image_id, payload)

    def wal_bytes(self) -> bytes:
        return (self.dir / "wal.log").read_bytes()

    def reopen(self) -> ImageStore:
        self.store.close()
        self.store = ImageStore(str(self.dir))
        return self.store


class TestBasicCommit(StoreTestBase):
    def test_commit_returns_only_after_fsync(self):
        image_id, meta = self.add(1)
        self.assertTrue((self.dir / f"img_{image_id:08d}.raw").exists())
        self.assertEqual(meta.crc32, zlib.crc32(payload_img(1)) & 0xFFFFFFFF)
        # WAL 内必须有 BEGIN_ADD + COMMIT 两帧
        wal = self.wal_bytes()
        types = []
        off = 0
        while off < len(wal):
            magic, ver, ftype, seq, plen, _c = HEADER.unpack(
                wal[off:off + HEADER_SIZE])
            self.assertEqual(magic, WAL_MAGIC)
            self.assertEqual(ver, WAL_VERSION)
            types.append(ftype)
            off += HEADER_SIZE + plen
        self.assertEqual(types, [T_BEGIN_ADD, T_COMMIT])

    def test_bad_size_rejected(self):
        image_id = self.store.reserve_id()
        with self.assertRaises(Exception):
            self.store.add_image(image_id, b"short")
        # 拒绝后不留临时文件
        self.assertEqual(
            [n for n in os.listdir(self.dir) if n.endswith(".tmp")], [])

    def test_restart_keeps_state_and_content(self):
        ids = [self.add(n)[0] for n in range(5)]
        self.reopen()
        listing = self.store.list_images()
        self.assertEqual([m.id for m in listing], ids)
        for image_id in ids:
            self.assertEqual(
                Path(self.store.path_of(image_id)).read_bytes(),
                payload_img(image_id - 1))

    def test_repeated_restarts_identical(self):
        for n in range(10):
            self.add(n)
        fp1 = self.store.data_hash()
        files1 = sorted(os.listdir(self.dir))
        for _ in range(3):
            self.reopen()
            self.assertEqual(self.store.data_hash(), fp1)
            self.assertEqual(sorted(os.listdir(self.dir)), files1)


class TestCapacity(StoreTestBase):
    def fill(self):
        for n in range(MAX_IMAGES):
            self.add(n)
        self.assertEqual(len(self.store.list_images()), MAX_IMAGES)

    def test_cap_62_and_eviction_earliest_unmarked(self):
        self.fill()
        first = self.store.list_images()[0]
        # 第 63 张：淘汰最早入库的未标记图
        new_id, meta = self.add(99)
        ids = [m.id for m in self.store.list_images()]
        self.assertEqual(len(ids), MAX_IMAGES)
        self.assertNotIn(first.id, ids)
        self.assertIn(new_id, ids)
        self.assertFalse(
            (self.dir / f"img_{first.id:08d}.raw").exists())

    def test_eviction_skips_marked_and_honors_61(self):
        self.fill()
        # 标记最早的 5 张，淘汰应跳过它们
        earliest = self.store.list_images()[:5]
        for m in earliest:
            self.store.set_mark(m.id, True)
        victim = self.store.list_images()[5]
        self.add(200)
        ids = {m.id for m in self.store.list_images()}
        for m in earliest:
            self.assertIn(m.id, ids)
        self.assertNotIn(victim.id, ids)

        # 标记上限 61：在 62 张全在库时尝试再标一张必须报错
        marked = sum(1 for m in self.store.list_images() if m.marked)
        remain = [m for m in self.store.list_images() if not m.marked]
        for m in remain[:MAX_MARKED - marked]:
            self.store.set_mark(m.id, True)
        last = [m for m in self.store.list_images() if not m.marked][0]
        with self.assertRaises(CapacityError):
            self.store.set_mark(last.id, True)

    def test_mark_gone_after_eviction(self):
        self.fill()
        gone = self.store.list_images()[0].id
        self.add(300)
        with self.assertRaises(ImageNotFound):
            self.store.set_mark(gone, True)

    def test_unmark_then_evictable(self):
        self.fill()
        m0 = self.store.list_images()[0]
        self.store.set_mark(m0.id, True)
        self.store.set_mark(m0.id, False)
        self.add(301)
        self.assertNotIn(m0.id,
                         {m.id for m in self.store.list_images()})


class TestMarkOrdering(StoreTestBase):
    def test_concurrent_marks_serialize_in_commit_order(self):
        ids = [self.add(n)[0] for n in range(20)]
        errors = []

        def worker(seq):
            try:
                for k in range(50):
                    image_id = ids[(seq + k) % len(ids)]
                    self.store.set_mark(image_id, (seq + k) % 2 == 0)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(s,))
                   for s in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        # 重放后状态一致
        fp = self.store.data_hash()
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)
        self.assertLessEqual(
            sum(1 for m in self.store.list_images() if m.marked),
            MAX_MARKED)


class TestOutOfOrderCommit(StoreTestBase):
    """乱序提交（先开传的晚入库 -> arrival != id）的恢复正确性。

    回归：T_COMMIT 帧打包顺序为 (arrival, image_id, ...)，重放解包必须与
    之一致；否则并发收图乱序提交后，重启会把事务应用到错误的图像上，
    已确认的图丢失。
    """

    def commit_staged(self, image_id: int, n: int):
        payload = payload_img(n)
        tmp = Path(self.store.data_dir) / f"img_{image_id:08d}.tmp"
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        return self.store.add_image(image_id, payload)

    def test_out_of_order_commit_recovers_after_reopen(self):
        id_a = self.store.reserve_id()          # 先开传
        id_b = self.store.reserve_id()
        # 后预留的先入库：arrival(b) < arrival(a) 且 id_b > id_a
        mb = self.commit_staged(id_b, 21)
        ma = self.commit_staged(id_a, 22)
        self.assertLess(mb.arrival, ma.arrival)
        self.assertGreater(id_b, id_a)

        fp = self.store.data_hash()
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)
        metas = {m.id: m for m in self.store.list_images()}
        self.assertEqual(set(metas), {id_a, id_b})
        self.assertEqual(metas[id_a].arrival, ma.arrival)
        self.assertEqual(metas[id_b].arrival, mb.arrival)
        self.assertEqual(Path(self.store.path_of(id_a)).read_bytes(),
                         payload_img(22))
        self.assertEqual(Path(self.store.path_of(id_b)).read_bytes(),
                         payload_img(21))

    def test_out_of_order_commit_with_eviction_recovers(self):
        for n in range(MAX_IMAGES):
            self.add(n)
        first_ids = {m.id for m in self.store.list_images()[:4]}

        # 模拟四路并发：先预留四个 id，再乱序提交（先开传的晚入库）
        ids = [self.store.reserve_id() for _ in range(4)]
        arrivals = {}
        for k, image_id in enumerate((ids[1], ids[3], ids[0], ids[2])):
            arrivals[image_id] = self.commit_staged(image_id, 100 + k).arrival

        fp = self.store.data_hash()
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)
        metas = {m.id: m for m in self.store.list_images()}
        self.assertEqual(len(metas), MAX_IMAGES)
        # 四张新图全部在库，arrival 与提交顺序一致
        for image_id in ids:
            self.assertIn(image_id, metas)
            self.assertEqual(metas[image_id].arrival, arrivals[image_id])
        # 最早入库的 4 张未标记图已被淘汰
        for old_id in first_ids:
            self.assertNotIn(old_id, metas)
        # 再次重启结果一致
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)


class TestCheckpoint(StoreTestBase):
    def test_checkpoint_bounds_wal_and_replays(self):
        for n in range(200):
            self.add(n)
        wal_size = (self.dir / "wal.log").stat().st_size
        self.assertLess(wal_size, 128 * 1024,
                        "WAL 应被检查点控制在有界大小内")
        self.assertTrue((self.dir / "index.json").exists())
        fp = self.store.data_hash()
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)
        self.assertEqual(len(self.store.list_images()), MAX_IMAGES)

    def test_checkpoint_crash_then_rebuild(self):
        for n in range(30):
            self.add(n)
        self.store.checkpoint()
        # 模拟检查点快照损坏：必须能退回 WAL 重放（此处 WAL 已清空，
        # 结果为空状态也必须是确定的、不抛异常）
        cp = self.dir / "index.json"
        cp.write_text("{ broken json")
        store = ImageStore(str(self.dir))
        self.assertEqual(store.list_images(), [])
        store.close()


class TestHalfWriteRecovery(StoreTestBase):
    def _append_raw_frame(self, ftype: int, seq: int, payload: bytes,
                          truncate: int | None = None,
                          bad_crc: bool = False) -> None:
        crc = zlib.crc32(struct.pack("<BQ", ftype, seq) + payload) & 0xFFFFFFFF
        if bad_crc:
            crc ^= 0xDEADBEEF
        frame = HEADER.pack(WAL_MAGIC, WAL_VERSION, ftype, seq,
                            len(payload), crc) + payload
        if truncate is not None:
            frame = frame[:truncate]
        with open(self.dir / "wal.log", "ab") as fh:
            fh.write(frame)
            fh.flush()
            os.fsync(fh.fileno())

    def test_truncated_frame_is_cut_and_restart_stable(self):
        for n in range(3):
            self.add(n)
        good_fp = self.store.data_hash()
        self.store.close()
        # 追加一个被腰斩的帧（头都不完整）
        with open(self.dir / "wal.log", "ab") as fh:
            fh.write(HEADER.pack(WAL_MAGIC, WAL_VERSION, T_MARK, 999, 8, 0)[:7])
            fh.flush()
            os.fsync(fh.fileno())
        store = ImageStore(str(self.dir))
        self.assertEqual(store.data_hash(), good_fp)
        wal_after = (self.dir / "wal.log").read_bytes()
        self.assertNotIn(struct.pack("<Q", 999), wal_after)
        # 再次重启结果一致
        store.close()
        store2 = ImageStore(str(self.dir))
        self.assertEqual(store2.data_hash(), good_fp)
        store2.close()

    def test_bad_crc_frame_treated_as_end_of_log(self):
        good_fp = self.store.data_hash()
        self.store.close()
        self._append_raw_frame(T_MARK, 998, struct.pack("<I?", 1, True),
                               bad_crc=True)
        store = ImageStore(str(self.dir))
        self.assertEqual(store.data_hash(), good_fp)
        store.close()

    def test_begin_without_commit_rolls_back_keeps_old(self):
        # 已有两张已提交旧图与一个标记
        old_ids = [self.add(n)[0] for n in range(2)]
        self.store.set_mark(old_ids[0], True)
        before = self.store.data_hash()
        self.store.close()

        # 手工制造“BEGIN_ADD + 临时文件存在、无 COMMIT”的半写现场
        rid = 999
        self._append_raw_frame(T_BEGIN_ADD, 900,
                               struct.pack("<II", rid, 12345))
        tmp = self.dir / f"img_{rid:08d}.tmp"
        tmp.write_bytes(payload_img(7))
        store = ImageStore(str(self.dir))
        # 旧图与原标记完整保留，半写事务回滚
        self.assertEqual(store.data_hash(), before)
        self.assertFalse(tmp.exists())
        self.assertEqual(len(store.list_images()), 2)
        self.assertTrue(store.get(old_ids[0]).marked)
        # 回滚后仍可继续正常收图
        new_id = store.reserve_id()
        payload = payload_img(11)
        tmp = Path(store.data_dir) / f"img_{new_id:08d}.tmp"
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        store.add_image(new_id, payload)
        self.assertEqual(len(store.list_images()), 3)
        store.close()

    def test_commit_replays_idempotently_and_removes_evicted(self):
        ids = [self.add(n)[0] for n in range(MAX_IMAGES + 3)]
        self.store.close()
        # 模拟 COMMIT 已落盘但旧图文件 unlink 未完成的现场：
        # 人为把一张已淘汰图“复活”，重启后必须再被清掉且状态唯一
        store = ImageStore(str(self.dir))
        fp = store.data_hash()
        current_ids = {m.id for m in store.list_images()}
        evicted = [i for i in ids if i not in current_ids][0]
        ghost = self.dir / f"img_{evicted:08d}.raw"
        ghost.write_bytes(payload_img(evicted))
        store.close()
        store2 = ImageStore(str(self.dir))
        self.assertEqual(store2.data_hash(), fp)
        self.assertFalse(ghost.exists())
        store2.close()

    def test_orphan_files_cleaned_on_recovery(self):
        self.add(1)
        self.store.close()
        (self.dir / "img_00000777.raw").write_bytes(b"x" * 10)
        (self.dir / "img_00000888.tmp").write_bytes(b"y" * 10)
        store = ImageStore(str(self.dir))
        names = os.listdir(self.dir)
        self.assertNotIn("img_00000777.raw", names)
        self.assertNotIn("img_00000888.tmp", names)
        store.close()


class TestStressInProcess(StoreTestBase):
    def test_mixed_concurrent_load(self):
        stop = threading.Event()

        def writer():
            n = 0
            while not stop.is_set():
                image_id = self.store.reserve_id()
                payload = payload_img(n)
                tmp = Path(self.store.data_dir) / f"img_{image_id:08d}.tmp"
                with open(tmp, "wb") as fh:
                    fh.write(payload)
                    fh.flush()
                    os.fsync(fh.fileno())
                self.store.add_image(image_id, payload)
                n += 1
                time.sleep(0.001)

        def marker():
            rnd = random.Random(42)
            while not stop.is_set():
                metas = self.store.list_images()
                if metas:
                    m = rnd.choice(metas)
                    try:
                        self.store.set_mark(m.id, rnd.random() < 0.5)
                    except ImageNotFound:
                        pass
                time.sleep(0.0015)

        threads = [threading.Thread(target=writer),
                   threading.Thread(target=writer),
                   threading.Thread(target=marker)]
        for t in threads:
            t.start()
        time.sleep(3)
        stop.set()
        for t in threads:
            t.join()
        stats = self.store.stats()
        self.assertLessEqual(stats["count"], MAX_IMAGES)
        self.assertLessEqual(stats["marked"], MAX_MARKED)
        fp = self.store.data_hash()
        self.reopen()
        self.assertEqual(self.store.data_hash(), fp)
        # 磁盘上每张图都能被元数据解释，无孤儿
        raws = [n for n in os.listdir(self.dir) if n.endswith(".raw")]
        self.assertEqual(len(raws), stats["count"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

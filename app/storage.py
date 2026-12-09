"""自建 WAL 持久化引擎。

设计目标
========
* 所有写操作（收图 / 标记）先写 WAL 并 fsync，成功后才向调用方返回。
* 收图 = 两阶段事务：
    （事务内落 tmp 并 fsync）-> BEGIN_ADD(seq,id,crc)
    -> 临时文件 rename 成最终文件（含目录 fsync）
    -> 追加 COMMIT(seq) 并 fsync —— 原子提交点
    -> 应用内存状态、清理被淘汰的旧图文件。
  标记 = 单帧原子操作 MARK(seq,id,marked)。
* COMMIT 的 fsync 是唯一的原子提交点：提交点之前的崩溃由恢复流程回滚
  （删 tmp / 孤儿 raw），提交点之后的崩溃由恢复流程按 COMMIT 记录重做
  （补删被淘汰文件）。淘汰文件的 unlink 只发生在提交点之后，绝不会出现
  “元数据在库而文件已删”的不可收敛窗口。
* 崩溃恢复：
    - 有 BEGIN_ADD 无 COMMIT：事务未提交，删除临时文件，保留旧图与原标记；
    - 有 COMMIT：新图已就位，按帧内容淘汰旧图（删除旧文件），结果可重放；
    - 半写帧（CRC 不符 / 截断）视为日志结束点，原样截断，再次重启结果一致。
* 容量：图像目录最多 62 张，其中最多 61 张标记（始终留至少 1 张可淘汰图）。
  满额收新图时淘汰最早入库（arrival 最小）的未标记图。
* 暂存文件只在提交事务内、持锁状态下短暂存在（卷上任意时刻至多 1 个），
  收流阶段不落盘：62 张在库时多路并发收图也不会顶破 64 MiB 卷预算。
* 检查点：WAL 超过阈值时把内存状态原子快照为 index.json 并清空 WAL，
  保证 WAL 文件本身有界，磁盘占用不随收图量增长。检查点只是优化：
  写失败（如卷临时紧张）仅记录日志，不影响已提交事务，下帧后重试。

帧格式（小端）
==============
magic(4) | ver(1)=1 | type(1) | seq(8) | payload_len(4) | crc32(4) | payload
固定头 22 字节；crc32 覆盖 type/seq/payload。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import struct
import threading
import zlib
from dataclasses import dataclass

log = logging.getLogger("retention")

# ---- 业务常量 -------------------------------------------------------------
IMAGE_SIDE = 1024
IMAGE_SIZE = IMAGE_SIDE * IMAGE_SIDE          # 8 位灰度，1 MiB
MAX_IMAGES = 62
MAX_MARKED = 61

# ---- WAL 常量 -------------------------------------------------------------
WAL_MAGIC = b"RIMG"
WAL_VERSION = 1
HEADER = struct.Struct("<4sBBQII")            # magic, ver, type, seq, plen, crc
HEADER_SIZE = HEADER.size                     # 22

T_BEGIN_ADD = 1
T_COMMIT = 2
T_MARK = 3

CHECKPOINT_NAME = "index.json"
WAL_NAME = "wal.log"
TMP_SUFFIX = ".tmp"
IMG_PREFIX = "img_"
IMG_SUFFIX = ".raw"

# WAL 超过该字节数就在提交后做一次检查点（保持磁盘占用有界）
WAL_CHECKPOINT_THRESHOLD = 64 * 1024


class StorageError(Exception):
    """存储层通用错误。"""


class CapacityError(StorageError):
    """容量限制（如 61 张标记上限）。"""


class ImageNotFound(StorageError):
    """图像已被淘汰或不存在（前端应提示重选）。"""


@dataclass(frozen=True)
class ImageMeta:
    id: int
    crc32: int
    arrival: int
    marked: bool

    def to_dict(self) -> dict:
        return {"id": self.id, "crc32": self.crc32,
                "arrival": self.arrival, "marked": self.marked}


def _fsync_dir(path: str) -> None:
    """fsync 目录，保证该目录下 rename/unlink/create 已落盘。"""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _img_path(data_dir: str, image_id: int) -> str:
    return os.path.join(data_dir, f"{IMG_PREFIX}{image_id:08d}{IMG_SUFFIX}")


def _tmp_path(data_dir: str, image_id: int) -> str:
    return os.path.join(data_dir, f"{IMG_PREFIX}{image_id:08d}{TMP_SUFFIX}")


class ImageStore:
    """线程安全的 WAL 图像保留存储（单进程单实例使用）。"""

    def __init__(self, data_dir: str) -> None:
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._images: dict[int, ImageMeta] = {}
        self._pending: dict[int, int] = {}       # 未提交 BEGIN_ADD: id -> crc32
        self._next_id = 1
        self._arrival_counter = 0
        self._wal_seq = 0
        self._wal_size = 0
        self._wal = None
        self._recover()

    # ------------------------------------------------------------------ #
    # 启动恢复
    # ------------------------------------------------------------------ #
    def _recover(self) -> None:
        wal_path = os.path.join(self.data_dir, WAL_NAME)
        cp_path = os.path.join(self.data_dir, CHECKPOINT_NAME)

        # 1) 加载检查点快照（原子 rename 产物，要么完整要么不存在）
        if os.path.exists(cp_path):
            try:
                with open(cp_path, "r", encoding="utf-8") as fh:
                    snap = json.load(fh)
                self._images = {
                    int(item["id"]): ImageMeta(
                        id=int(item["id"]),
                        crc32=int(item["crc32"]),
                        arrival=int(item["arrival"]),
                        marked=bool(item["marked"]),
                    )
                    for item in snap["images"]
                }
                self._next_id = int(snap["next_id"])
                self._arrival_counter = int(snap["arrival_counter"])
                self._wal_seq = int(snap["wal_seq"])
            except (OSError, ValueError, KeyError, TypeError) as exc:
                # 快照损坏不致命：从空状态重放全部 WAL
                log.warning("checkpoint unreadable, rebuilding from WAL: %s", exc)
                self._images.clear()
                self._next_id = 1
                self._arrival_counter = 0
                self._wal_seq = 0

        # 2) 顺序重放 WAL；未提交的 BEGIN_ADD 收集到 self._pending
        self._pending = {}
        valid_end = 0
        if os.path.exists(wal_path):
            with open(wal_path, "rb") as wal:
                while True:
                    head = wal.read(HEADER_SIZE)
                    if not head:
                        break
                    if len(head) < HEADER_SIZE:
                        log.warning("WAL truncated header at %d", wal.tell())
                        break
                    try:
                        magic, ver, ftype, seq, plen, crc = HEADER.unpack(head)
                    except struct.error:
                        break
                    if magic != WAL_MAGIC or ver != WAL_VERSION:
                        log.warning("WAL bad magic/version, stop replay at %d",
                                    wal.tell())
                        break
                    payload = wal.read(plen) if plen else b""
                    if len(payload) < plen:
                        log.warning("WAL truncated payload, stop replay")
                        break
                    if (zlib.crc32(struct.pack("<BQ", ftype, seq) + payload)
                            & 0xFFFFFFFF) != crc:
                        log.warning("WAL crc mismatch, stop replay at frame seq=%s",
                                    seq)
                        break
                    valid_end = wal.tell()
                    self._apply_frame(ftype, seq, payload)

            # 3) 截断半写帧（未通过校验的尾部），再次重启结果一致
            if valid_end != os.path.getsize(wal_path):
                with open(wal_path, "r+b") as wal:
                    wal.truncate(valid_end)
                    wal.flush()
                    os.fsync(wal.fileno())

        # 4) 回滚未提交事务：删除临时文件，状态保持旧图旧标记
        for image_id in self._pending:
            tp = _tmp_path(self.data_dir, image_id)
            if os.path.exists(tp):
                os.unlink(tp)
        if self._pending:
            _fsync_dir(self.data_dir)
            log.info("rolled back %d uncommitted add transaction(s)",
                     len(self._pending))
        self._pending = {}

        # 5) 清理孤儿文件（.tmp / 无 WAL 依据的图像）
        self._cleanup_orphans()

        # 6) 打开 WAL 追加句柄，并把已重放状态固化为检查点
        self._wal = open(wal_path, "ab")
        self._wal_size = os.path.getsize(wal_path)
        self._checkpoint_locked(force=True)

        log.info(
            "recovery done: images=%d marked=%d next_id=%d wal_seq=%d",
            len(self._images),
            sum(1 for m in self._images.values() if m.marked),
            self._next_id, self._wal_seq,
        )

    def _apply_frame(self, ftype: int, seq: int, payload: bytes) -> None:
        """把一帧已校验的 WAL 记录应用到内存状态。幂等可重放。"""
        if ftype == T_BEGIN_ADD:
            image_id, crc = struct.unpack("<II", payload)
            # 即使该帧在检查点序号之前（seq <= wal_seq），也可能存在
            # “检查点后才 COMMIT”的在途事务，pending 登记必须保留
            self._pending.setdefault(image_id, crc)
            self._next_id = max(self._next_id, image_id + 1)
            if seq <= self._wal_seq:
                return

        if seq <= self._wal_seq:
            return                                   # 检查点之前的旧帧
        self._wal_seq = seq

        if ftype == T_BEGIN_ADD:
            return

        elif ftype == T_COMMIT:
            # 字段顺序必须与 add_image 的 pack 完全一致：
            # (arrival, image_id, evicted_id, ...)。先后乱序提交时
            # arrival != image_id，错位会把事务应用到错误的图像上。
            (arrival, image_id, evicted_id, evicted_arrival,
             evicted_marked, evicted_crc) = struct.unpack("<QII??I", payload)
            if image_id in self._images:
                self._pending.pop(image_id, None)
                return                               # 已应用过（重复重放）
            crc = self._pending.pop(image_id, None)
            if crc is None:
                # 有 COMMIT 却无对应 BEGIN_ADD：检查点之后不应出现，
                # 保守跳过且不构造 crc=0 的假图像
                log.warning("COMMIT without BEGIN_ADD for id=%s, skip",
                            image_id)
                return
            # 淘汰旧图（崩溃可能发生在 unlink 前后，两个方向都要收敛）
            if evicted_id != 0 and evicted_id in self._images:
                del self._images[evicted_id]
            old_path = _img_path(self.data_dir, evicted_id)
            if evicted_id != 0 and os.path.exists(old_path):
                os.unlink(old_path)
            # 新图文件必须真实存在：若 rename 在崩溃前未完成，
            # 该事务视为不完整，不建立元数据（其残留 tmp 由孤儿清理回收）
            new_path = _img_path(self.data_dir, image_id)
            if not os.path.exists(new_path):
                log.warning(
                    "COMMIT for id=%s but raw file missing: "
                    "treating transaction as incomplete", image_id)
                self._arrival_counter = max(self._arrival_counter, arrival)
                return
            self._arrival_counter = max(self._arrival_counter, arrival)
            self._images[image_id] = ImageMeta(
                id=image_id, crc32=crc, arrival=arrival, marked=False)

        elif ftype == T_MARK:
            image_id, marked = struct.unpack("<I?", payload)
            if image_id in self._images:
                meta = self._images[image_id]
                self._images[image_id] = ImageMeta(
                    meta.id, meta.crc32, meta.arrival, marked)

        else:
            log.warning("unknown WAL frame type %d seq=%d, skip", ftype, seq)

    def _cleanup_orphans(self) -> None:
        known = {_img_path(self.data_dir, i) for i in self._images}
        removed = 0
        for name in os.listdir(self.data_dir):
            full = os.path.join(self.data_dir, name)
            if not os.path.isfile(full):
                continue
            if name.endswith(TMP_SUFFIX):
                os.unlink(full)
                removed += 1
            elif (name.startswith(IMG_PREFIX) and name.endswith(IMG_SUFFIX)
                  and full not in known):
                os.unlink(full)
                removed += 1
        if removed:
            _fsync_dir(self.data_dir)
            log.info("removed %d orphan file(s)", removed)

    # ------------------------------------------------------------------ #
    # WAL 基础操作
    # ------------------------------------------------------------------ #
    def _append_frame(self, ftype: int, payload: bytes) -> int:
        """调用方持锁。追加一帧并 fsync，返回该帧序号。

        写失败（如卷临时紧张）时把 WAL 截回帧起点并回退序号：绝不在
        日志中间留下半帧——否则恢复时会把截点之后所有已提交帧一并丢弃。
        """
        start = self._wal_size
        self._wal_seq += 1
        seq = self._wal_seq
        crc = zlib.crc32(struct.pack("<BQ", ftype, seq) + payload) & 0xFFFFFFFF
        try:
            self._wal.write(HEADER.pack(
                WAL_MAGIC, WAL_VERSION, ftype, seq, len(payload), crc))
            self._wal.write(payload)
            self._wal.flush()
            os.fsync(self._wal.fileno())
        except OSError:
            self._wal_seq -= 1
            try:
                self._wal.flush()
            except OSError:
                pass
            try:
                os.ftruncate(self._wal.fileno(), start)
                os.fsync(self._wal.fileno())
            except OSError:
                log.error("wal truncate-back failed at %d", start,
                          exc_info=True)
            self._wal_size = start
            raise
        self._wal_size += HEADER_SIZE + len(payload)
        return seq

    def _checkpoint_locked(self, force: bool = False) -> None:
        """调用方持锁。原子快照内存状态并清空 WAL。

        存在未提交的两阶段事务时绝不做检查点：否则崩溃后从快照恢复会
        丢失 pending 登记，使 WAL 里残留的 BEGIN_ADD/COMMIT 无法配对。

        检查点只是控制 WAL 体积的优化，不是正确性所系：任何 OSError
        （如卷临时紧张）都只记录日志并保留 WAL，下一帧之后自然重试，
        绝不让已提交的事务因为快照写失败而对调用方报错。
        """
        if not force and self._wal_size < WAL_CHECKPOINT_THRESHOLD:
            return
        if self._pending:
            log.info("skip checkpoint: %d in-flight transaction(s)",
                     len(self._pending))
            return
        snap = {
            "version": 1,
            "images": [m.to_dict() for m in self._images.values()],
            "next_id": self._next_id,
            "arrival_counter": self._arrival_counter,
            "wal_seq": self._wal_seq,
        }
        tmp_cp = os.path.join(self.data_dir, CHECKPOINT_NAME + ".tmp")
        cp_path = os.path.join(self.data_dir, CHECKPOINT_NAME)
        try:
            with open(tmp_cp, "w", encoding="utf-8") as fh:
                json.dump(snap, fh, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            os.rename(tmp_cp, cp_path)
            _fsync_dir(self.data_dir)
        except OSError:
            # 快照失败：WAL 原样保留（重放幂等），下一帧后重试
            log.warning("checkpoint snapshot failed; will retry",
                        exc_info=True)
            try:
                if os.path.exists(tmp_cp):
                    os.unlink(tmp_cp)
            except OSError:
                pass
            return
        # 清空 WAL；失败不致命（快照已生效，旧帧重放幂等）
        wal_path = os.path.join(self.data_dir, WAL_NAME)
        try:
            self._wal.close()
            with open(wal_path, "wb") as trunc:
                trunc.flush()
                os.fsync(trunc.fileno())
        except OSError:
            log.warning("wal truncate after checkpoint failed",
                        exc_info=True)
        finally:
            if self._wal is None or self._wal.closed:
                self._wal = open(wal_path, "ab")
            try:
                self._wal_size = os.path.getsize(wal_path)
            except OSError:
                self._wal_size = 0

    # ------------------------------------------------------------------ #
    # 对外 API
    # ------------------------------------------------------------------ #
    def reserve_id(self) -> int:
        """预留一个图像 ID（收流前调用，避免持锁等慢客户端）。"""
        with self._lock:
            image_id = self._next_id
            self._next_id += 1
            return image_id

    def add_image(self, image_id: int, content: bytes) -> ImageMeta:
        """提交一张图（两阶段 WAL 事务，落盘后才返回）。

        调用方应已通过 reserve_id 拿到 id。临时文件可由调用方预先暂存
        （img_<id>.tmp 已写齐并 fsync，单测走该路径）；若不存在，本方法
        在事务内把 content 落盘为 tmp——持锁串行，卷上任意时刻至多一个
        暂存文件，配合内存收流，多路并发收图也不会顶破卷预算。

        提交顺序：BEGIN_ADD -> rename(tmp->raw) -> COMMIT+fsync（原子提交
        点）-> 应用内存状态 -> 清理被淘汰文件。COMMIT 之前的崩溃由恢复流程
        回滚，之后的崩溃按 COMMIT 记录重做，两个方向都收敛。
        """
        if len(content) != IMAGE_SIZE:
            raise StorageError(
                f"expect {IMAGE_SIZE} bytes 8-bit gray, got {len(content)}")
        with self._lock:
            if image_id in self._images:
                raise StorageError(f"image id {image_id} already committed")
            crc = zlib.crc32(content) & 0xFFFFFFFF
            tmp_path = _tmp_path(self.data_dir, image_id)
            final_path = _img_path(self.data_dir, image_id)
            if os.path.exists(final_path):
                raise StorageError(f"final file already exists: {final_path}")

            # 满额淘汰：先只读地选出 arrival 最小的未标记图（不改动状态），
            # 容量类错误在任何磁盘写入之前抛出
            victim = None
            if len(self._images) >= MAX_IMAGES:
                victim = min(
                    (m for m in self._images.values() if not m.marked),
                    key=lambda m: m.arrival,
                    default=None,
                )
                if victim is None:
                    # 62 张全被标记——受 61 标记上限保护不应发生
                    raise CapacityError(
                        "no unmarked image available to evict")
            evicted_id = victim.id if victim is not None else 0
            evicted_arrival = victim.arrival if victim is not None else 0
            evicted_marked = victim.marked if victim is not None else False
            evicted_crc = victim.crc32 if victim is not None else 0
            arrival = self._arrival_counter + 1

            committed = False
            try:
                if not os.path.exists(tmp_path):
                    # 事务内暂存：写齐并 fsync，随后 rename 原子可见
                    with open(tmp_path, "wb") as fh:
                        fh.write(content)
                        fh.flush()
                        os.fsync(fh.fileno())

                # 阶段 1：WAL 记 BEGIN_ADD 并 fsync（崩溃点 A 之后：可回滚）
                self._append_frame(T_BEGIN_ADD,
                                   struct.pack("<II", image_id, crc))
                self._pending[image_id] = crc

                # 阶段 2：临时文件 rename 成最终文件（原子可见，目录 fsync）
                os.rename(tmp_path, final_path)
                _fsync_dir(self.data_dir)

                # 阶段 3：WAL 记 COMMIT 并 fsync —— 原子提交点，
                # 只有通过这里才对调用方报成功
                self._append_frame(
                    T_COMMIT,
                    struct.pack("<QII??I", arrival, image_id, evicted_id,
                                evicted_arrival, evicted_marked, evicted_crc))
                committed = True

                # 提交点之后才应用内存状态
                self._arrival_counter = arrival
                meta = ImageMeta(id=image_id, crc32=crc,
                                 arrival=arrival, marked=False)
                self._images[image_id] = meta
                if victim is not None:
                    del self._images[victim.id]
                self._pending.pop(image_id, None)
            except BaseException:
                # 事务失败：回滚内存登记；未提交的落盘残留尽力清理，
                # 恢复流程（孤儿回收 / BEGIN 无 COMMIT 回滚）亦会收敛
                self._pending.pop(image_id, None)
                if not committed:
                    for path in (tmp_path, final_path):
                        try:
                            if os.path.exists(path):
                                os.unlink(path)
                        except OSError:
                            log.warning("rollback cleanup failed: %s", path,
                                        exc_info=True)
                    try:
                        _fsync_dir(self.data_dir)
                    except OSError:
                        pass
                raise

            # 淘汰文件清理（best-effort）：崩溃或失败都由恢复流程按
            # COMMIT 记录补删，两个方向都收敛
            if evicted_id:
                victim_path = _img_path(self.data_dir, evicted_id)
                try:
                    if os.path.exists(victim_path):
                        os.unlink(victim_path)
                        _fsync_dir(self.data_dir)
                except OSError:
                    log.warning("evicted file cleanup failed: %s",
                                victim_path, exc_info=True)

            self._checkpoint_locked()
            return meta

    def discard_tmp(self, image_id: int) -> None:
        """收流失败/校验失败时清理预留的临时文件。"""
        with self._lock:
            tp = _tmp_path(self.data_dir, image_id)
            if os.path.exists(tp):
                os.unlink(tp)
                _fsync_dir(self.data_dir)

    def set_mark(self, image_id: int, marked: bool) -> ImageMeta:
        """标记 / 取消标记。按 WAL 提交顺序串行生效。"""
        with self._lock:
            meta = self._images.get(image_id)
            if meta is None:
                raise ImageNotFound(
                    f"image {image_id} 已淘汰或不存在，请重新选择")
            if marked and not meta.marked:
                marked_count = sum(1 for m in self._images.values() if m.marked)
                if marked_count >= MAX_MARKED:
                    raise CapacityError(
                        f"最多标记 {MAX_MARKED} 张，请先取消其它标记")
            if marked == meta.marked:
                return meta
            self._append_frame(T_MARK, struct.pack("<I?", image_id, marked))
            meta = ImageMeta(meta.id, meta.crc32, meta.arrival, marked)
            self._images[image_id] = meta
            self._checkpoint_locked()
            return meta

    def list_images(self) -> list[ImageMeta]:
        with self._lock:
            return sorted(self._images.values(), key=lambda m: m.arrival)

    def get(self, image_id: int) -> ImageMeta:
        with self._lock:
            meta = self._images.get(image_id)
            if meta is None:
                raise ImageNotFound(
                    f"image {image_id} 已淘汰或不存在，请重新选择")
            return meta

    def path_of(self, image_id: int) -> str:
        with self._lock:
            if image_id not in self._images:
                raise ImageNotFound(
                    f"image {image_id} 已淘汰或不存在，请重新选择")
            return _img_path(self.data_dir, image_id)

    def stats(self) -> dict:
        with self._lock:
            marked = sum(1 for m in self._images.values() if m.marked)
            return {
                "count": len(self._images),
                "marked": marked,
                "max_images": MAX_IMAGES,
                "max_marked": MAX_MARKED,
                "image_size": IMAGE_SIZE,
            }

    def checkpoint(self) -> None:
        with self._lock:
            self._checkpoint_locked(force=True)

    def close(self) -> None:
        with self._lock:
            if self._wal is not None:
                self._checkpoint_locked(force=True)
                self._wal.close()
                self._wal = None

    def data_hash(self) -> str:
        """测试辅助：当前状态的稳定指纹。"""
        with self._lock:
            parts = [
                f"{m.id}:{m.arrival}:{m.crc32}:{int(m.marked)}"
                for m in sorted(self._images.values(), key=lambda x: x.arrival)
            ]
            return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]

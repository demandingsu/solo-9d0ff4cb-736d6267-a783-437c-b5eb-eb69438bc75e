#!/usr/bin/env python3
"""本地 Python 样例：模拟显微相机持续送 1024x1024 8 位灰度原图。

纯标准库实现，无需第三方依赖。

用法
====
  python send_sample.py --url http://127.0.0.1:8000 --count 200 --verify
  python send_sample.py --count 50 --concurrency 4
  python send_sample.py --mark 3          # 顺手把前 3 张标记保留

生成规则：每张图为确定性图案（渐变 + 图像序号点阵），
回读后逐字节比对并核对 CRC32，验证落盘内容与发送内容完全一致。
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import urllib.error
import urllib.request
import zlib

SIDE = 1024
SIZE = SIDE * SIDE


def make_gray(index: int) -> bytes:
    """生成一张 1 MiB 的 8 位灰度图：横向渐变 + 序号条带，内容确定。"""
    row = bytearray(SIDE)
    for x in range(SIDE):
        row[x] = (x + index * 7) & 0xFF
    img = bytearray()
    band = index * 37 % SIDE
    for y in range(SIDE):
        if band <= y < band + 8:          # 序号条带，便于人工辨认
            img.extend(bytes([(index >> ((y - band) % 8)) & 0xFF]) * SIDE)
        else:
            img.extend(row)
    assert len(img) == SIZE
    return bytes(img)


def post_image(base: str, payload: bytes, timeout: float = 30) -> dict:
    req = urllib.request.Request(
        base.rstrip("/") + "/api/images", data=payload, method="POST",
        headers={"Content-Type": "application/x-raw-gray"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise SystemExit(f"上传失败 HTTP {exc.code}: {detail}") from exc


def fetch_raw(base: str, image_id: int, timeout: float = 30) -> bytes:
    with urllib.request.urlopen(
            f"{base.rstrip('/')}/api/images/{image_id}/raw",
            timeout=timeout) as resp:
        data = resp.read()
        assert resp.headers["Content-Length"] == str(SIZE)
        return data


def set_mark(base: str, image_id: int, marked: bool) -> dict:
    req = urllib.request.Request(
        f"{base.rstrip('/')}/api/images/{image_id}/mark",
        data=json.dumps({"marked": marked}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        print(f"  标记 #{image_id} 失败 HTTP {exc.code}: "
              f"{exc.read().decode(errors='replace')}")
        return {}


def main() -> int:
    ap = argparse.ArgumentParser(description="显微相机送图样例（纯标准库）")
    ap.add_argument("--url", default="http://127.0.0.1:8000")
    ap.add_argument("--count", type=int, default=10, help="发送张数")
    ap.add_argument("--concurrency", type=int, default=1)
    ap.add_argument("--verify", action="store_true",
                    help="每张提交成功后立即回读逐字节校验")
    ap.add_argument("--mark", type=int, default=0,
                    help="将前 N 张（仍在库时）标记保留")
    args = ap.parse_args()

    sent = [0]
    lock = threading.Lock()
    errors: list[str] = []

    def worker(indices: list[int]) -> None:
        for i in indices:
            payload = make_gray(i)
            try:
                result = post_image(args.url, payload)
                meta = result["image"]
                image_id = meta["id"]
                with lock:
                    sent[0] += 1
                    n = sent[0]
                crc_local = zlib.crc32(payload) & 0xFFFFFFFF
                assert crc_local == meta["crc32"], "CRC32 与服务端不一致"
                extra = ""
                if args.verify:
                    back = fetch_raw(args.url, image_id)
                    assert back == payload, f"#{image_id} 回读内容不一致"
                    extra = " 回读校验OK"
                if n % 20 == 0 or n == args.count:
                    print(f"[{n}/{args.count}] 序号#{i} -> 库ID#{image_id}"
                          f" 标记={meta['marked']}{extra} 统计={result['stats']}")
            except Exception as exc:  # noqa: BLE001 - 样例脚本简单收口
                with lock:
                    errors.append(f"#{i}: {exc}")

    all_idx = list(range(args.count))
    if args.concurrency <= 1:
        worker(all_idx)
    else:
        threads = []
        for t in range(args.concurrency):
            th = threading.Thread(
                target=worker, args=(all_idx[t::args.concurrency],))
            threads.append(th)
            th.start()
        for th in threads:
            th.join()

    if args.mark > 0:
        with urllib.request.urlopen(
                f"{args.url.rstrip('/')}/api/images", timeout=30) as resp:
            listing = json.loads(resp.read().decode())
        for meta in listing["images"][: args.mark]:
            set_mark(args.url, meta["id"], True)

    if errors:
        print("存在失败：", file=sys.stderr)
        for e in errors:
            print(" -", e, file=sys.stderr)
        return 1
    print(f"完成：成功 {sent[0]}/{args.count} 张，"
          f"并发={args.concurrency}，回读校验={'开' if args.verify else '关'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

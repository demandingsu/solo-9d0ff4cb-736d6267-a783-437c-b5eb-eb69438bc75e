"""测试公共辅助：服务进程管理、灰度图生成、RSS/磁盘采样。

用独立子进程跑真实服务（python -m app.web），测试脚本本身不导入 flask，
全部走 HTTP，崩溃恢复用 os.kill(SIGKILL) 模拟强杀。
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SIDE = 1024
SIZE = SIDE * SIDE
MIB = 1024 * 1024
DISK_BUDGET = 64 * MIB
RSS_BUDGET_MIB = 24


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def make_gray(index: int) -> bytes:
    """确定性 1 MiB 灰度图（与样例脚本相互独立的实现）。"""
    line = bytes((x + index * 13) & 0xFF for x in range(SIDE))
    return (line * SIDE)


def crc(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def http(method: str, url: str, body=None, timeout=30, headers=None):
    if body is None or isinstance(body, bytes):
        data = body
    else:
        # dict/list -> JSON，并自动带上 Content-Type
        data = json.dumps(body).encode()
        headers = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(
        url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw.decode(errors="replace")}


def dir_size(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except FileNotFoundError:
                pass
    return total


def list_data_files(path: Path) -> list[str]:
    out = []
    for root, _dirs, files in os.walk(path):
        for name in files:
            out.append(os.path.relpath(os.path.join(root, name), path))
    return sorted(out)


def read_rss_kib(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (FileNotFoundError, ProcessLookupError):
        return None
    return None


class Server:
    """真实服务子进程，支持强杀与同卷重启。"""

    def __init__(self, data_dir: Path, port: int | None = None,
                 python: str | None = None) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.port = port or free_port()
        self.python = python or os.environ.get(
            "TEST_PYTHON", str(ROOT / ".venv" / "bin" / "python"))
        self.proc: subprocess.Popen | None = None
        self._sampler = None
        self._stop_sampler = threading.Event()
        self.rss_peak_kib = 0
        self.rss_base_kib = 0
        self.disk_peak = 0
        self._log_fh = None
        self.log_path: Path | None = None

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self, sample: bool = False) -> None:
        env = os.environ.copy()
        env.update({
            "RETENTION_DATA": str(self.data_dir),
            "PORT": str(self.port),
            "HOST": "127.0.0.1",
            "WEB_THREADS": "8",
            "LOG_LEVEL": "WARNING",
            "PYTHONUNBUFFERED": "1",
            # 子进程以 -I 运行时不读该变量；非 -I 时保证 app 包可被导入
            "PYTHONPATH": str(ROOT),
        })
        # 服务运行日志放在数据卷之外：64 MiB 预算只统计原图/WAL/检查点/临时文件
        self.log_path = ROOT / "test-runs" / "server-logs" / \
            f"{self.data_dir.name}.log"
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            [self.python, "run.py"], cwd=ROOT, env=env,
            stdout=self._log_fh, stderr=subprocess.STDOUT)
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                status, _ = http("GET", f"{self.base}/healthz", timeout=2)
            except (urllib.error.URLError, ConnectionError, OSError):
                status = 0
            if status == 200:
                break
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"server exited early (rc={self.proc.returncode}); "
                    f"see {self.log_path}")
            time.sleep(0.1)
        else:
            self.proc.kill()
            raise RuntimeError(
                f"server did not become ready on {self.base}; "
                f"see {self.log_path}")
        # 空载基线（预热一次请求后采样）
        http("GET", f"{self.base}/api/state")
        time.sleep(0.3)
        rss = read_rss_kib(self.proc.pid)
        self.rss_base_kib = rss or 0
        self.rss_peak_kib = self.rss_base_kib
        if sample:
            self._stop_sampler.clear()
            self._sampler = threading.Thread(
                target=self._sample_loop, daemon=True)
            self._sampler.start()

    def _sample_loop(self) -> None:
        while not self._stop_sampler.is_set():
            rss = read_rss_kib(self.proc.pid)
            if rss:
                self.rss_peak_kib = max(self.rss_peak_kib, rss)
            try:
                self.disk_peak = max(self.disk_peak, dir_size(self.data_dir))
            except FileNotFoundError:
                pass
            self._stop_sampler.wait(0.05)

    def stop(self, sig: int = 15, timeout: float = 15) -> None:
        if not self.proc or self.proc.poll() is not None:
            return
        self.proc.send_signal(sig)
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self._stop_sampler.set()
        if self._sampler:
            self._sampler.join(timeout=2)
        if self._log_fh and not self._log_fh.closed:
            self._log_fh.close()

    def kill9(self) -> None:
        """SIGKILL 强杀：无优雅退出机会，模拟断电/崩溃。"""
        assert self.proc and self.proc.poll() is None
        self._stop_sampler.set()
        if self._sampler:
            self._sampler.join(timeout=2)
        os.kill(self.proc.pid, 9)
        self.proc.wait(timeout=10)

    def restart(self, sig: int = 9) -> None:
        if sig == 9:
            self.kill9()
        else:
            self.stop(sig=sig)
        self.start(sample=self._sampler is not None)

    def rss_delta_mib(self) -> float:
        return (self.rss_peak_kib - self.rss_base_kib) / 1024

    def cleanup(self) -> None:
        self.stop()
        shutil.rmtree(self.data_dir, ignore_errors=True)


def snapshot_state(srv: Server) -> dict:
    """通过 API 取得完整状态指纹（含每张图内容 CRC）。"""
    _, data = http("GET", f"{srv.base}/api/images")
    images = {m["id"]: dict(m) for m in data["images"]}
    # 逐张回读并核对长度与 CRC，验证内容与元数据一致
    for image_id, meta in images.items():
        raw = fetch_raw_bytes(srv, image_id)
        assert len(raw) == SIZE, f"bad raw size for {image_id}"
        assert crc(raw) == meta["crc32"], f"crc mismatch for {image_id}"
    return {
        "images": images,
        "stats": data["stats"],
        "fingerprint": "|".join(
            f"{i}:{m['arrival']}:{m['crc32']}:{int(m['marked'])}"
            for i, m in sorted(images.items())),
    }


def fetch_raw_bytes(srv: Server, image_id: int) -> bytes:
    url = f"{srv.base}/api/images/{image_id}/raw"
    with urllib.request.urlopen(url, timeout=30) as resp:
        return resp.read()


def upload(srv: Server, payload: bytes, raw_socket: bool = False,
           slow: bool = False):
    """上传一张图；raw_socket/slow 供崩溃测试用。返回 (status, body)。"""
    if not raw_socket:
        return http("POST", f"{srv.base}/api/images", body=payload,
                    headers={"Content-Type": "application/x-raw-gray"})
    # 裸 socket，慢速发送，便于在写到一半时强杀
    sock = socket.create_connection(("127.0.0.1", srv.port), timeout=30)
    req = (f"POST /api/images HTTP/1.1\r\nHost: 127.0.0.1\r\n"
           f"Content-Type: application/x-raw-gray\r\n"
           f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n")
    sock.sendall(req.encode())
    if slow:
        chunk = 64 * 1024
        for off in range(0, len(payload), chunk):
            sock.sendall(payload[off:off + chunk])
            time.sleep(0.25)
    else:
        sock.sendall(payload)
    return sock

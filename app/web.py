"""Flask 留图页与 HTTP API。

路由
====
GET  /                     留图页（打开原图 / 标记 / 取消标记）
GET  /healthz              存活探针
GET  /api/state            容量统计
GET  /api/images           在库图像列表（按入库顺序）
GET  /api/images/<id>/raw  打开/下载 1024x1024 8 位灰度原图
POST /api/images           收图：body 即 1 MiB 原始灰度字节（流式落临时文件）
POST /api/images/<id>/mark 标记/取消标记，JSON: {"marked": true|false}
"""

from __future__ import annotations

import logging
import os
import sys
import threading
from pathlib import Path

# 兼容 python -I（隔离模式不把 cwd/工作目录加入 sys.path）
_ROOT = str(Path(__file__).resolve().parents[1])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from flask import (Flask, jsonify, render_template, request, send_file)

from .storage import (IMAGE_SIZE, MAX_IMAGES, MAX_MARKED, CapacityError,
                      ImageNotFound, ImageStore, StorageError)

log = logging.getLogger("retention")

UPLOAD_CHUNK = 64 * 1024


def create_app(data_dir: str | None = None) -> tuple[Flask, ImageStore]:
    data_dir = data_dir or os.environ.get(
        "RETENTION_DATA", os.path.join(os.getcwd(), "data"))
    store = ImageStore(data_dir)
    app = Flask(__name__)
    app.config["STORE"] = store
    app.config["DATA_DIR"] = data_dir

    # ---------------- 页面 ----------------
    @app.get("/")
    def index():
        return render_template(
            "index.html",
            max_images=MAX_IMAGES, max_marked=MAX_MARKED)

    @app.get("/healthz")
    def healthz():
        return jsonify(ok=True, **store.stats())

    @app.get("/api/state")
    def api_state():
        return jsonify(store.stats())

    @app.get("/api/images")
    def api_list():
        return jsonify({
            "images": [m.to_dict() for m in store.list_images()],
            "stats": store.stats(),
        })

    @app.get("/api/images/<int:image_id>/raw")
    def api_raw(image_id: int):
        try:
            meta = store.get(image_id)
            path = store.path_of(image_id)
            if not os.path.exists(path):
                raise ImageNotFound(
                    f"image {image_id} 的原图文件缺失，请重新选择")
        except ImageNotFound as exc:
            return jsonify(error=str(exc), code="gone"), 404
        resp = send_file(path, mimetype="application/octet-stream",
                         conditional=False)
        resp.headers["Content-Length"] = str(IMAGE_SIZE)
        resp.headers["X-Image-CRC32"] = str(meta.crc32)
        resp.headers["X-Image-Marked"] = "1" if meta.marked else "0"
        return resp

    # ---------------- 收图（流式，不把整图长期驻留内存） ----------------
    @app.post("/api/images")
    def api_upload():
        # 先按声明长度挡掉明显非法的请求
        declared = request.content_length
        if declared is not None and declared != IMAGE_SIZE:
            return jsonify(
                error=(f"原图必须是 {IMAGE_SIZE} 字节（1024x1024 8 位灰度），"
                       f"收到 Content-Length={declared}"),
                code="bad_size"), 400

        image_id = store.reserve_id()
        tmp_path = os.path.join(
            app.config["DATA_DIR"], f"img_{image_id:08d}.tmp")
        total = 0
        try:
            with open(tmp_path, "wb") as fh:
                while True:
                    chunk = request.stream.read(UPLOAD_CHUNK)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > IMAGE_SIZE:
                        return jsonify(
                            error="图像超过 1 MiB，已拒收",
                            code="bad_size"), 400
                    fh.write(chunk)
                fh.flush()
                os.fsync(fh.fileno())
            if total != IMAGE_SIZE:
                return jsonify(
                    error=(f"原图必须是 {IMAGE_SIZE} 字节，实际 {total} 字节"),
                    code="bad_size"), 400

            with open(tmp_path, "rb") as fh:
                content = fh.read()             # 提交瞬间持有 1 MiB
            try:
                meta = store.add_image(image_id, content)
            except CapacityError as exc:
                return jsonify(error=str(exc), code="capacity"), 409
            except StorageError as exc:
                return jsonify(error=str(exc), code="storage"), 500
            finally:
                del content
            return jsonify(image=meta.to_dict(), stats=store.stats()), 201
        finally:
            # 任何失败路径都不留下临时文件
            if os.path.exists(tmp_path):
                try:
                    store.discard_tmp(image_id)
                except OSError:
                    log.exception("cleanup tmp failed: %s", tmp_path)

    # ---------------- 标记 / 取消标记 ----------------
    @app.post("/api/images/<int:image_id>/mark")
    def api_mark(image_id: int):
        body = request.get_json(silent=True) or {}
        marked = bool(body.get("marked", False))
        try:
            meta = store.set_mark(image_id, marked)
        except ImageNotFound as exc:
            return jsonify(error=str(exc), code="gone"), 404
        except CapacityError as exc:
            return jsonify(error=str(exc), code="capacity"), 409
        return jsonify(image=meta.to_dict(), stats=store.stats())

    @app.errorhandler(404)
    def not_found(_err):
        return jsonify(error="not found"), 404

    @app.errorhandler(500)
    def internal(err):
        log.exception("internal error: %s", err)
        return jsonify(error="internal error"), 500

    return app, store


def main() -> None:
    import signal

    from waitress.server import create_server

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    app, store = create_app()
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    threads = int(os.environ.get("WEB_THREADS", "8"))
    # waitress 默认单进程多线程：WAL 提交在进程锁内串行，满足单实例约束
    server = create_server(app, host=host, port=port, threads=threads,
                           expose_tracebacks=False, ident="retention")
    shutting_down = threading.Event()

    def shutdown(signum, _frame):
        # 仅置位；真正的 close 在主线程执行，避免在信号处理器里
        # 操作 waitress 的 select 循环触发 Bad file descriptor
        if not shutting_down.is_set():
            log.info("signal %s received, draining...", signum)
            shutting_down.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    def serve() -> None:
        try:
            server.run()
        except Exception:
            log.exception("server loop error")
            shutting_down.set()

    runner = threading.Thread(target=serve, name="waitress", daemon=True)
    runner.start()
    try:
        while runner.is_alive() and not shutting_down.is_set():
            runner.join(timeout=0.5)
    finally:
        if runner.is_alive():
            server.close()
            runner.join(timeout=10)
        store.close()
        log.info("stopped cleanly")


if __name__ == "__main__":
    main()

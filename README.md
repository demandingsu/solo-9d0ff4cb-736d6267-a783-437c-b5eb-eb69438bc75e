# 显微留图服务

接收显微相机持续推送的 1024×1024、8 位灰度原图（每张固定 1 MiB），提供 Web
留图页打开原图、标记保留/取消标记。收图与标记用**自建 WAL（Write-Ahead Log）**
持久化，**落盘并 fsync 成功后才向客户端返回成功**；单实例部署，崩溃后同卷重启
可精确恢复到最后一个已提交事务。

## 容量与淘汰规则

| 约束 | 值 |
|---|---|
| 在库图像上限 | 62 张 |
| 标记上限 | 61 张（始终至少留 1 张可淘汰图） |
| 单图大小 | 1024×1024 × 8bit = 1 048 576 字节 |
| data 卷预算（原图+WAL+检查点+临时文件） | ≤ 64 MiB |
| 服务进程峰值 RSS 较空载增量 | ≤ 24 MiB |

- 满 62 张后每收一张新图，自动淘汰**最早入库（arrival 最小）的未标记图**；
  标记图受保护，不会被淘汰。
- 标记/取消标记与收图在同一把进程锁内串行，按 WAL 提交顺序生效。
- 对已淘汰图像再操作返回 `404 {"code":"gone"}`，前端提示“请重新选择”。

## 两阶段 WAL 事务（崩溃恢复语义）

每次收图是一个两阶段事务，所有步骤都伴随 `fsync`（含目录 fsync 保证
rename/unlink 落盘）。收流全程在**内存**暂存（每连接至多 1 MiB），卷上的
暂存文件只在提交事务内、持锁状态下短暂存在（任意时刻至多 1 个）：

```
（事务内落 tmp 并 fsync）─▶ BEGIN_ADD(seq,id,crc32) ─fsync─▶
tmp rename 为最终 raw（目录 fsync）─▶ COMMIT(seq,arrival,id,evicted...) ─fsync─▶
应用内存状态、清理被淘汰文件 ─▶ 返回成功
```

`COMMIT` 的 fsync 是唯一的**原子提交点**：淘汰文件的 unlink、内存状态的
变更都只发生在提交点之后，因此任何崩溃位置都能收敛——

- **半写（有 BEGIN_ADD 无 COMMIT，或帧 CRC 错/截断）**：重启时回滚——删除
  临时文件与未提交的孤儿 raw，保留旧图与原标记；半写帧被截断，再次重启
  结果一致。WAL 追加写失败时会把日志截回帧起点，绝不在日志中间留半帧。
- **已提交（COMMIT 已 fsync）**：重启后新图完整可读、被淘汰旧图按 COMMIT
  记录补删；帧内 `(arrival, image_id, ...)` 字段顺序写入与重放完全一致，
  多路并发乱序提交（先开传的晚入库、arrival ≠ id）也能精确恢复。
- **检查点**：WAL 超过 64 KiB 且无在途事务时，原子快照 `index.json` 并清空
  WAL，保证 WAL 体积有界、磁盘占用不随收图量增长。存在未提交事务时跳过
  检查点，避免快照丢失事务配对状态；快照写失败仅记录日志并保留 WAL，
  不影响已提交事务，下一帧后自动重试。
- 帧格式：`magic|ver|type|seq|payload_len|crc32|payload`，crc32 覆盖
  type/seq/payload，任何半写都能被检测并作为日志结束点。

## HTTP 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 留图页（缩略图、打开原图、标记/取消、3 秒自动刷新） |
| GET | `/healthz` | 存活探针 |
| GET | `/api/state` | 容量统计 |
| GET | `/api/images` | 在库图像列表（按入库序） |
| GET | `/api/images/<id>/raw` | 打开/下载原图（1 MiB 原始灰度字节） |
| POST | `/api/images` | 收图，body 即 1 MiB 原始字节；内存暂存，提交事务内落盘 |
| POST | `/api/images/<id>/mark` | `{"marked": true|false}`，404=已淘汰，409=容量限制 |

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

数据卷 `retention-data` 挂载到容器 `/data`，与应用在同一文件系统，
rename(2) 与目录 fsync 的崩溃恢复语义才成立。

### 本地直接运行

```bash
python -m venv --without-pip .venv          # 若有 ensurepip 可省略
python get-pip.py                           # 引导 pip（按需）
.venv/bin/pip install -r requirements.txt
RETENTION_DATA=./data PORT=8000 .venv/bin/python run.py
```

## 本地 Python 样例（纯标准库，无第三方依赖）

```bash
# 系统 python3 即可运行
python3 samples/send_sample.py --url http://127.0.0.1:8000 --count 200 --verify
python3 samples/send_sample.py --count 50 --concurrency 4
python3 samples/send_sample.py --mark 3    # 标记前 3 张
```

`--verify` 会在每张提交成功后回读原图逐字节比对并核对 CRC32。

## 测试与验收

```bash
./run_tests.sh
```

四组共 36 个用例，全部以真实服务子进程 + HTTP 驱动，崩溃用 `SIGKILL` 强杀：

1. **WAL 引擎单元（19）**：两阶段提交、乱序提交（arrival ≠ id）恢复、
   半写帧截断、未提交回滚、检查点边界、62/61 容量、并发标记顺序、
   进程内混合压力。
2. **HTTP 功能与并发（6）**：收图/打开/标记/取消、错误尺寸拒收、淘汰顺序、
   标记保护、61 标记上限、4 收 + 4 标并发。
3. **200 张资源预算（3）**：全程磁盘巡检 ≤ 64 MiB、RSS 峰值增量采样、
   终态 62 张且 CRC 一致、两次强杀重启状态一致并能继续收图。
4. **SIGKILL 崩溃恢复（8）**：慢速上传写到一半强杀（3 轮）、手工摆放
   BEGIN+tmp 无 COMMIT 现场、提交后立即强杀（5 轮）、标记提交后强杀、
   6 线程收图风暴中两次强杀、62 张在库时四路并发收图（一路挂起/全部
   传完/中途断开）全程磁盘 ≤ 64 MiB 且强杀重启后已确认的图与标记都在。

## 目录结构

```
app/
  storage.py            自建 WAL 存储引擎（帧、检查点、恢复、容量淘汰）
  web.py                Flask 路由 + waitress 单实例多线程入口
  templates/index.html  留图页（原生 JS / Canvas 灰度渲染）
run.py                  启动脚本（兼容 python -I）
samples/send_sample.py  本地送图样例（纯标准库）
tests/                  单元 / HTTP / 压力 / 崩溃恢复测试
Dockerfile, docker-compose.yml, requirements.txt
```

## 设计说明与边界

- 收流在内存暂存（每连接至多 1 MiB，并发数受 `WEB_THREADS` 约束，RSS
  增量有界）；`img_<id>.tmp` 只在提交事务内、持锁状态下落盘并 fsync，
  随后原子 rename 为最终 raw——卷上任意时刻至多 1 个暂存文件，62 张
  在库 + 多路并发收图也不会顶破 64 MiB 预算。未传完就断开的请求不留
  任何磁盘痕迹，也不会引起淘汰；重启时孤儿 tmp/raw 一律回收。
- 图像 ID 由服务端预留（`reserve_id`），慢客户端不持锁；淘汰依据是单调的
  入库序号 `arrival`（提交顺序）而非 ID，因此 ID 空洞与乱序提交都不影响
  淘汰与恢复的正确性。
- WAL 仅存元数据帧（每帧几十字节），图像字节只在 raw 文件中存一份，
  稳态磁盘占用 ≈ 62 MiB + 极小的 WAL/检查点；提交瞬态峰值 ≤ 63 MiB +
  1 个暂存文件，始终在 64 MiB 预算内。

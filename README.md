# 单机备份仓（Backup Store）

基于 FastAPI 的单机备份仓库。值班员上传数据库备份，拿到备份编号后可随时**流式取回原件**。
文件按定长切块，以 SHA-256 内容寻址，**相同块只存一份**；仓容量按**不同块的总字节数**计量，
放不下时按入仓顺序（FIFO）淘汰最早的备份。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 定长切块、相同块只存一份 | 每块按 SHA-256 命名，分片目录 `blocks/xx/yy/<digest>`；同一块无论出现在哪个备份、出现几次，只占一份空间 |
| 容量按不同块总字节数计 | `used_bytes = Σ 活块大小 + Σ 在途恢复钉住的孤儿块大小` |
| 放不下时从最早备份淘汰，腾够即停 | `_plan_eviction()` 按 FIFO 逐个加入淘汰集合，一旦投影容量满足就停止 |
| 入仓不等待在途恢复 | 恢复只对块加"钉住"计数，不参与阻塞；能腾够就立刻入仓 |
| 淘汰后拒绝新恢复，已开始的恢复读完 | 淘汰即从备份表删除（新恢复返回 404）；已打开的恢复持有 pin，块在恢复结束前不删除、仍占容量 |
| 空间不足/保存失败，旧备份全保留 | 容量不足返回 507，不动任何状态；落盘/清单失败时新清单尚未生效，已提交备份不受影响 |
| 新备份登记与本轮淘汰一并生效 | 二者写在同一条 journal 记录里，一次 append + fsync 原子提交 |
| 重启后可取回未淘汰备份 | 快照 `manifest.json` + 增量日志 `journal.ndjson`；启动时回放日志并按恢复后的清单对账块文件 |
| 清单体积不随轮换次数增长 | 常规入仓只追加增量；超阈值自动压缩成全量快照并清空日志，另有 `POST /storage/compact` 可手动整理 |

### 在途恢复与容量

- 恢复开始时给涉及的每个块计数（pin）。
- 淘汰时，被 pin 住的块**不能释放**，FIFO 会继续淘汰更晚的备份，直到能腾够空间；
  若把所有可淘汰备份都算上仍不够，则本次上传返回 `507`，**一个旧备份都不会被删**。
- 备份被淘汰但其块仍被在途恢复钉住时，这些块成为"孤儿块"，留在磁盘上并继续计入容量；
  恢复结束（连接关闭/客户端断开）后才删除并释放容量。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/backups?filename=<可选原名>` | 流式上传备份，返回 `201` 与备份信息（含 `id`、`sha256`、`new_distinct_bytes`、`evicted_backup_ids`） |
| `GET` | `/backups/{id}/download` | 流式取回原件，带 `Content-Length`、`X-Backup-Id`，有原名时带 `Content-Disposition` |
| `GET` | `/backups` | 列出在仓备份（按入仓顺序） |
| `GET` | `/backups/{id}` | 查看单个备份元数据；不存在返回 `404` |
| `GET` | `/storage` | 容量与占用统计（含 `snapshot_bytes`、`journal_bytes`、`manifest_bytes` 清单占用） |
| `POST` | `/storage/compact` | 手动整理清单：把增量日志折叠成全量快照并清空日志（自动压缩之外的可选手段） |
| `GET` | `/health` | 健康检查（含统计），供容器健康探针使用 |

状态码：成功 `201`/`200`；备份不存在（含已淘汰）`404`；
即使淘汰全部旧备份仍放不下时 `507 insufficient_storage`；落盘失败 `500 backup_save_failed`。

## 配置（环境变量）

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `BACKUP_DATA_DIR` | `/data` | 数据目录（块文件、暂存、清单） |
| `BACKUP_CAPACITY_BYTES` | `10737418240`（10 GiB） | 仓容量上限（字节） |
| `BACKUP_CHUNK_SIZE` | `1048576`（1 MiB） | 定长切块大小（字节） |

## 运行

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl http://localhost:8000/health
```

数据保存在命名卷 `backup-data`（挂载到容器 `/data`）。调整容量/块大小改
`docker-compose.yml` 的 environment 后 `docker compose up -d` 即可。

### 本地

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 用法示例

```bash
# 上传，记录返回的 id
curl -s -X POST --data-binary @dump.sql "http://localhost:8000/backups?filename=dump.sql"

# 流式取回
curl -fOJ http://localhost:8000/backups/<id>/download
```

## 持久化与崩溃恢复

清单采用**全量快照 + 增量日志**两段式结构（v2）：

- `manifest.json`：全量快照，只在压缩（compaction）时整体重写；保存当前全部在仓备份、
  容量/切块配置、`next_seq` 与已并入快照的日志序号 `journal_seq`。
- `journal.ndjson`：append-only 增量日志，每行一条带 SHA-256 校验的 JSON 记录，
  内容仅含**本轮新增备份**与**本轮淘汰编号**（外加序号）。
- 常规入仓只做一次小体量的日志 append + fsync，不再重写完整备份清单，更没有每次两份全量副本。
- 日志体积达到 `max(2 × 快照体积, 4 KiB)` 时自动压缩：用内存中的当前状态重写快照并清空日志；
  也可随时 `POST /storage/compact` 手动整理。留仓备份数量与记录大小稳定时，
  清单总占用（`snapshot_bytes + journal_bytes`）与重启时读取的清单数据量都被夹在有界窗口内，
  不随累计轮换次数增长。
- 上传先写 `tmp/` 暂存块，提交时 `rename` 进分片目录，再**先把增量记录落盘、后切换内存状态**，
  最后才删除无引用块。新增登记与淘汰在同一条日志记录里，因此要么同时生效、要么都不生效。
- 日志 append 失败时提交点未到达：重启前后都按提交前的清单提供恢复，暂存与游离块在启动时清理。
- 日志每行独立校验；崩溃导致的半截记录（torn tail）校验失败后在启动时截断到最后一个完整记录，
  已成功返回的提交不受影响——即使进程在响应成功后立即退出，重启仍能下载新备份并拒绝本轮淘汰项。
- 启动时以恢复后的清单为唯一准绳对账块文件：无引用的游离块（含崩溃时已落位但未提交的块）删除；
  清单引用但文件缺失则启动报错，避免静默丢数据；`tmp/` 残留一并清理。

### 旧版本数据目录升级（v1 → v2）

v1 目录中的 `manifest.json`（及 `manifest.json.bak`）会在首次启动时自动迁移为 v2 快照：

- 已有备份的**编号、入仓顺序、序号、块文件全部保留**，仍可凭原编号下载；
- 迁移后轮换沿用原入仓顺序（FIFO），新备份序号从原 `next_seq` 继续；
- 迁移完成后旧的 `.bak` 全量副本被移除，后续按快照 + 增量日志运作。

## 目录结构

```
/data/
  manifest.json     # 全量快照（压缩时重写）
  journal.ndjson    # 增量日志（常规入仓只追加，压缩时清空）
  blocks/xx/yy/...  # 内容寻址块文件
  tmp/              # 上传暂存
app/
  config.py    # 环境变量配置
  storage.py   # 内容寻址块存储、FIFO 淘汰、在途恢复 pin、快照+日志持久化
  main.py      # FastAPI 路由与流式响应
tests/         # 测试：去重、淘汰、在途恢复、回滚、重启对账、日志压缩与 v1 迁移等
Dockerfile
docker-compose.yml
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```

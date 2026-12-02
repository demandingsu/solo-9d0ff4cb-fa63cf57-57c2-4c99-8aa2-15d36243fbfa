# 排练调度 API（Rehearsal Scheduler）

剧团只有一名服装助理。本服务根据舞台提示（cue）的预定秒数与各次换装（试穿）的
整秒时长，算出**总补时最少**的安排：在最多三个提示前加整秒补时（每处上限可单独
配置，最大 20 秒），补时顺延该提示及其后所有提示；返回每次换装在统一时间轴上的
起止秒，保证助理的工作区间互不重叠且都在返场提示之前完成。排不出时给出原因。

## 规则与建模

- 提示 `cue`：预定秒数 `scheduled_second`（非负整数）+ 该提示前补时上限
  `extra_cap`（0–20 的整数，0 表示该提示前不可补时）。
- 补时：最多选 **3 个**提示，每个加 **0..cap 的整秒**。提示 k 前加 x 秒后，
  提示 k 及之后每个提示的时间点都后移 x 秒（累计）。
- 换装 `change`（最多 6 条）：登记离台提示号 `exit_cue`、返场提示号
  `return_cue`（return > exit）、试穿时长 `duration_seconds`（正整数秒）。
- 助理在 `exit_cue` 的调整后时间点开始该次换装，必须在 `return_cue` 的调整后
  时间点之前完成；同一时刻只能做一次换装，因此各换装区间 `[start, end)`
  互不重叠。助理可按任意顺序服务各次换装（每个换装不早于其离台点开始）。
- 优化目标：总补时秒数最少；同总量下确定性平局裁决（补时点更少优先，再按
  提示号/补时向量字典序）。
- 排程期间允许继续 PATCH 试穿时长：保存只走一个极短的写事务，**不等待**
  正在进行的首算或重算，任何时刻都能立即返回；数据带版本号，每次变更同时
  推进 SQLite 版本号与内存代际号。
- 进行中的搜索轮询代际号：一旦时长已保存，正在按旧时长枚举的搜索立即抛
  `SearchCancelled` 提前结束，worker 按最新数据开新一轮计算，而不是跑完一个
  注定作废的搜索。
- 单个任务的计算轮数有上限（`REHEARSAL_MAX_ROUNDS`，默认 3）。达到上限仍拿
  不到与当前数据一致的结论时，任务以终态 `reschedule` 结束并提示舞监重新
  排程，worker 继续处理后续任务；该终态连同原因一起入库，重启后凭原任务号
  仍可查到提示。任务结果只在写锁内复查版本后入库，因此有解/无解都以结果
  入库时已保存的时长为准。结果发出之后数据再变，GET 会把该任务标记为
  `stale`，原结果（含无解原因）保留，并提示重新排程。

## 技术栈

- FastAPI + Pydantic v2，SQLite（WAL 模式，单文件，位于 `/data/rehearsal.db`）
- 后台单 worker 线程串行处理排程任务
  （`pending → running → feasible/infeasible/reschedule`）；搜索可被新保存的
  时长取消，单任务计算轮数受 `REHEARSAL_MAX_ROUNDS` 限制
- 穷举搜索：按“补时点数 1..3、总补时 1..N”有序枚举所有有界整秒组合，并枚举
  最多 6! 种助理服务顺序；找到可行解后对更大总量剪枝，保证返回全局最小总补时。
  单元测试中带独立的暴力参照实现交叉验证。

## 启动（Docker Compose）

```bash
docker compose up --build
# API:      http://localhost:8000
# Swagger:  http://localhost:8000/docs   （可直接在页面上演示全部接口）
# ReDoc:    http://localhost:8000/redoc
```

数据保存在命名卷 `rehearsal-data` 中。想演示“排程进行中改时长”，可把
`docker-compose.yml` 里的 `REHEARSAL_JOB_DELAY` 调大（例如 `"1"`，单位秒），
它会给每个排程任务加人工延迟，生产保持 `0`。`REHEARSAL_MAX_ROUNDS`
（默认 3）控制单任务最大计算轮数，反复改时长超过该轮数即得到
`reschedule` 终态与重排提示。

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| PUT | `/api/cues` | 整套替换提示（提示号按顺序 1..n），含 0–20 上限校验 |
| GET | `/api/cues` | 查看提示 |
| POST | `/api/changes` | 登记换装（最多 6 条，校验提示号与 return>exit） |
| GET | `/api/changes` | 查看换装 |
| PATCH | `/api/changes/{id}` | 更新试穿时长（整秒），排程期间照常可用 |
| DELETE | `/api/changes/{id}` | 删除换装 |
| POST | `/api/schedules` | 提交排程（202，返回任务 id，后台计算） |
| GET | `/api/schedules/{id}` | 取排程结果与 `stale`/重排提示（`reschedule` 终态重启后仍可查） |
| GET | `/api/schedules` | 任务列表 |

排程结果字段：

- `total_extra`：总补时秒数；`extras`：每个补时点（提示号 + 秒数）
- `timeline`：每个提示的预定秒、补时秒、调整后秒
- `assignments`：每次换装的 `start_second` / `end_second`（统一时间轴，互不重叠）
- `permutation`：助理服务顺序（换装 id 序列）
- `attempts`：本任务实际执行的计算轮数（首算 + 因时长变更触发的重算）
- `status=infeasible` 时 `reasons` 给出排不出的中文说明
- `status=reschedule` 时任务已结束：轮数到顶仍无法对当前时长给出结论，
  `hint`/`reasons` 给出重新排程提示，后续任务不受影响；该终态已入库，
  进程重启后凭原任务号仍能查到
- 已完成（`feasible`/`infeasible`）的任务在数据再变后保留原结果，
  `stale=true` 并在 `hint` 中提示重新排程

## 本地开发与测试（无 Docker 时）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
REHEARSAL_DB=/tmp/rehearsal.db pytest
```

手动实测脚本（先 `docker compose up`，或本地起 uvicorn）：

```bash
scripts/demo.sh overlap     # 两次换装撞时 → 最小补时与不重叠起止秒
scripts/demo.sh update      # 排程进行中 PATCH 时长 → 按新时长出结果（需 JOB_DELAY>0）
scripts/demo.sh reschedule  # 连续改时长 → 达到轮数上限，reschedule 终态 + 重排提示
scripts/demo.sh stale       # 结果发出后改时长 → stale 标记 + 重新排程
```

## 目录

```
app/
  main.py        FastAPI 路由与校验
  scheduler.py   补时/换装调度核心（穷举 + 剪枝，支持取消检查点）
  cancel.py      进程内代际号：数据变更后让旧搜索提前中止
  worker.py      后台 worker：取消重算循环、轮数上限与 reschedule 终态
  database.py    SQLite 建表/迁移、版本号、轮数与 CRUD
  models.py      Pydantic 模型与常量
tests/           单元 + 端到端测试（含暴力参照、并发更新、轮数上限、重启查询）
scripts/demo.sh  四类规定场景的手动实测脚本
```

## 已知约束 / 余项

- Compose 以单进程单 worker 线程运行；若横向扩多进程，需把任务领取改成
  行级锁/队列（当前多进程会重复领取同一任务）。
- 搜索规模受“最多 3 个补时点、最多 6 次换装（720 个顺序）”约束，常规规模
  毫秒级；提示/换装上限放宽后需要改为约束规划求解器。
- 时间均为相对开场的整数秒轴，不处理时钟时区问题。

# 时序准入控制台

Prometheus 高基数标签的运维治理小工具。删掉高基数标签后，新旧时序仍共用同一份
配额，所以不能只看单轮：准入时必须把**本轮候选**与**前两轮已发布**的样本合并，
按"指标名 + 剩余标签"去重后核算上限。本服务把抓取、试切、准入与发布放在一起，
并在抓取等待或失败时继续供出最近一次已发布的样本。

## 快速启动

```bash
docker compose up --build
```

- 控制台：<http://localhost:8080>
- 对外 Prometheus 抓取地址：<http://localhost:8080/metrics>
- 本地样例源：<http://localhost:9101/metrics>（可换数据 / 延迟 / 失败）

时序上限在启动时可设置：

```bash
SERIES_LIMIT=12 OPS_PORT=8090 docker compose up --build
```

## 概念与规则

- **时序身份** = 指标名 + 剩余标签（删标后的标签集合）。标签值为 `""` 的标签仍算标签。
- **删标清单**（试切用）每行一条，`#` 开头为注释：

  | 写法 | 含义 |
  | --- | --- |
  | `instance` | 所有指标删除 `instance` |
  | `instance, tenant` | 所有指标删除两个标签 |
  | `*: user_id` | 显式的全局写法 |
  | `http_requests_total: user_id` | 只对指定指标删标 |
  | `http_*: session_id` | 指标名支持 glob |
  | `http_requests_total user_id` | 空格分隔的等价写法 |

- **配额核算**：`合并去重 = 本轮不同时序 ∪ 前两轮已发布时序`；`合并去重 > 上限` 即超额。
  一轮被拒绝时不发布、不占用序号，也不改动已生效规则。
- **切规则的交接期**：删标后的首轮候选会与"删标前"的两轮同时计数，因此交接当轮的
  去重数可能偏高；等窗口被两轮删标后的样本占满，配额才回落到较小的时序数。上限需要
  为交接期留出余量，否则试切会被超额拒绝（拒绝时不影响已发布内容）。
- **旧样本沿用发布时的标签**：历史轮次保存其被准入时的标签集合；之后新的删标规则
  不会回溯影响它们参与核算。只有"本轮候选"会按候选清单删标。
- **同轮冲突**：两条样本删标后得到相同的 指标名+标签，即视为撞成同一时序，整轮拒绝，
  并显示冲突的剩余标签与两条原始标签。
- **原子生效**：试切准入通过时，删标规则与对外 `/metrics` 样本在同一临界区内一起切换。
  试切被拒绝时两者都保持原状。
- **并发**：抓取在后台线程执行，可同时提交多个；发布在锁内按提交顺序取序号。
  先抓完但后提交的轮次序号更靠后，配额核算也按发布顺序进行。
- **供数兜底**：抓取排队/进行中/失败时，对外 `/metrics` 继续返回最近一次已发布样本，
  响应头带 `X-Published-Seq` / `X-Published-At`。

## 常用接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/metrics` | 对外样本（始终是最近已发布的一份） |
| GET | `/api/state` | 控制台状态（规则、配额、最近轮次、任务） |
| POST | `/api/scrapes` | `{mode: "normal"\|"trial", drop_rules, retries}`，返回 202 + job |
| GET | `/api/scrapes/<id>` | 单任务状态与准入明细 |
| POST | `/api/drop-rules/validate` | 仅校验删标清单 |
| POST | `/api/sample` | 改样例源：`dataset` / `delay_ms` / `mode` |
| GET | `/api/sample/status` | 读取样例源当前数据集与行为 |
| POST | `/api/sample/reset` | 样例源恢复默认数据集与正常响应 |

## 测试

```bash
python -m pytest -q
```

覆盖：解析、删标、冲突、跨轮配额、失败供数、并发发布顺序、试切原子生效、API 集成。

## 目录

```
app/
  core.py          准入核算、发布临界区、抓取任务、样例源代理
  metrics_parse.py Prometheus 文本格式的最小解析/渲染
  ops_web.py       控制台 Flask 应用（页面 + JSON API + 对外 /metrics）
  sample_source.py 本地样例源（可换数据、延迟、失败）
  templates/ static/  控制台前端
tests/             pytest 用例
Dockerfile docker-compose.yml
```

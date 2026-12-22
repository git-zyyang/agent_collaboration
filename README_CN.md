<p align="center">
  <img src="docs/assets/hero_banner_zh.svg" alt="Agent Collaboration: 多泳道异构智能体协同编排引擎" width="100%" />
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>简体中文</strong>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0f766e.svg" alt="MIT License" /></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-1d4ed8.svg" alt="Python 3.10+" />
  <img src="https://img.shields.io/badge/dependencies-零运行时依赖-0369a1.svg" alt="零运行时依赖" />
  <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Linux-334155.svg" alt="macOS 与 Linux" />
</p>

**Agent Collaboration** 是一个零第三方运行时依赖的 Python 多智能体协同编排引擎，面向 macOS 与 Linux 工作站，用来统一调度异构 CLI 智能体、后台执行工人与确定性本地校验脚本。

当主控智能体将工程开发、数据处理或跨模型审校拆交给多个后台 CLI 进程时，临时拼凑的包装脚本通常会撞上四类硬伤：

1. **扁平并发槽引发队头阻塞。** 轻量的云端只读审稿被本机重型构建和回归测试堵死，轮询式抢锁还会在笔记本上持续空耗 CPU 与内存。
2. **回执过长污染上下文或遭遇静默截断。** 直接回灌全量日志会撑爆主控窗口，粗暴按字节截断又容易把结构化阻断项和修改清单悄悄裁空。
3. **半成品越过宽松门控流入下游。** 后台作业返回退出码 0 却遗留未解决阻断项或仅完成部分步骤时，宽松检查仍会放行后续节点。
4. **自治修复循环缺少硬边界。** 无上限重试会烧干额度、篡改校验脚本，甚至在未经授权时触碰外部写入操作。

Agent Collaboration 完全基于 Python 标准库与 POSIX 内核文件锁构建四层本地控制面，把多智能体后台协同收敛成可复现、可恢复、有红线的工程系统。

---

## 目录

- [四层架构总览](#四层架构总览)
- [五泳道 MCS 排队调度与可复现基准](#五泳道-mcs-排队调度与可复现基准)
- [分级自治闭环与人类决策卡](#分级自治闭环与人类决策卡)
- [零损耗回执总线与异构四后端](#零损耗回执总线与异构四后端)
- [三分钟快速上手](#三分钟快速上手)
- [完整 CLI 命令参考](#完整-cli-命令参考)
- [调度模式与环境变量](#调度模式与环境变量)
- [接入 AI 编程助手与全局静默自动刷新](#接入-ai-编程助手与全局静默自动刷新)
- [核心与私有插件解耦机制](#核心与私有插件解耦机制)
- [仓库目录结构](#仓库目录结构)
- [安全边界与隐私保护](#安全边界与隐私保护)
- [开源许可证](#开源许可证)

---

## 四层架构总览

<p align="center">
  <img src="docs/assets/architecture_zh.svg" alt="Agent Collaboration 四层协同架构总览图" width="100%" />
</p>

*图 1：Agent Collaboration 四层协同控制面，将零损耗持久化总线、无守护进程五泳道调度、分级自治闭环以及可插拔异构后端清晰解耦。*

| 架构层级 | 核心模块 | 核心职责 |
| :--- | :--- | :--- |
| **Layer 0 契约与零损耗回执总线** | `core/cas.py`、`core/journal.py`、`core/receipt.py`、`core/gates.py`、`core/spec.py` | 内容寻址工件存储、追加式 `events.jsonl` 事件日志、全量 `receipt.full.json` 落盘、`<= 2.8 KB` 优先级投影回执与 Fail-Closed 终态门控。 |
| **Layer 1 五泳道调度与互斥租约** | `sched/lanes.py`、`sched/mcs_queue.py`、`sched/leases.py`、`sched/probes.py` | 五条隔离泳道、无守护进程 MCS 式 `flock` 排队链与防饥饿老化、macOS 与 Linux 内存压力探针、事前互斥路径租约与 APFS 写时复制快照。 |
| **Layer 2 全局控制面与自治闭环** | `control/status.py`、`control/blockers.py`、`control/cards.py`、`control/resume.py`、`pipeline/dag.py`、`pipeline/loop.py`、`pipeline/policy.py` | 跨会话阻断摘要、崩溃可恢复的持久化 DAG、带校验脚本 SHA-256 哈希锁的 `EXEC -> VERIFY -> FIX -> AUDIT` 有限闭环以及结构化 `DecisionCard` 暂停机制。 |
| **Layer 3 异构后端与插件注册** | `backends/codex.py`、`backends/agy.py`、`backends/colab.py`、`backends/shell.py`、`backends/router.py`、`plugins/registry.py` | 统一路由 Codex、Agy、Colab 与可信本地 Shell 四类后端，支持跨模型家族反亲和盲审、剩余额度与隐私硬护栏，以及开源核心与私有工作流插件解耦。 |

---

## 五泳道 MCS 排队调度与可复现基准

引擎把不同类型的后台负载拆进五条独立泳道，默认全局并发上限为 `10` 并为 `interactive` 预留 1 个槽位，同时通过内核 `flock` 排队链按序准入。由于文件锁直接绑定内核文件描述符，任意进程即使遭遇 `SIGKILL` 强杀也会立刻释放内核锁，遗留的空票文件会在下次准入扫描时自动清理，既无需常驻守护进程，也不会造成死锁。

| 泳道名称 | 默认容量 | 适用负载 | 动态资源自适应 |
| :--- | :---: | :--- | :--- |
| `interactive` | `1` | 高优先级交互式即时步骤 | 独立快车道，不受批量任务排队积压影响 |
| `cloud_ro` | `6` | 云端只读代码审查、文本冷审与多模态核查 | 仅在系统内存告急或调用方通过 `LaneScheduler.report_429()` 上报限流退避时降至 `0` |
| `local_heavy` | `1–3` | 本机代码构建、大规模测试回归与重型数据处理 | macOS 以内核真实内存压力为主判据，常态为 `3`、告警为 `2`，仅在 `critical`、可用磁盘低于 `5 GiB` 或 Swap 达内存 `1.5` 倍时降为 `1`；Linux 沿用 Swap 占比 `8%` 与 `25%` 保守降档 |
| `local_light` | `2` | 轻量脚本、静态检查与快速本地校验 | 与重型本机任务并行推进，避免快任务久等 |
| `gpu_remote` | `2` | 经 Colab CLI 派发的远端 GPU 计算 | 与本机 CPU 和内存压力彻底解耦 |

<p align="center">
  <img src="docs/assets/lanes_benchmark_zh.svg" alt="扁平 5 槽与五泳道 MCS 排队调度性能仿真对比图" width="100%" />
</p>

*图 2：基于仓库内置 `tests/test_p1_mcs_sim.py` 中 130 笔 `golden` 标准负载的离散事件仿真对比，展示扁平 5 槽队列切换为五泳道 MCS 调度后的 P90 与最大排队等待降幅。*

| 泳道 | 任务数 | 扁平池 P90 等待 | 五泳道 P90 等待 | 扁平池最大等待 | 五泳道最大等待 | P90 降幅 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `interactive` | 10 | `40 s` | **`0 s`** | `40 s` | **`0 s`** | **-100.0%** |
| `cloud_ro` | 70 | `34 s` | **`10 s`** | `34 s` | **`10 s`** | **-70.6%** |
| `local_light` | 10 | `34 s` | **`10 s`** | `34 s` | **`10 s`** | **-70.6%** |
| `gpu_remote` | 10 | `40 s` | **`10 s`** | `40 s` | **`10 s`** | **-75.0%** |
| `local_heavy` | 30 | `0 s` | **`0 s`** | `0 s` | **`0 s`** | **无变化** |

在仓库根目录运行下面这条命令，即可在本地完整复现上述仿真数据：

```sh
python3 -m unittest tests/test_p1_mcs_sim.py -v
```

针对共享长提示词前缀的并发评审，`WarmThenFanOutGroup` 会先串行放行首单完成缓存预热，待首单正常退出后再放开高并发扇出。对于多路并发写盘任务，`ExclusivePathLease` 在执行前解析真实路径并阻塞等待重叠的父子写入路径释放，传入 `timeout=0` 时则立即拒绝，避免事后覆盖冲突。

---

## 分级自治闭环与人类决策卡

`src/agent_collaboration/pipeline/loop.py` 中的 `AutonomyLoop` 把机器可以安全自治的确定性缺陷，与必须交由人类拍板的高风险分叉严格分开。调用方传入 `verify`、`audit` 回调及写范围，循环本体强制执行上限、哈希锁与红线升级规则。

<p align="center">
  <img src="docs/assets/autonomy_loop_zh.svg" alt="分级自治闭环状态机与人工审批红线图" width="100%" />
</p>

*图 3：`EXEC -> VERIFY -> FIX -> AUDIT` 有限自治闭环状态机，内建校验脚本 SHA-256 哈希锁、缺陷严格递减检查与红线触发 `DecisionCard` 暂停机制。*

写入代码层的五道硬护栏：

- **自动修复最多 3 轮：** `max_fixes` 在构造时硬限制在 `0..3` 之间，彻底杜绝无限返工。
- **缺陷数必须严格递减：** 每一轮 `FIX` 后的确定性验证缺陷数必须严格小于上一轮，持平或反弹立即熔断。
- **校验脚本与阈值文件篡改检测：** 执行前计算 `verify_files` 与 `threshold_files` 的 SHA-256 指纹并在每步前后复核，一旦检测到改动立即触发 `verify_changed` 停机。
- **Token 预算与墙钟时间双熔断：** 任一指标触顶即平滑暂停，并保留可续跑的 `thread_id` 与断点事件流。
- **红线与异构分歧即刻升级：** 当回调或结构化报告检出核心判断争议、作者手改冲突、外部写操作、隐私外泄风险或跨模型家族审稿结论冲突时，系统立刻暂停并在 `<runtime_root>/jobs/<job_id>/decision.json` 生成结构化 `DecisionCard`，等待人类审阅裁决。

---

## 零损耗回执总线与异构四后端

<p align="center">
  <img src="docs/assets/receipt_and_backends_zh.svg" alt="零损耗回执总线与异构四后端路由拓扑图" width="100%" />
</p>

*图 4：左侧展示全量 `receipt.full.json` 经优先级投影压缩至 `<= 2.8 KB` 的零静默截断机制；右侧展示四类后端的职责分工、跨家族反亲和与本地隐私护栏。*

### 不撑爆主控上下文的零损耗回执

每个经路由器完成的作业都会先落盘全量 `receipt.full.json`，当体积超过 `2,800` 字节时自动经 `compact_receipt()` 压缩并以紧凑字节写入 `receipt.json`；若连必需路径引用本身也超出预算则抛出 `ValueError`：

1. **高价值字段优先保真：** 优先完整保留 `blockers`、`key_metrics`、`artifacts`、`status` 与 `passed`，次要的 `diff_stat`、冗长文件列表与超长原始摘录或非结构化 `response` 会在 `2,800` 字节预算内收束，全量内容继续保存在 `receipt.full.json`。
2. **显式省略标记替代静默清空：** 只要 `changed_files` 或 `structured` 字段发生裁剪，投影回执就会写入 `changed_files_omitted` 或 `_omitted` 并附带 `receipt.full.json` 引用，防止把裁剪后的列表误读为空结果。
3. **Fail-Closed 终态门控：** 对于执行模式下的结构化回执，凡出现 `status == "partial"`、`status == "blocked"`、`verification_status` 为 `incomplete` 或 `failed`，或包含非空白有效项的 `blockers`，均判为 `passed: false` 并阻断后续依赖节点；本地 `ShellBackend` 则直接依据进程退出码判定通过或失败。

### 四类可插拔后端

| 后端名称 | 模型家族 | 典型职责 | 内置安全护栏 |
| :--- | :--- | :--- | :--- |
| `codex` | `openai` | 多文件工程构建、重构、回归排错与结构化审查 | 显式模型解析、严格回执 Schema 校验、线程级断点续跑、路由器统一拦截 `private_data` |
| `agy` | `anthropic`、`google` | 独立跨家族冷审与补充推理 | 解析流式 JSON 终态、反空洞退出码 0 拦截、参数去重、`AGY_QUOTA_PCT` 25% 额度护栏与路由器统一拦截 `private_data` |
| `colab` | `remote_gpu` | 通过 Colab CLI 执行远端 GPU 脚本 | 遇到 `private_data: true` 硬拦截，禁止私有数据上云 |
| `shell` | `shell` | 本机确定性单元测试、构建与格式校验脚本 | 严格留在本地执行，继承调用者当前系统权限 |

在审查节点配置 `family_anti_affinity` 后，路由器会排除上游起草节点所用的模型家族；若存在其他合格家族候选则自动改选异族，若无可用异族候选则拒绝派发，防止同源模型自审。

---

## 三分钟快速上手

### 1. 安装

要求 **macOS** 或 **Linux** 环境以及 **Python 3.10 及以上版本**，零第三方运行时依赖。

```sh
git clone https://github.com/git-zyyang/agent_collaboration.git
cd agent_collaboration
python3 -m pip install --no-build-isolation --no-deps -e .
```

### 2. 查看当前泳道与后端状态

```sh
agent-collaboration version
agent-collaboration lanes
agent-collaboration backends
```

### 3. 运行仓库自带的三节点本地 DAG

`examples/demo_dag.json` 通过本地 `shell` 后端依次执行 `prepare -> verify -> report`，无需任何云端账号或凭据。运行前建议先浏览该 JSON 中的命令内容：

```sh
agent-collaboration batch examples/demo_dag.json
agent-collaboration status --blockers
agent-collaboration cards
```

### 4. 提交后台作业并阻塞等待回执

```sh
agent-collaboration submit --backend shell "python3 -m unittest discover -s tests"
agent-collaboration wait <JOB_ID>
```

### 5. 运行全套单元测试

```sh
python3 -m unittest discover -s tests -v
```

---

## 完整 CLI 命令参考

除 `version`、`backends` 与 `refresh` 外，其余子命令均支持 `--runtime-root <目录>`，默认值为 `.agent-collaboration`。执行 `submit`、`wait`、`status`、`cards` 与 `resume` 时请保持相同工作目录或传入相同的 `--runtime-root`。

| 子命令 | 作用 | 常用参数 |
| :--- | :--- | :--- |
| `agent-collaboration version` | 输出当前版本号 | 无 |
| `agent-collaboration backends` | 列出可用后端及所属模型家族 | 无 |
| `agent-collaboration lanes` | 查看当前调度模式、各泳道动态容量与排队情况 | `--runtime-root` |
| `agent-collaboration run [提示词]` | 同步执行单个任务并输出 JSON 回执 | `--runtime-root`、`--spec`、`--backend`、`--model`、`--effort`、`--model-roles`、`--output-schema`、`--private-data`、`--quota-pct`、`--token-budget`、`--max-steps`、`--timeout` |
| `agent-collaboration submit [提示词]` | 后台异步启动作业并返回 `job_id` 与 `pid` | 与 `run` 一致 |
| `agent-collaboration wait JOB [JOB ...]` | 等待一个或多个后台作业产出回执并聚合结果 | `--runtime-root`、`--timeout` |
| `agent-collaboration batch FILE.json` | 执行 JSON 定义的持久化任务有向无环图 | `--model-roles`、`--runtime-root` |
| `agent-collaboration status` | 输出精简的全局活跃作业与失败摘要 | `--blockers`、`--runtime-root` |
| `agent-collaboration cards` | 以 JSON 格式读取全部待裁决 `DecisionCard` | `--runtime-root` |
| `agent-collaboration resume JOB [提示词]` | 重跑可恢复且无未解决阻断的作业，或带新提示词续跑已完成的 Codex 线程 | `--runtime-root` |
| `agent-collaboration refresh` | 同步可编辑安装、`~/.local/bin/agent-collaboration` 与双端技能 | `--dry-run` |

### JSON 任务图配置示例

```json
{
  "batch_id": "cross_family_review",
  "jobs": [
    {
      "name": "primary_audit",
      "backend": "codex",
      "mode": "audit",
      "prompt": "Audit the changed modules for contract regressions."
    },
    {
      "name": "secondary_audit",
      "backend": "agy",
      "model": "claude-example",
      "mode": "audit",
      "depends_on": ["primary_audit"],
      "family_anti_affinity": ["primary_audit"],
      "prompt": "Independently verify the primary audit findings and edge cases."
    }
  ]
}
```

---

## 调度模式与环境变量

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `AGENTLANE_SCHED` | `lanes` | `lanes` 启用五泳道 MCS 排队调度；`legacy` 回退为扁平 5 槽池；`shadow` 保留旧准入并支持通过 `LaneScheduler.acquire()` 的 `shadow_observer` 回调采集泳道观测指标。 |
| `AGENTLANE_LOCAL_HEAVY_CAP` | `3` | 正整数，用于覆写 `local_heavy` 在 `normal` 压力下的并发上限；`warning` 时不超过 `2`，触发 `critical`、磁盘不足 `5 GiB` 或极端 Swap 时强制降为 `1`，非法值抛出 `ValueError`。 |
| `AGENT_COLLAB_NO_AUTO_REFRESH` | 未设置 | 设为 `1`、`true` 或 `yes` 可关闭 CLI 启动时的技能静默自动同步。 |
| `AGY_QUOTA_PCT` | `100` | `AgyBackend` 校验的剩余额度百分比，低于 `25%` 护栏时拦截普通派发，显式声明 `family_anti_affinity` 的跨家族审查保留通行。 |

---

## 接入 AI 编程助手与全局静默自动刷新

`examples/` 目录已内置三份即取即用的接入模板：

- **`examples/agents_md_snippet.md`**：可直接并入 Antigravity、Gemini CLI、Codex 的 `AGENTS.md` 或 Claude Code 的 `CLAUDE.md`。
- **`examples/SKILL_agent_collaboration.md`**：标准 Agent Skill 说明，自动同步至 `~/.agents/skills/agent-collaboration/SKILL.md` 与 `~/.codex/skills/agent-collaboration/SKILL.md`。
- **`examples/model-roles.example.json`**：角色模型与隔离上下文窗口配置模板。

### 全局部署与免手动刷新

1. **先做只读预览，确认变更范围：**
   ```sh
   agent-collaboration refresh --dry-run
   ```
2. **执行完整全局同步**，统一对齐可编辑安装、`~/.local/bin/agent-collaboration` 命令链接与双端技能文件：
   ```sh
   agent-collaboration refresh
   ```
3. **日常零感知自动刷新：** 可编辑安装后源码修改即时全局生效。除 `refresh` 外的任意 CLI 子命令在启动时都会调用 `auto_refresh_skills()`，轻量比对源文件与双端已安装 `SKILL.md` 的内容，发现缺失或过旧即原子覆写；全过程零子进程、不污染 `stdout`，遇到只读沙箱静默降级不报错。

---

## 核心与私有插件解耦机制

特定团队的校验预设、专有工作流与本地探针通过 `src/agent_collaboration/plugins/registry.py` 中的 `PluginRegistry` 外部注入，不进入开源核心代码：

```python
from agent_collaboration.plugins.registry import PluginRegistry

registry = PluginRegistry()
registry.register(
    "workflow",
    {
        "verify_presets": ("unit", "lint"),
        "redlines": ("external_write", "private_data_export"),
    },
    api_version=1,
)
```

这样既能让私有项目保留专属规则与内部路径，又能确保开源引擎本体纯净可复用、零私密信息泄漏。

---

## 仓库目录结构

```text
agent_collaboration/
├── README.md
├── README_CN.md
├── CHANGELOG.md
├── LICENSE
├── pyproject.toml
├── docs/
│   └── assets/        # 中英文 SVG 架构图、基准图、闭环图与路由图 (*_zh.svg / *.svg)
├── examples/
│   ├── SKILL_agent_collaboration.md
│   ├── agents_md_snippet.md
│   ├── demo_dag.json
│   └── model-roles.example.json
├── src/agent_collaboration/
│   ├── cli.py
│   ├── refresh.py
│   ├── core/          # cas.py, gates.py, journal.py, receipt.py, spec.py, storage.py
│   ├── sched/         # lanes.py, leases.py, mcs_queue.py, probes.py
│   ├── control/       # blockers.py, cards.py, resume.py, status.py
│   ├── pipeline/      # dag.py, loop.py, policy.py
│   ├── backends/      # agy.py, base.py, codex.py, colab.py, router.py, shell.py
│   └── plugins/       # registry.py
└── tests/
    ├── test_p0_core.py
    ├── test_p1_mcs_sim.py
    ├── test_p2_control_and_loop.py
    ├── test_p3_backends_and_oss.py
    └── test_refresh.py
```

---

## 安全边界与隐私保护

- **本地执行权限边界：** `ShellBackend` 继承调用者本地权限。执行来自外部的 JSON 任务图或脚本前，请务必人工核对其中命令。
- **私有数据本地锁定：** 标记 `private_data: true` 的任务会被路由器拦截在本地，禁止发往 `codex`、`agy` 或 `colab` 等远端后端。
- **零内置凭据：** 使用 `codex`、`agy` 或 `colab` 后端前，需由用户单独安装并登录对应官方 CLI。
- **严格回执校验：** 内置纯标准库回执 Schema 校验支持 `type`、`enum`、`properties`、`required`、`additionalProperties`、`items`、`maxLength` 与 `minimum`，遇到不支持的约束默认拒绝放行。

---

## 开源许可证

本项目基于 [MIT License](LICENSE) 开源。

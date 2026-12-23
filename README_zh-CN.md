<img src="https://gw.alipayobjects.com/zos/antfincdn/R8sN%24GNdh6/language.svg" width="18"> [English](./README.md) | 简体中文

# tdd-gleaner

**拾穗者：汇集社区创作的虚拟歌手作品。**

tdd-gleaner 是[天钿 Daily](https://tdd.bunnyxt.com)（TDD）的视频发现、收录与复查项目。Fetcher 发现候选视频，Checker 判断内容是否符合收录范围，收录流程管理追踪资格。

## 当前阶段

项目处于评测阶段，目前有收录规则、评测计划、虚构示例，用于构建评测数据集的离线实验资料库，以及用于比较模型的评测工具。评测工具只用虚构响应测试过，尚未进行真实模型评测。[候选发现命令](docs/discovery.md) 将每轮候选和出处写入 PostgreSQL。每个关键词和每位 UP 主各有一个 Fetcher 实例。所有 evocalrank 期号由同一个实例处理。一个 YAML 文件可以批量注册多个实例，各自独立调度、记录历史和维护导出去重状态。

[checker 服务](docs/checker.md)判断提交的视频，在 PostgreSQL 里永久留档每次 decision，并为采集端写入 include 或 untrack 消息。

第一个里程碑是人工试标 50 条样本，并用相同的标题、简介和标签比较 Jev 与 OpenAI Decisions，记录分类错误、费用、延迟和失败情况，随后扩充评测数据集。

## 命令行

在项目目录运行 `python -m pip install .` 安装 `tdd-gleaner`，然后用 `tdd-gl --help` 查看命令。
`gleaner`、`tdd-gleaner` 和 `python -m gleaner` 支持相同的命令分组。

- 用 `tdd-gl fetcher --help` 查看候选发现和调度命令。
- 用 `tdd-gl lab --help` 查看实验资料库、标注和评测命令。
- 用 `tdd-gl checker --help` 查看 checker 服务命令。

升级已有脚本时，在原有实验选项或命令前加上 `lab`。已有数据目录和环境变量继续有效。

候选发现需要用 `python -m pip install '.[fetcher]'` 安装可选依赖。
[实例 YAML](gleaner/fetcher/instances) 和 [MID 排除名单](docs/discovery.md#uploader-exclusions) 随包安装。
用 `tdd-gl fetcher build-uploaders` 离线生成 UP 主配置，用 `tdd-gl fetcher filter-uploaders` 过滤补收计划。人工维护的配置放在 [`runtime/config/`](docs/discovery.md#runtime-layout)。
先初始化[独立的 PostgreSQL schema](docs/discovery.md#postgresql-setup)，设置
`GLEANER_FETCHER_DSN` 和 `GLEANER_FETCHER_ROOT`。旧 SQLite 运行目录需[单独处理](docs/discovery.md#upgrading-an-existing-runtime)。
确认启用的实例后，用 `tdd-gl fetcher start` 在前台运行调度器。参阅[调度指南](docs/discovery.md#foreground-scheduler)，
了解 cron、固定周期自动错峰、限时运行和各实例的调度记录。在首次运行前设置
`GLEANER_CHECKER_URL` 后，调度器会[在后台向 Checker 投递候选](docs/discovery.md#delivery-to-checker)。

[共享 API 客户端](docs/services.md)支持 B 站单页请求和榜单直连。用同一个 `tdd-gl fetcher run` 命令可以[按投稿时间窗回补](docs/discovery.md#publication-windows)，也可以[自动发现每周新榜单或按指定期号补查](docs/discovery.md#ranking-issues)。

checker 需要用 `python -m pip install '.[checker]'` 安装可选依赖。用
`tdd-gl checker shadow <aid>` 试跑单个视频（不产生任何效果），用 `tdd-gl checker start` 运行服务。参阅 [checker 指南（英文）](docs/checker.md)。

## 实验资料库

实验资料库仅依赖 Python 3.9+ 标准库。用 `tdd-gl lab` 可以导入候选 aid，获取标题、简介和标签并生成不可变的输入快照，以 CSV 导出和导入人工标注，并生成可校验的数据包。实验资料保存在显式指定、位于版本控制之外的数据目录中。

```bash
tdd-gl lab --data-dir /path/outside/the/repo init
```

完整流程与使用虚构数据的离线演示见[实验资料库说明（英文）](docs/experiment-store.md)。

## 评测工具

`tdd-gl lab` 可生成带哈希、开发集与验收集划分固定的数据集清单。它把每个快照发给 Jev 和 OpenAI Decisions，一次请求同时问两个问题，保存每次尝试的请求、响应、用量、耗时和错误，达到预设的调用次数或费用上限即停止，并在本地计算阈值和报告。见[评测工具说明（英文）](docs/evaluation-harness.md)。

## 测试

[测试目录](tests/) 按 `fetcher`、`checker`、`service` 和 `lab` 分组，跨模块测试放在 `tests/integration/`。
在仓库根目录执行以下命令。

```sh
python -m pip install '.[fetcher,checker]'
python -m unittest discover -s tests -t .
node --test tests/service/*.test.mjs
```

未设置 `GLEANER_CHECKER_TEST_DSN` 时，Python 会跳过数据库测试和 Fetcher 到 Checker 的 HTTP 测试。
运行全部用例需要[独占的临时 PostgreSQL 实例](docs/checker.md#tests)。CI 使用 PostgreSQL 和 Node.js 22
运行全套测试。外部 API 均使用合成响应。

## 文档

- [收录与标注规则](docs/criteria.md)
- [数据集与评测计划](docs/evaluation.md)
- [checker 服务（英文）](docs/checker.md)
- [实验资料库（英文）](docs/experiment-store.md)
- [评测工具（英文）](docs/evaluation-harness.md)
- [虚构样本格式](examples/sample.json)与[虚构资料获取样例](examples/synthetic/)

## 系统边界

- 发现来源可扩展。同一视频被重复发现时默认不重新推理，但每个请求都必须可追溯。
- checker 同时用于首次收录和复查。内容标签、追踪资格与采集频率相互独立。
- 管理员设置的持久强制收录或排除优先于自动判断。
- 新收录视频的持续采集，以频率控制和按追踪状态过滤为前提。

[Checker 指南（英文）](docs/checker.md)介绍了请求接口、存储和前置网关需要实施的访问控制。评测样本使用独立格式。

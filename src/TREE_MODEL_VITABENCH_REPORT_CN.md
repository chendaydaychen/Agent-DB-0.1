# Tree-DB Tree Transaction 与 VitaBench Real-data Bridge 实验报告

## 1. Tree 模型设计：与传统事务的区别

Tree-DB 的 Tree transaction 面向的是 agentic transaction 场景：一个 agent 在同一个任务里可能会探索多个候选路径，但最终只会选择一个 winner 对外提交。传统事务模型通常把每条候选路径都当成独立事务；Tree 模型则把这些候选路径组织在一个 root transaction 下面。

传统模式可以抽象成：

```text
candidate 1 -> 独立事务 probe / write / abort
candidate 2 -> 独立事务 probe / write / abort
candidate 3 -> 独立事务 probe / write / commit
```

Tree 模式可以抽象成：

```text
TSTART
  root: 读取共享上下文
  branch 1: 探索候选 1
  branch 2: 探索候选 2
  branch 3: 探索候选 3
TWINNER branch 3
TCOMMIT
```

核心差异有三点：

- `共享读`：root branch 可以先读取所有候选共同依赖的上下文，避免每个候选事务重复读。
- `私有分支`：每个 candidate branch 的试探写入先保存在 Tree transaction 内部，不立即对外可见。
- `winner-only commit`：最终只有 winner branch 的写集会进入提交计划，loser branch 被丢弃。

当前协议层对应命令包括：

- `TSTART`：开启 Tree transaction
- `TBRANCH <parent>`：创建候选分支
- `TGET / TGETS`：分支内读取，`TGETS` 表示 strict read
- `TPUT`：分支内暂存写
- `TWINNER`：选择最终 winner branch
- `TCOMMIT`：只提交 winner path

代码上，Tree 分支状态定义在 [tree_txn.h](/home/cht/Tree-DB/Storage/System/tree_txn.h:57)，提交计划生成在 [tree_txn.cpp](/home/cht/Tree-DB/Storage/System/tree_txn.cpp:70)，执行入口在 [txn.cpp](/home/cht/Tree-DB/Storage/System/txn.cpp:594)。

## 2. Tree 模型优化

### 2.1 大值写入共享引用

VitaBench 映射后的候选答案是完整 JSON 字符串，不是小整数。早期如果每个 branch 都复制完整 value，Tree 在真实 workload 上会被字符串复制成本拖慢。

因此 `StagedWrite` 使用 `std::shared_ptr<const std::string>` 保存 value，多个 staged write 可以共享底层字符串，定义在 [tree_txn.h](/home/cht/Tree-DB/Storage/System/tree_txn.h:36)。

### 2.2 `tree_commit()` bucket cache

Tree 提交时需要认证 boundary read 和 insert-absent write。为了避免同一个 key hash 反复 `locate_bucket()`，`tree_commit()` 内部维护 bucket cache，减少重复定位 bucket 的开销。实现见 [txn.cpp](/home/cht/Tree-DB/Storage/System/txn.cpp:797)。

### 2.3 Tree transaction 内部 key lookup cache

为了让同一个 Tree transaction 内的 sibling branch 更轻，我们新增了 per-tree-transaction key lookup cache：

- 定义在 [tree_txn.h](/home/cht/Tree-DB/Storage/System/tree_txn.h:78)
- 使用位置在 [txn.cpp](/home/cht/Tree-DB/Storage/System/txn.cpp:193)
- `tree_read()` 和 `tree_write()` 都通过缓存读取 committed row 元数据，见 [txn.cpp](/home/cht/Tree-DB/Storage/System/txn.cpp:615) 和 [txn.cpp](/home/cht/Tree-DB/Storage/System/txn.cpp:677)

它缓存的是：

- key 是否存在
- row 指针
- read timestamp
- 可选 committed value

这个优化不改变提交语义。最终是否能提交，仍由 `tree_commit()` 对 winner path 做认证。

### 2.4 Lazy loser branch

真正带来大幅提升的是 lazy loser branch。

在 `winner_refresh_update` 这类 winner-only 场景里，候选答案已经在 benchmark/agent 层生成，数据库并不需要把每个 loser candidate 都 `TPUT final_answer`。因此 Tree 模式现在只创建候选 branch，并在选择 winner 后才执行唯一的 winner `TPUT`。

实现位置在 [vitabench_realdata_eval.py](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:824)。

但 `absent_insert_conflict` 场景例外。它本身就是在测“分支基于 absent 状态做试探写，提交前被外部事务插入同 key”的认证成本。因此该场景仍保留 eager staged write，避免改变测试语义。

## 3. VitaBench 接入方式与客观性保证

### 3.1 接入目标

Tree-DB 是内存 KV 数据库，不是 VitaBench 官方的多工具业务环境。因此我们的目标不是复刻 VitaBench leaderboard，而是使用 VitaBench 官方真实任务作为语义数据源，构造一个可重复、可判分、可对照的 KV transaction benchmark。

这条线可以称为：

```text
VitaBench real-data bridge for Tree-DB
```

### 3.2 数据映射

脚本入口是 [vitabench_realdata_eval.py](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:1)。

每个 VitaBench task 被映射为：

- `question`：用户任务描述
- `context`：用户 profile / 场景上下文
- `constraints`：评价约束
- `evidence`：message history / order summary
- `domain`：任务领域
- `gold_answer`：官方 expected state 中的 required order JSON

这些字段会被预加载为 Tree-DB 中的共享 KV context，逻辑在 [context_key_map()](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:523) 和 [preload_context()](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:554)。

每次实验 run 只写自己的 `final_answer` key。为了避免不同实验互相污染，run key 中包含：

- requested branch count
- actual branch count
- seed
- run tag
- run id

实现见 [run_key_map()](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:534)。

### 3.3 候选答案生成

我们不在实验中调用 LLM，避免模型随机性影响数据库性能判断。候选答案从官方 gold order 出发，用 deterministic mutation 生成错误候选，最后再追加 gold candidate。

候选生成逻辑在 [build_candidates()](/home/cht/Tree-DB/scripts/vitabench_realdata_eval.py:424)。

扰动类型包括：

- total price perturbation
- note perturbation
- status perturbation
- store perturbation
- product quantity perturbation
- product attribute perturbation
- order id perturbation

这样可以保证：

- 所有任务来自官方数据
- gold answer 不被修改
- 候选生成可复现
- 判分完全确定

### 3.4 三种执行模式

`baseline`：

```text
for candidate in candidates:
  START
  GET question/context/constraints/evidence
  ABORT

winner = choose_best(candidates)

START
GET question
GET constraints
PUT final_answer = winner
COMMIT
```

这是一个偏强的传统 baseline。每个候选只做只读 probe，最后 winner 才写。

`baseline_speculative`：

```text
for candidate in candidates:
  START
  GET question/context/constraints/evidence
  PUT final_answer = candidate
  if candidate is winner:
    COMMIT
  else:
    ABORT
```

它更接近传统 speculative execution：每个 loser candidate 都真的经历读写事务，只是最后 abort。

`tree`：

```text
TSTART
TGET root question/context/constraints/evidence

for candidate in candidates:
  TBRANCH root
  if scenario requires speculative insert:
    TPUT branch final_answer = candidate

winner = choose_best(candidates)
TWINNER winner_branch
TGETS winner_branch question
TGETS winner_branch constraints
TPUT winner_branch final_answer = winner
TCOMMIT
```

Tree 的核心是共享 root context 和 winner-only commit。对 winner-only 场景，loser branch 是 lazy 的；对 insert-absent conflict 场景，保留 eager staged write。

### 3.5 客观性保证

这套 benchmark 的客观价值来自三点。

任务真实性：

当前 pinned cases 来自官方 VitaBench delivery domain，manifest 在 [vitabench_cases.json](/home/cht/Tree-DB/scripts/vitabench_cases.json:1)。

判分确定性：

最终只比较 `final_answer` 与官方 required order 的 canonical JSON，不依赖人工判断或 LLM 打分。

对照公平性：

三种模式执行同一批 task、同一批 candidates、同一个 gold answer，并且 `absent_insert_conflict` 下三种模式都会经历一次 abort + retry。

## 4. 实验方法、结果与分析

### 4.1 实验设置

服务启动：

```bash
LD_LIBRARY_PATH=/opt/gcc-11.4/lib64:/opt/gcc-11.4/lib/gcc/x86_64-pc-linux-gnu/11.4.0 \
  /home/cht/Tree-DB/build-local/rundb
```

VitaBench real-data bridge 命令模板：

```bash
/home/cht/miniconda3/envs/tree-db/bin/python \
  /home/cht/Tree-DB/scripts/vitabench_realdata_eval.py \
  --data-root /home/cht/datasets/VitaBench \
  --mode compare_all \
  --host 127.0.0.1 \
  --port 19091 \
  --seed 20260511 \
  --run-tag lazycache2 \
  --workers 4 \
  --repeats 40 \
  --candidate-count 5|8|12
```

结果文件在 [results_lazy2](/home/cht/Tree-DB/results_lazy2)。

### 4.2 场景说明

`winner_refresh_update`：

该场景没有外部冲突，主要测多候选选择和 winner-only commit。Tree 可以最大化利用 lazy loser branch，因此这是最能体现 Tree 模型价值的主场景。

`absent_insert_conflict`：

该场景模拟 `final_answer` 起初不存在，但提交前被外部事务抢先插入。三种模式都需要首轮 abort，随后 retry 成功。该场景主要测多个 Tree root transaction 之间的并发控制、insert-absent 认证和 retry 成本。

### 4.3 VitaBench 结果

`end_to_end_tps`：


| 场景                     | 分支数 | baseline | baseline_speculative | tree   |
| ---------------------- | --- | -------- | -------------------- | ------ |
| winner_refresh_update  | 5   | 560.65   | 483.42               | 846.67 |
| winner_refresh_update  | 8   | 412.59   | 375.09               | 817.30 |
| winner_refresh_update  | 12  | 329.88   | 269.44               | 728.60 |
| absent_insert_conflict | 5   | 290.08   | 227.42               | 287.52 |
| absent_insert_conflict | 8   | 233.95   | 174.92               | 230.46 |
| absent_insert_conflict | 12  | 175.57   | 128.90               | 183.24 |


`decision_tps`：


| 场景                     | 分支数 | baseline | baseline_speculative | tree   |
| ---------------------- | --- | -------- | -------------------- | ------ |
| winner_refresh_update  | 5   | 171.98   | 150.20               | 310.36 |
| winner_refresh_update  | 8   | 124.12   | 104.34               | 306.82 |
| winner_refresh_update  | 12  | 92.61    | 72.80                | 258.44 |
| absent_insert_conflict | 5   | 80.64    | 63.42                | 88.74  |
| absent_insert_conflict | 8   | 63.34    | 47.14                | 71.02  |
| absent_insert_conflict | 12  | 46.96    | 35.06                | 51.63  |


### 4.4 优化效果

与优化前 `results_branchfix` 对比，Tree 在 `winner_refresh_update` 下提升明显：


| 分支数 | Tree TPS 优化前 | Tree TPS 优化后 | 提升     |
| --- | ------------ | ------------ | ------ |
| 5   | 572.10       | 846.67       | +48.0% |
| 8   | 449.19       | 817.30       | +81.9% |
| 12  | 386.72       | 728.60       | +88.4% |


`tree_branch_ms` 下降更直接：


| 分支数 | 优化前     | 优化后     | 变化     |
| --- | ------- | ------- | ------ |
| 5   | 3.593ms | 0.737ms | -79.5% |
| 8   | 5.763ms | 1.114ms | -80.7% |
| 12  | 6.716ms | 1.596ms | -76.2% |


这说明 lazy loser branch 正确命中了 Tree 模型的主要开销：loser branch 不应该完整物化最终写入。

### 4.5 `tree_db_test.py` 结果

我们也用 [tree_db_test.py](/home/cht/Tree-DB/scripts/tree_db_test.py:1) 跑了两个 synthetic agentic workload。

命令核心参数：

```bash
--workers 4
--tasks-per-worker 80
--branches 12
--common-keys 8
--branch-retouch-keys 2
--hot-buckets 4
```

`agent_speculative`：


| 模式       | throughput     | success rate | p95 latency |
| -------- | -------------- | ------------ | ----------- |
| baseline | 134.71 tasks/s | 93.75%       | 55.992ms    |
| tree     | 239.13 tasks/s | 69.38%       | 20.495ms    |


`agent_probing`：


| 模式       | throughput     | success rate | p95 latency |
| -------- | -------------- | ------------ | ----------- |
| baseline | 157.32 tasks/s | 93.44%       | 47.905ms    |
| tree     | 287.68 tasks/s | 72.50%       | 19.084ms    |


这个结果说明 Tree 在多分支 agentic workload 中能显著提高单位时间完成的成功任务数，并降低尾延迟。但 Tree 的 success rate 更低，retry 更多，说明瓶颈已经从单个 Tree transaction 内部的 loser branch 成本，转向多个 Tree root transaction 之间的并发控制。

### 4.6 结果分析

第一，Tree 模型在 winner-only 场景中符合预期。

分支数从 5 增加到 12 时，baseline 的 TPS 随分支数显著下降，而 Tree 因为 loser branch lazy 化，下降幅度小得多。因此 Tree 相对优势随着分支数增加而扩大。

第二，`baseline` 是一个偏强对照。

它每个候选只做只读 probe，winner 才写一次。如果与 `baseline_speculative` 对比，Tree 优势更明显，因为传统 speculative execution 需要为每个 loser 付出独立读写事务成本。

第三，`absent_insert_conflict` 不是 lazy loser 的主场景。

这个场景必须保留 eager insert-absent staged write，否则就不再测 insert-absent conflict。因此 Tree 在该场景提升较温和，但 decision_tps 仍高于 baseline。

第四，下一步瓶颈是多个 Tree root transaction 之间的并发控制。

`tree_db_test.py` 已经显示：Tree throughput 和 p95 latency 更好，但 success rate 更低。这说明单个 Tree root 内部已经更轻，后续需要优化的是多个 Tree root 同时提交时的冲突认证和 retry 策略。

## 5. 下一步工作

下一阶段重点应放在 Tree root transaction 之间的并发控制：

- 缩小 `tree_commit()` 的 winner path certification 范围
- 优化 insert-absent conflict 的认证路径
- 减少 hot bucket latch 竞争
- 支持局部 retry 或 winner path refresh，避免整个 Tree root transaction 从头重跑
- 在 `tree_db_test.py` 中加入更细粒度的 abort 原因统计，区分 row wts conflict、boundary conflict 和 bucket conflict

总结来说，当前工作已经证明：

- Tree 模型能减少单个 agent 内部多候选探索的无效工作
- lazy loser branch 是关键优化
- VitaBench real-data bridge 能客观地把真实任务语义映射到内存 KV 数据库上
- 下一阶段瓶颈已经转移到多个 Tree root transaction 间的并发控制


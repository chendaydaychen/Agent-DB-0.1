# Tree-DB

Tree-DB 是一个内存 KV 数据库原型，支持普通 OCC 事务和 `Tree transaction`。

`Tree transaction` 的核心思想是：

- 一个任务内部可以创建多个候选分支。
- 分支共享公共上下文读。
- 只有最终胜出的 `winner branch` 会真正进入提交路径。

- `scripts/tree_db_test.py` 是 synthetic Tree workload 测试脚本。
- `scripts/db_test.py` 是普通 KV 压测脚本。
- `scripts/vitabench_realdata_eval.py` 是 VitaBench real-data bridge 评测脚本。
- `scripts/vitabench_cases.json` 是当前固定使用的 VitaBench case manifest。


如果要跑 VitaBench bridge，还需要本地准备 VitaBench 数据集目录，例如：

```bash
/path/to/VitaBench
```

其中当前脚本默认读取：

```bash
/path/to/VitaBench/delivery/tasks.json
```

## 编译

在项目根目录执行：

```bash
cmake -S . -B build-local
cmake --build build-local -j4
```

生成的服务可执行文件是：

```bash
build-local/rundb
```

## 启动数据库

直接运行：

```bash
./build-local/rundb
```


### 1. 普通基准

```bash
python3 scripts/db_test.py --host 127.0.0.1 --port 19091
```

### 2. Tree synthetic workload

```bash
python3 scripts/tree_db_test.py \
  --mode agent-compare \
  --host 127.0.0.1 \
  --port 19091 \
  --workers 4 \
  --tasks-per-worker 80 \
  --branches 12
```

### 3. VitaBench real-data bridge

```bash
python3 scripts/vitabench_realdata_eval.py \
  --data-root /path/to/VitaBench \
  --mode compare_all \
  --host 127.0.0.1 \
  --port 19091 \
  --workers 4 \
  --repeats 40 \
  --candidate-count 12
```

## VitaBench bridge 说明

当前接入方式不是复刻官方完整 agent-tool 环境，而是做了一条面向 Tree-DB 的 real-data bridge：

- 从官方 VitaBench 任务中抽取 `question`
- 抽取 `context`
- 抽取 `constraints`
- 抽取 `evidence`
- 抽取目标订单状态作为 `gold answer`

然后把这些内容预加载到 Tree-DB 的 KV 空间中，再比较：

- `baseline`
- `baseline_speculative`
- `tree`

三种执行模式在真实任务语义驱动下的事务执行开销。


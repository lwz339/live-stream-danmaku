# 入库可靠性与吞吐对照测试

从仓库根目录运行。需要 Python 3.9+、Go（符合 go.mod）、Git、可访问 Docker daemon 的 Docker Compose v2，以及下载镜像/Go 依赖的网络。测试使用仓库现有的 MySQL 8.0、Wurstmeister Kafka/Zookeeper 镜像体系；如果旧镜像不可获取，需要先替换镜像并验证对应配置。

```bash
# 先确认这个命令成功
 docker info

# 默认：每场景 5 万条，吞吐 3 轮，3 分区
python3 scripts/persistence-test/run.py

# 只测正常入库：每轮 100 万条，新旧版本各 3 轮
python3 scripts/persistence-test/run.py --throughput-only --messages 1000000 --rounds 3 --timeout 600

# 增加压力：每场景 50 万条，吞吐 5 轮
python3 scripts/persistence-test/run.py --messages 500000 --rounds 5 --timeout 600
```

没有 Docker 权限时，请在有权限的终端执行。若整个脚本通过 sudo 运行，需要确保该环境能够找到 Go 并读取仓库；优先使用已经配置好 Docker 访问权限的普通用户。

## 对照方式

- 修改前：默认固定到 `bc6c8ff080f2753adfd6daf091aa8bc9ac532983`；可用 `--baseline <commit>` 指定仍采用共享 msgChan 的旧版本。
- 修改后：运行时复制当前工作区的 Go 源码，因此包含尚未提交的修改。
- 压测开始前自动执行真实 MySQL 集成测试（重复写入、取消、真实错误传播），失败则终止；输出见 `mysql-integration.log`。
- 两个版本分别构建到报告目录，不切换当前分支，不修改现有源码。
- 共用同一个测试入口，批量 1000、连接池上限 8、同样的数据、分区数和消费参数。入口直接使用各版本的 Consumer 和 Repo。
- 压测 Producer 使用与实际服务一致的随机分区器，各分区消息数会有随机波动；旧的固定 Key 哈希测试使用不同的分区分布。
- 为避免旧 InitDB 启动删表，每个场景创建独立测试库并 AutoMigrate；本脚本测的是消费与落库逻辑，不测试原入口的删表行为。
- 使用独立 Docker Compose 项目；默认 MySQL `127.0.0.1:13306`、Kafka `127.0.0.1:19092`。不连接项目原来的 3306/9092 服务。

## 场景和判断

| 场景 | 操作 | 可靠实现应达到 |
|---|---|---|
| throughput | 预先写入固定数量 Kafka 消息，然后启动 Consumer 清空积压；前后版本交替顺序 | 无缺失、无重复，记录吞吐 |
| outage | 启动空 topic 的消费者，停止测试 MySQL，发送消息，保持故障至少 10 秒后恢复 | 消息全部补齐 |
| replay | 正常落库后，用新的消费组重放相同 Kafka 记录 | 允许再次入库，检查无缺失并记录重复数 |
| crash | 暂停测试 MySQL，发送消息，等待 3 秒，SIGKILL 消费者，恢复 MySQL，再使用原消费组启动新进程 | 未完成消息全部恢复 |

每条输入消息有唯一内容编号及 request_id。故障场景允许重复，正常吞吐场景要求无重复。最终按完整内容编号集合检查缺失、重复和意外数据；不仅比较总行数。Producer 使用同步发送，加载失败会终止测试，不把入队数当作 Kafka 成功数。

吞吐计时从启动 Consumer 前开始，到首次观察到 MySQL 已提交记录数达到目标时结束；排除 Kafka 预加载、等待 offset 提交、固定 3 秒稳定等待及最终集合核对。包含启动和每 250ms 计数轮询（另有查询/进程耗时）；这是积压处理速度，**不是稳态最大 QPS**。最终集合检查不通过的结果不能当作有效吞吐。建议较大数据量并比较多轮中位数；计数查询本身也会产生开销，两版本使用相同测量方式。旧报告包含固定等待，不能与更新后的数值直接比较。

`--throughput-only` 只执行正常入库对照，不注入故障、不重放；仍核对全部消息编号是否有缺失、重复。

单 broker 不验证副本容错；本脚本不包含客户端 ACK、广播、Producer 故障、消费者重平衡，也不精准注入“DB commit 后、offset commit 前”的窗口。重放场景验证已入库记录再次消费时的数据库结果。

## 输出和清理

脚本结束会打印结果目录（默认 `/tmp/danmaku-comparison-*`）：

- `report.md`：前后对照表和吞吐中位数。
- `results.json`：参数、基线 commit、每项结果和错误。
- `*.log` / `infrastructure.log`：消费者和基础设施日志。
- `before/`、`after/`：实际测试的代码快照。
- `working-tree.diff`、`images.txt`：工作区修改和镜像信息。

可以用 `--output /绝对路径/新目录` 指定报告位置，不要复用已有测试目录。

默认结束时删除本次测试的容器和关联卷，报告保留。`--keep` 保留容器以便排查，并打印清理命令。强制终止脚本可能来不及清理，可用 `docker compose ls` 找到本次 `dmtest...` 项目后，使用该项目名和此目录 compose.yaml 执行 `down -v`。

端口冲突时：

```bash
python3 scripts/persistence-test/run.py --mysql-port 23306 --kafka-port 29092
```

退出码：0 表示脚本完成且修改后各项通过（旧版可靠性失败属于预期对照）；1 表示环境/执行错误；2 表示修改后存在失败项。发生故障时先查看日志，不要把运行失败当作性能数据。

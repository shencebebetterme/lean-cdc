# Lean CDC

验证变更数据捕获（CDC）客户端**每次提交后的完整库存**，覆盖断线重连后的重复投递。

[English](README.md) · [LeanFactory](https://github.com/shencebebetterme/LeanFactory/blob/main/PROJECTS.md#lean-cdc) · [Lean 证明](CDC.lean) · [采集器](scripts/capture.py)

> 接收端的检查点已经到达提交 2，但独立读者看见两个租户各有 50 件货，源表分别是 30 件和 70 件。此时行数、库存总量都正确，最终两张表也完全一致。

实验使用本地 PostgreSQL 16.16，数据库未经修改。四个独立的物化数据库读取同一个逻辑发布。接收端每次提交后，另一个 SQL 连接读取整张物化表、检查点和触发器计数。反例通过关闭示例接收端的去重保护产生。

## 离线复现

在仓库根目录使用 [Lean 4.35.0](lean-toolchain)、Lake 和 Python 3.10+。离线验证只依赖标准库。

```sh
lake build
python3 -S scripts/verify.py examples/good.json
python3 -S scripts/compare.py examples/good.json examples/alternate.json

# 下列两条命令均返回 1，表示 Lean 已验证反例。
python3 -S scripts/verify.py examples/bad.json
python3 -S scripts/compare.py examples/good.json examples/bad.json
```

[反例](examples/bad.json)报告 `badCuts = [3]`、`badWrites = [3,4]`、`finalMatches = true`。第 3 次投递使两个租户的库存回退，第 4 次投递恢复了正确的库存，却又执行了 3 次不应发生的写入。

| 投递次数 | 收到的提交序号 | 检查点 | SKU 7 应有库存，租户 1 和 2 | 故障接收端 | 写入次数，正常 / 故障 |
|---|---|---|---|---|---|
| 1 | 1 | 1 | 50、50 | 50、50 | 3 / 3 |
| 2 | 2 | 2 | 30、70 | 30、70 | 3 / 3 |
| 3，重连后 | 1 | 2 | 30、70 | **50、50** | 0 / **3** |
| 4 | 2 | 2 | 30、70 | 30、70 | 0 / **3** |
| 5 | 3 | 3 | 30、65 | 30、65 | 6 / 6 |

第 3 次投递时，加上 SKU 11 的 5 件商品，两张表都只有 3 行、共 105 件。如果缓存或履约服务此时读取物化表，就可能使用错误的租户库存。只在最终状态比较校验和会漏掉这次错误。

| 记录 | 收到的源提交序号 | 场景 |
|---|---|---|
| [基线](examples/baseline.json) | 1、2、3 | 一次读完并确认 |
| [正常重连](examples/good.json) | 1、2、1、2、3 | 接收前两笔提交后，尚未向复制槽确认就断开 |
| [另一种重连](examples/alternate.json) | 1、2、3、2、3 | 先确认提交 1，之后重放提交 2 和 3 |
| [故障重连](examples/bad.json) | 1、2、1、2、3 | 与正常重连采用相同计划，只关闭重复提交保护 |

## 证明的性质

[CDC.lean](CDC.lean)建模一张主键为 `(tenant, sku)` 的源表及其有序事务流，每笔事务至少含一条变更。接收端将行转换为 `(tenant × 65536 + sku, units)`。两端都按主键排序。更新和删除必须带完整旧行。

对任意有限记录，`CDC.sound` 从检查成功推出 `CDC.Valid`，`CDC.complete` 证明反向蕴含。

- **源表历史**。删除和更新必须找到值完全相同的旧行，新行必须使用空闲主键。每次提交后，SQL 实测快照必须按键有序，且行的内容和出现次数必须与逐条重放一致。`CDC.Applied.split` 证明同一笔事务内部的任意重放前缀仍然满足键唯一性。示例的提交 3 包含跨租户改键、删除后以新数量重新插入同一个键、再增加一行。
- **投递与确认**。新会话从上次已确认的位置继续，按连续序号投递。确认位置单调前进且不能超过已投递的范围，最后必须确认所有提交。接收端也不能跳过从未收到的事务。
- **任意投递前缀**。以此前收到的最大提交序号为准，序号 0 表示初始快照。`CDC.Valid.prefix` 证明实测检查点及完整物化表都对应这一源表版本。`identify` 将任意物化行还原到原始租户、SKU 及数量，`unique_keys` 排除重复物化键。
- **重试的写入效果**。`duplicate` 证明重放旧提交时，检查点和整张表保持不变，触发器写入计数增量为零。新提交的成本为一次检查点更新、每条变更一次行写入，每次改键再加一次旧键删除。`once` 证明所有实际发生写入的投递对应的提交序号恰好依次是 `[1, …, n]`。这里统计安装触发器的两张表。
- **不同重启计划的对比**。`compare` 证明在初始快照和事务流相同的前提下，只要两个有效记录的前缀覆盖到同一提交，物化状态就完全一致。对故障样例，Lean 可以分别从中间状态错误和重复写入的提交序列推出记录无效。

### 导出和核验证书

```sh
python3 -S scripts/verify.py examples/good.json --write accepted.lean
python3 -S scripts/verify.py examples/good.json --verify accepted.lean
python3 -S scripts/compare.py examples/baseline.json examples/alternate.json --write aligned.lean
./scripts/check.sh
```

退出码 0 表示 Lean 验证通过，1 表示 Lean 证实反例，2 表示输入格式、证书或工具错误。`--write` 要求使用新路径。验证器将证书与输入原始字节的 SHA-256 绑定，只执行根据受限数据重新生成的 Lean 声明。外部证书只做逐字节比对。Lean 内核使用 `decide +kernel` 计算结论和诊断信息。[审计脚本](tests/Audit.lean)检查定理依赖，测试脚本还会运行 `leanchecker`。

## 从 PostgreSQL 重新采集

测试环境为 Linux x86-64 普通用户、CPython 3.13。构建需要 C 编译器、GNU Make、curl、tar、bzip2 和 sha256sum。[构建脚本](scripts/build-postgres.sh)使用固定的 SHA-256 校验 [PostgreSQL 16.16 源码包](https://ftp.postgresql.org/pub/source/v16.16/)，安装到项目内的 `.venv/pg`。安装阶段下载依赖，采集阶段无需外部服务、已有数据库或账号凭据。

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
./scripts/build-postgres.sh
.venv/bin/python scripts/capture.py .venv/recaptured
diff -ru examples .venv/recaptured
./scripts/check.sh --live
```

输出目录须为空。每次采集都会创建独立临时集群，禁用 TCP，只开放私有 Unix 套接字，隔离客户端配置，最后停服并删除临时数据。创建复制槽和取得初始快照时暂停源表写入。另有一笔清空库存后整体回滚的事务，采集器会核对 SQL 提交的事务 ID 与逻辑流中的事务 ID。

[解码器](scripts/pgoutput.py)通过[复制槽二进制读取函数](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-REPLICATION)解析真实的 [pgoutput v1 消息](https://www.postgresql.org/docs/16/protocol-logicalrep-message-formats.html)，表配置为 `REPLICA IDENTITY FULL`。每个会话先预读，再依次写入和观测。确认时消费相同的一批变更，未确认就断开连接时，下一会话会读到重复投递。采集器每次都核对事务身份、内容和顺序。记录以提交结束 LSN 的顺序编号，省去依赖机器的地址、事务 ID 和时间戳。这个场景验证[客户端对重复变更的处理](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)。

接收端在同一事务中锁定检查点，若 `end_lsn <= frontier` 就直接返回，否则执行删除和写入，最后以 `greatest` 更新检查点。反例仅移除提前返回这一步。物化表和检查点表上的行级触发器独立计数，观察者在另一个连接上使用可重复读快照。所有返回行与计数均来自数据库。

### 自定义工作负载

可复制 [scripts/workload.json](scripts/workload.json)。初始行按 `[tenant, sku, units]` 编写，事务按顺序执行 `["add", tenant, sku, delta]`、`["move", tenant, sku, newTenant, newSku]`、`["drop", tenant, sku]` 或 `["put", tenant, sku, units]`。其中 put 要求插入空闲键。使用 3 至 12 笔事务，重启位置取第 2 笔至倒数第 2 笔之间。

```sh
.venv/bin/python scripts/capture.py .venv/trial --workload scripts/workload.json --restart-after 2
python3 -S scripts/verify.py .venv/trial/good.json
```

接入其他接收端时，按[记录格式](examples/good.json)输出源表初始快照、物化表初始状态、各次提交的有序旧行与新行、独立读取的源表快照、各次会话的起始及确认位置、每次投递后的观测值。缺失的行像使用 JSON `null`。观测值包括收到的提交序号、物化检查点、有序行和触发器计数增量。所有序号对应同一个逻辑发布。

[JSON 适配器](scripts/model.py)限制每张快照最多 16 行，每份记录最多 12 笔提交、48 条变更、12 个会话和 24 次投递。租户 ID 取有符号 32 位非负整数，SKU 使用 16 位无符号整数，数量取有符号 64 位非负整数。Lean 模型使用自然数。

## 适用范围

验证对象为单一有序逻辑发布、两端各一个写入者的观测记录。SQL 与 WAL 适配器、初始快照对齐、记录完整性、序号转换和触发器计数属于可信边界。本实验覆盖客户端重连。服务器崩溃恢复、并发快照切换、DDL、部分行像、任意批处理、多分区及外部副作用超出本项目范围。故障来自示例接收端，不能据此推断 PostgreSQL 存在缺陷。

[Apache-2.0](LICENSE)

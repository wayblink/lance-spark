# lance-spark 厂内落地路线图：从烟测到生产

> 状态：草案 · 2026-11-10 · 内部文档（不进 mkdocs 站点）
> 配套：`docs/design/deployment-plan.md`（为什么这么部署、已核实的事实与风险）
>
> 本文只回答一件事：**从今天到"可以上生产"，中间要过哪几道门、每道门怎么判定通过。**

## 0. 一页结论

六个阶段，五个门禁。每道门的判定标准都可执行（命令或指标），不靠"感觉差不多了"。

| 阶段 | 一句话 | 出口门禁 | 预估 | 谁主导 |
|---|---|---|---|---|
| P0 环境核查 | 把六件事实问清并回传 | G0：环境报告齐全，无红项 | 0.5 天 | 厂内 + 我们 |
| P1 单机烟测 | 本地盘 + `dir` 跑通全链路 | G1：烟测脚本全绿 + 集成测试子集绿 | 1 天 | 我们 |
| P2 对象存储接入 | 换到内网 S3（HDFS 不被 Lance 支持） | G2：读写/提交流/长作业/并发四关 | 1–2 天 | 双方 |
| P3 元数据治理 | `hive3` 接入 + 多租户隔离 | G3：Hive 侧可见、跨会话可读、目录不搬 | 2–3 天 | 双方 |
| P4 生产化 | 监控/备份/容量/升级/回滚 | G4：运维手册演练一遍能走通 | 1 周 | 我们 |
| P5 灰度上线 | 一个真实业务上线 | G5：连续 7 天无 S1/S2 | 2 周观察 | 厂内 |

关键依赖：**P4 才引入我们自制的 `ivf_rq` 发行版**。P1–P3 一律用上游 `0.9.0-beta.2`，这样 P2 的认证风险不会和新代码搅在一起。

## 1. 阶段定义与门禁

### P0 环境核查（0.5 天）

**动作**：在目标节点上跑 `scripts/smoke/dir_namespace_smoke.py --check-env`，回收输出。它采集：Spark/Scala/JDK 版本、OS 与架构、glibc 版本、Python、jar 是否存在、存储根是否可列举、相关环境变量。

**必须回答的六件事**（`deployment-plan.md` §7）：Spark/Scala/JDK；存储版本与是否 Kerberos（以及是否有 MinIO/S3 备选，**OSS 不支持**）；有无 Hive metastore；节点能否访问内部 Nexus / HDFS 上的 jar；executor 容器内存；目标场景与数据规模。

**门禁 G0（全部满足才进 P1）**

1. glibc ≥ 2.27（`ldd --version`）。不满足 ⇒ 换节点池或换镜像，**不要往下走**。
2. Spark ∈ {3.4, 3.5, 4.0, 4.1, 4.2} 且 Scala 版本匹配；Spark 4.x ⇒ JDK ≥ 17。
3. 存储根可从 driver 与 executor 双向读写（`dir` 根目录创建/列举/删除）。
4. jar 分发路径确定（预置本地 / HDFS / Nexus 三选一）并实测一次拉取成功。
5. executor 容器内存已知，能算出缓存基线（内存的 1/4，三个变量之和 ≤ 堆外可用）。

### P1 单机烟测（1 天）

**动作**：本地盘 + `dir` 命名空间，跑 `scripts/smoke/dir_namespace_smoke.py`；同时把 `integration-tests` 的 DDL/DML/索引子集在目标 Spark 版本上跑一遍。

**门禁 G1**

1. 烟测脚本 8 项全 PASS（建命名空间/建表/写入/计数/DELETE/建索引/向量检索/REFRESH/DROP）。
2. 集成测试子集 0 failed（`pytest integration-tests/test_lance_spark.py -k "Index or Search or Insert"`）。
3. 显式配置缓存三变量后，重复 5 次建索引 + 查询，executor 无 OOM、无 native 崩溃。
4. `SHOW INDEXES` 能报出段数与未覆盖 fragment（可观测性雏形）。

### P2 对象存储接入（1–2 天）

> **2026-11-11 更正**：`lance-core 12.0.0` 不支持 `hdfs` scheme（实测报错列出支持列表），原「HDFS + Kerberos」方案作废。厂内实际走内网 S3 兼容端点，Kerberos 风险同时消失。

**动作**：`--root s3://<bucket>/<prefix>` + `storage.endpoint=http://oss.i.shaipower.com`（`region`、`allow_http` 按需），复跑烟测并加四项压力验证。

**门禁 G2**

1. **写入与提交**：10 万行写入成功，且 `DESCRIBE HISTORY`（或 `SELECT * FROM t VERSION AS OF n`）能读回旧版本。
2. **事务语义**：两个并发 job 写同一张表，一个成功一个因版本冲突失败并给出可读错误（而不是静默丢数据）。
3. **长作业**：≥ 1 小时的写入 + 建索引作业，跨 Kerberos 票据续期不失败。
4. **删除与 compaction**：`DELETE`、`OPTIMIZE`、`VACUUM` 三段跑通，`VACUUM` 后旧版本不可读、新版本正常。

### P3 元数据治理（2–3 天）

**动作**：加 `lance-namespace-hive3-0.4.2-bundle.jar`，`impl=hive3` + `parent` + metastore thrift，把 P2 的同一个 HDFS 目录挂到 metastore 下。

**门禁 G3**

1. 表在 Hive 侧（`beeline` / `SHOW TABLES`）可见，路径指向同一目录，**数据不用搬**。
2. 跨会话 / 跨用户（有权限/无权限两个账号）行为符合预期：有权限可读写，无权限被拒。
3. 多租户：两个 catalog 各自限额，缓存总量不超过容器预算（按 catalog 相乘验证一次）。
4. 目录式与 metastore 式两种入口读同一张表结果一致。

### P4 生产化（1 周）

**动作**：引入自制发行版（含 `ivf_rq`）并补齐运维面。

**交付物**

1. **发行**：内部 Nexus + HDFS 双份；版本号固定（如 `0.9.0-beta.2-lanceindex.1`）；jar 裁成单平台（去掉 darwin/linux-arm）。
2. **监控**：作业级成功率与耗时、`SHOW INDEXES` 的段数/覆盖缺口、executor 缓存与 OOM 计数。OpenTelemetry 开关已内置。
3. **容量**：单表行数上限、索引体积估算公式（`num_bits × dim / 8` 字节/行）、vacuum retention 策略。
4. **备份与回滚**：Lance 的 version/tag 即快照；写清"误删表/误 vacuum"的恢复步骤与不可恢复边界。
5. **运维手册**：上线/升级/回滚/故障排查四节，含"缓存 OOM""glibc 不匹配""Kerberos 过期""索引与数据不一致"四类已知故障的处理。
6. **能力边界**：向量索引 `num_partitions=1`、`OPTIMIZE INDEX` 被拒（段不可合并）、1bit 需 `refine_factor≥30`——逐条写进用户可见文档。

**门禁 G4**

1. 按运维手册从零搭一套环境（沙箱）能走通，全程不依赖写手册的人。
2. 故意触发四类已知故障中的任意两类，手册给出的处置有效。
3. 升级演练：从 `0.9.0-beta.2` 升级到自制版，已有表与索引不需重建即可读写；需要重建的场景（旧的向量索引）有明确判定与脚本。

### P5 灰度上线（2 周观察）

**动作**：一个真实业务上线，先只读、再写、最后开向量检索。

**门禁 G5（生产就绪定义）**

1. 连续 7 天无 S1/S2（数据错误、作业不可用）；S3（性能退化）有记录并有结论。
2. 向量检索召回达到约定阈值（建议 ≥ 0.95，以 `bypass_vector_index=true` 为基线）。
3. 单表最大规模下 p95 查询延迟与建索引时长有实测数字，写进容量表。
4. 至少一次"数据变更 → REFRESH INDEX → 查询"的端到端演练在生产数据上完成。
5. 运维手册与监控看板交接给厂内值班同学，且他们独立处置过一次 S3。

## 2. 门禁总表（可判定）

| 门禁 | 判定方式 | 不通过的处置 |
|---|---|---|
| G0 | `--check-env` 输出 + 六问清单 | 换节点池/换镜像；OSS 需求改为 HDFS 或引入 MinIO |
| G1 | 烟测脚本退出码 0；pytest 子集 failed=0 | 回退到更小规模，定位是 native 还是 connector |
| G2 | 四项验证脚本化，逐项 PASS | HDFS 不通则数据放 MinIO/S3，metastore 只存元数据 |
| G3 | Hive 可见、双账号权限、双 catalog 限额 | 退回 `dir` 单租户，元数据治理延期 |
| G4 | 沙箱从零复现 + 故障演练 + 升级演练 | 补齐文档与脚本，不上线 |
| G5 | 7 天无 S1/S2 + 召回与延迟指标 | 降级为批量离线场景，向量能力单独立项 |

## 3. 版本与发布策略

- **P1–P3 用上游 `0.9.0-beta.2`**（Maven Central 已有），不自制、不改代码，目的是验证基础设施。
- **P4 换自制发行版**：把 `card/3016`（向量索引 DDL，9 个 commit）合并后打内部版本号。合并不是部署的一部分，顺序是"先合并、再发版、再验证"。
- 两份产物并存一段时间：上游版供其他业务做通用表，自制版给向量场景；等上游合并我们的能力后再收敛成一份。
- 上游 issue #605（向量索引 DDL）目前挂着未做，需在 P4 前与维护者对齐意图，避免我们的实现与上游方向冲突。

## 4. 回滚与应急

| 场景 | 处置 | 数据影响 |
|---|---|---|
| 新版本作业失败 | 回退 jar 版本（数据格式向后兼容，旧版本可读新表） | 无 |
| 向量索引召回不足 | 提高 `refine_factor`（不重建）；仍不足则重建索引 | 无 |
| 索引与数据不一致 | `REFRESH INDEX`；不行则 `DROP INDEX` + `CREATE INDEX` 重建 | 无 |
| 误 `VACUUM` 删旧版本 | 不可恢复（Lance 无回收站）；只能从备份或上游数据源重建 | **有损** |
| 误 `DROP TABLE` | 数据目录仍在，可用 `dir` 路径式读回或重新注册 | 可恢复 |
| 缓存 OOM | 降 `LANCE_INDEX_CACHE_SIZE` 重启 | 无 |

## 5. 时间线

| 周 | 内容 | 里程碑 |
|---|---|---|
| W1 | P0 + P1 | G0/G1：单机链路可信 |
| W2 | P2 | G2：真实存储与安全模型可信 |
| W3 | P3 + P4 启动 | G3：元数据治理可用 |
| W4 | P4 收尾 | G4：运维可交接 |
| W5–W6 | P5 灰度 | G5：生产就绪 |

合计约 6 周，其中 P2 的不确定性最大（Kerberos 与 HDFS 写入语义）。

## 6. 协作分工

**厂内需要提供**：环境与账号（P0）、HDFS/OSS 现状与 Kerberos 细则（P2）、metastore 与权限模型（P3）、值班与监控接入（P4/P5）、一个愿意做首批的业务方（P5）。

**我们负责**：烟测与验证脚本、缓存与分发方案、`hive3` 接入配置、自制发行版构建与发布、运维手册与故障演练脚本、向量能力边界说明。

## 7. 附：烟测脚本

`scripts/smoke/dir_namespace_smoke.py`，两种用法：

```bash
# 环境核查（P0）
python3 scripts/smoke/dir_namespace_smoke.py --check-env

# dir 命名空间烟测（P1/P2/P3 复用，只换 --root 与 --jars）
python3 scripts/smoke/dir_namespace_smoke.py \
    --root /tmp/lance-smoke --jars /path/to/lance-spark-bundle.jar
```

脚本输出逐项 PASS/FAIL/SKIP 与一行汇总，退出码非 0 表示有 FAIL。上游 `0.9.0-beta.2`（没有 `ivf_rq`）下向量相关项会自动 SKIP，因此同一脚本可贯穿 P1–P4。

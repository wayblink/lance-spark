# P0 环境事实报告（待回填）

> 用途：`#3029` 的交付物。把厂内环境的事实钉下来，G0 门禁逐项判定后，才允许进 P1。
> 配套脚本：`scripts/smoke/collect_env.sh`；配套分析：`docs/design/deployment-plan.md`、`docs/design/deployment-roadmap.md`。

## 0. 怎么用

1. 在 **driver 所在节点**跑一次：

   ```bash
   ./scripts/smoke/collect_env.sh \
       --jar /path/to/lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar \
       --root hdfs://namenode:8020/lance-smoke \
       --metastore metastore-host:9083 \
       --nexus http://nexus.internal/repository/maven-public/ \
       --spark-home /opt/spark
   ```

2. 在 **一个 executor 所在节点**跑同一条命令，只把 `--root` 换成该节点上可写的数据盘（比如 `/data/lance-smoke`）——用来证明 executor 侧也能落地与访问。
3. 两份输出分别粘到下面 §1、§2，再回答 §3 的六个问题，最后在 §4 逐项勾选。

脚本只读不写；探测失败会打 `SKIP` 而不是中断。

## 1. driver 节点报告

```text
（粘贴 collect_env.sh 输出）
```

## 2. executor 节点报告

```text
（粘贴 collect_env.sh 输出）
```

## 3. 六问答案

| # | 问题 | 答案 | 影响 |
|---|---|---|---|
| 1 | Spark 版本 / Scala 版本 / JDK 版本 | | 决定选哪个 bundle 构件（3.4/3.5/4.0/4.1/4.2 × 2.12/2.13）；Spark 4.x 要求 JDK ≥ 17 |
| 2 | 存储：HDFS 版本、是否启 Kerberos、块大小；是否有 MinIO/S3 可用 | | Kerberos 决定 P2 的最大风险；**OSS 不被 Lance 支持**，若只有 OSS 必须改 HDFS 或引入 MinIO |
| 3 | 是否有可用的 Hive metastore（thrift 地址、是否 Kerberos 化） | | 决定 P3 能否做；没有则长期停在 `dir` 单租户 |
| 4 | 节点能否访问内网 Nexus / 外网；能否从 HDFS 拉 jar | | 决定分发方式：预置本地 / HDFS / Nexus |
| 5 | executor 容器内存规格与堆外限额 | | 决定缓存三变量（索引/元数据/allocator）的取值 |
| 6 | 目标场景与规模：向量检索 / 全文检索 / 通用表；行数、维度、并发查询量 | | 决定是否需要 P4 的向量能力，以及容量表的口径 |

## 4. G0 门禁判定

| 门禁项 | 判定方式 | 结果 | 结论 |
|---|---|---|---|
| glibc ≥ 2.27 | `collect_env.sh` 的 glibc 行 | | ⬜ 通过 / ⬜ 不通过（需换节点池或镜像） |
| Spark ∈ {3.4,3.5,4.0,4.1,4.2} 且 Scala 匹配 | 报告 §Spark 节 | | ⬜ 通过 / ⬜ 不通过 |
| Spark 4.x ⇒ JDK ≥ 17 | 报告 §Java 节 | | ⬜ 通过 / ⬜ 不适用 |
| `dir` 根目录 driver/executor 双向读写 | 两份报告的 §Storage root | | ⬜ 通过 / ⬜ 不通过 |
| jar 分发路径确定并实测拉取成功 | 报告 §Bundle jar（两个节点都要 READABLE） | | ⬜ 通过 / ⬜ 不通过 |
| 缓存基线可算（≤ 容器内存 1/4） | 报告 §Memory + §Lance settings | | ⬜ 通过 / ⬜ 不通过 |

**G0 结论**：⬜ 通过，进 P1 ／ ⬜ 不通过，阻塞项：______

## 5. 回填清单（G0 通过后要改的地方）

- `docs/design/deployment-roadmap.md` §5 时间线：按真实 Spark 版本与存储调整 W1–W6。
- `docs/design/deployment-plan.md` §4 产物分发：落定为三选一中的哪一种，并写下实际路径。
- `docs/design/deployment-plan.md` §5 内存基线：按容器规格把三个变量写成具体数字。
- 建卡时把 P2 的存储路径、P3 的 metastore 地址写进对应卡片 body，避免执行时再问。

## 附：与上游事实对照（供核对，不需要重测）

| 项 | 已知 |
|---|---|
| native 库系统依赖 | 只要 libc/libm/libgcc_s/librt/libpthread/libdl；强符号需 GLIBC_2.27，`statx@2.28` 为弱符号 |
| bundle 体积 | 303 MB（linux-x86 179 MB + linux-arm 155 MB + darwin 148 MB）；裁单平台约 120 MB |
| 缓存默认值 | 索引 6 GB、元数据 1 GB、Arrow allocator 无上限 |
| 命名空间实现 | `dir` 在 core；`hive3`/`glue` 是独立 artifact（Central 最新 0.4.2） |
| 不支持 | 阿里云 OSS；路径模式不支持 `VECTOR_SEARCH` 与 `ivf_rq` DDL |

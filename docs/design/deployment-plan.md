# lance-spark 厂内部署规划（dir 命名空间起步）

> 状态：草案 · 2026-11-10 · 内部文档，不随 mkdocs 站点发布
>
> 适用：把 `lance-spark` 接入厂内 Spark 集群，先跑通「dir 命名空间 + 现有存储」，暂不做多引擎共享。

## 1. 结论

能部署。Lance 不是 Hadoop 原生格式，但 `hdfs://` 根目录是官方支持的（`docs/src/config.md` 有 `hive3` + `hdfs://namenode:8020/lance` 的完整示例），所以厂内集群可用，前提是先做一次环境核查。

真正会翻车的不是架构，是三个具体数字：**bundle jar 303 MB**（要分发到每个 executor）、**默认索引缓存 6 GB + 元数据缓存 1 GB**（每个 catalog 一份，多 catalog 相乘）、**native 库要求 glibc ≥ 2.27**（CentOS 7 的 2.17 直接加载失败）。

## 2. 已核实的事实

> **2026-11-11 更正**：初稿依据 `docs/src/config.md` 的 `hdfs://` 示例判断 HDFS 可用，实测被否——上游文档与实现不一致。厂内可用存储是内网 S3 兼容端点 `http://oss.i.shaipower.com`（桶 `shidapeng`），已跑通 10/10 烟测。

| 项 | 事实 | 依据 |
|---|---|---|
| 依赖 | 建立在 `lance-core`（Rust，JNI）之上；bundle 里 179 MB 是 linux-x86-64 的 `liblance_jni.so` | `pom.xml` 的 `lance.version=12.0.0`；解包 `nativelib/` |
| 已发布版本 | Maven Central 最新 `0.9.0-beta.2`（即本仓 pom 版本）；`ivf_rq` **不在其中** | `maven-metadata.xml` |
| 版本矩阵 | Spark 3.4/3.5/4.0/4.1/4.2；Scala 2.12 或 2.13（4.x 仅 2.13）；Java 11 起，17 推荐，Spark 4.x 需 17 | `docs/src/install.md` |
| 支持的操作系统 | Linux x86_64 / ARM64、macOS x86_64 / ARM64；Windows 未完成 | 同上 |
| native 系统依赖 | 只要 libc/libm/libgcc_s/librt/libpthread/libdl；不依赖 libstdc++、不依赖 openssl。**强符号需要 GLIBC_2.27**（`logf`/`log2f`/`expf`），`statx@GLIBC_2.28` 是弱符号 | `objdump -T nativelib/linux-x86-64/liblance_jni.so` |
| 命名空间实现 | `dir` 在 core 内；`hive3`、`glue` 是独立 artifact（`lance-namespace-hive3:0.4.2`），bundle 未打包 | bundle pom 的 `includeArtifactIds`；Maven Central 目录 |
| 存储后端 | `lance-core 12.0.0` 支持的 scheme：`file`、`s3`、`oss`、`cos`、`tos`、`gs`、`az`、`abfss`、`goosefs`、`hf`、`memory`。**`hdfs` 取决于构建**：Central 发布的 bundle 不含 hdfs provider（实测报 `No object store provider found for scheme: 'hdfs'`），而公司镜像 `sparkann-e2e:20261022b` 的 bundle 含（见 `iceberg-tools/vector-benchmark/README.md`） | `shai` 实测 + 该 README |
| 缓存默认值 | `LANCE_INDEX_CACHE_SIZE=6GB`、`LANCE_METADATA_CACHE_SIZE=1GB`、`LANCE_ALLOCATOR_SIZE=Long.MAX_VALUE` | `docs/src/config.md` |
| 分布式搜索前提 | executor 需直连存储；`executor_credential_refresh` 控制 executor 是否重建 namespace 客户端刷新凭证 | `docs/src/config.md` |

## 3. 命名空间：四档，只有一档要部署服务

| 方式 | 需部署什么 | SQL | 向量 DDL（`ivf_rq`） | 定位 |
|---|---|---|---|---|
| 路径模式 `format("lance").load(path)` | 无 | ❌ | ❌ | 临时脚本 |
| `dir` | 一个目录（HDFS 路径） | ✅ | ✅ | **起步** |
| `hive3` | 现有 Hive metastore + 一个额外 jar | ✅ | ✅ | 终态 |
| `rest` | 自建 `lance-namespace-springboot-server` | ✅ | ✅ | 仅跨语言引擎共享时需要 |

Lance 的表状态是自描述的（表目录自带 manifest 与版本文件），so catalog 只做「名字 → 目录」映射与发现；它不存表结构。这也是 `dir` 能"只是一个目录"的原因。

`VECTOR_SEARCH` 与 `CREATE INDEX ... USING ivf_rq` 都要求 catalog 表，路径模式覆盖不到，所以向量场景的最小形态是 `dir`。

## 4. 产物分发

bundle 含三个平台的 native，可裁成单平台（只留 `nativelib/linux-x86-64/`）把体积压到约 120 MB。分发按稳定性排序：

1. **预置到所有节点本地路径**（最稳，成本是运维）：`spark.jars=file:///opt/lance/lance-spark-bundle.jar`。
2. **放 HDFS 固定路径**：`spark.jars=hdfs:///apps/lance/lance-spark-bundle-<ver>-linux-x64.jar`。
3. **内部 Nexus**：供 CI 与构建解析；不建议运行时用 `--packages` 让每个节点各自下载 300 MB。

## 5. 内存基线（必须显式配，否则在 YARN 上被容器杀）

按 executor 容器内存的 1/4 给缓存，且三者之和不超过堆外可用内存：

```
spark.executorEnv.LANCE_INDEX_CACHE_SIZE=2147483648     # 2g
spark.executorEnv.LANCE_METADATA_CACHE_SIZE=536870912   # 512m
spark.executorEnv.LANCE_ALLOCATOR_SIZE=2147483648       # 2g
```

多 catalog 时上述缓存按 catalog 数量相乘，多租户场景建议一个租户一个 catalog 并单独限额。

## 6. 分阶段计划

| 阶段 | 内容 | 验收 | 预估 |
|---|---|---|---|
| **P0** 环境核查 | 见 §7 六问；用 `scripts/smoke/dir_namespace_smoke.py` 的 `--check-env` 采集 | 拿到可回传的环境报告 | 0.5 天 |
| **P1** 单机烟测 | 本地盘 + `dir`，跑通建表/写入/DELETE/建索引/向量检索/REFRESH/DROP | 冒烟脚本全绿；集成测试子集在目标 Spark 版本上绿 | 1 天 |
| **P2** HDFS + Kerberos | `hdfs://` 根；验证写新文件并提交事务、长作业跨票据续期、并发写 | 10 万行级读写 + 并发两个 job 不冲突；1 小时长作业不失败 | 2–3 天（风险最高） |
| **P3** `hive3` 接入 | 加 hive3 jar、配 metastore、把 P2 的目录挂到 metastore 下 | 表在 Hive 侧可见；跨会话可读；目录不用搬 | 2–3 天 |
| **P4** 自制发行版 | 合并 `ivf_rq` 分支后打内部版本号（如 `0.9.0-beta.2-lanceindex.1`） | 向量索引在 `dir`/`hive3` 下都可用；文档与限制逐条对齐 | 1 周 |

顺序不能倒：P2 的 Kerberos 风险不要和我们新加的 DDL 搅在一起。

## 7. P0 需要环境方回答的六件事

1. Spark 版本与 Scala（大概率 3.5 + 2.12）、JDK 版本。
2. 存储：HDFS 版本、是否开 Kerberos、块大小、是否有 S3/MinIO 可用（**OSS 不被支持**）。
3. 命名空间：是否有可用的 Hive metastore（thrift 地址）。
4. 网络：节点能否访问内网 Nexus / 外网；job 能否 `spark.jars` 从 HDFS 拉包。
5. executor 容器内存规格与堆外限额。
6. 目标场景与数据规模：向量检索 / 全文检索 / 通用表；行数级、维度、并发查询量。

## 8. 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| glibc < 2.27（CentOS 7） | native 库加载失败，全部功能不可用 | P0 就查 `ldd --version`；不行则换镜像或换节点池 |
| Kerberos 下写入/提交事务不通 | HDFS 方案不成立 | P2 第一项验证；备选是数据放 MinIO/S3，metastore 只存元数据 |
| 默认缓存 6GB+1GB | 容器被 YARN 杀，表现为随机 fetch failure | P1 起显式配小，写进部署模板 |
| 303 MB jar 分发 | 启动慢、节点级下载失败 | 裁平台 + 预置/Nexus/HDFS |
| `0.9.0-beta.2` 属 beta | 行为可能随上游变化 | 锁版本 + 内部镜像 |
| 向量能力边界 | 用户以为能合段、能多分区 | 已写入用户文档：`num_partitions=1`、`OPTIMIZE INDEX` 被拒、1bit 需 `refine_factor≥30` |
| OSS 不被支持 | 若厂内对象存储是 OSS，只能走 HDFS | P0 确认 |

## 9. 附：dir 命名空间最小配置

```python
spark = (SparkSession.builder
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
    .config("spark.sql.catalog.lance.impl", "dir")
    .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
    .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
    .config("spark.jars", "hdfs:///apps/lance/lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar")
    .getOrCreate())
```

仓储 `scripts/smoke/dir_namespace_smoke.py` 用的就是这套配置，`--root` 换成任何 `dir` 根即可复用。

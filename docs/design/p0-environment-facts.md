# P0 环境事实报告（shai 实测，含 HDFS 否决结论）

> 交付物 `#3029`。实测 2026-11-11，环境 `shai`（`platform.shaipower.com`，k8s dev pod）。
> 手段：`scripts/smoke/collect_env.sh` + `scripts/smoke/dir_namespace_smoke.py` + 手工核对 Hadoop/Hive 配置。
> 所有测试数据已清理（S3 前缀对象数为 0、HDFS 临时目录已删、本地测试目录已删）。

## 0. 结论（三条，其中一条推翻了原计划）

1. **HDFS 不可用**——不是配置问题，是 `lance-core 12.0.0` 的对象存储后端里没有 `hdfs` scheme。实测报错原文：

   ```
   No object store provider found for scheme: 'hdfs'
   Valid schemes: file+uring, s3, file, cos, s3+ddb, gs, tos, goosefs,
                  az, hf, shared-memory, memory, file-object-store, oss, abfss
   ```

   `docs/src/config.md` 里那些 `hdfs://namenode:8020/lance` 的示例**在 Central 发布的这个构建上跑不通**。但注意：HDFS 是否可用取决于 **bundle 怎么编**——`iceberg-tools/vector-benchmark/README.md` 明确记录，公司镜像 `sparkann-e2e:20261022b` 里的 bundle「native library carries the HDFS object store provider」，而「the bundle in the company base image does not」。所以准确表述是：**发布的 0.9.0-beta.2 不含 hdfs provider；要 HDFS 必须自建带该 feature 的 bundle**。当前方案先用 S3，不依赖自建。

2. **内网 S3 兼容存储可用，并且跑通了全链路**。`~/.aws` 里配置了 endpoint `http://oss.i.shaipower.com`（profile `shai`，另有 `basemind`），桶 `shidapeng` 可写。用 `dir` 命名空间 + `s3://shidapeng/...` 跑烟测：**10 passed, 0 failed**。

3. **没有 Kerberos**，glibc/JDK/Spark 版本全部满足要求，Hive metastore 可达。所以原计划里"最高风险是 Kerberos"这条不再成立，风险转移到"对象存储的配额、权限与跨可用区延迟"。

## 1. 主机与运行时（driver 节点 wanganyang）

| 项 | 值 |
|---|---|
| OS / 内核 | Ubuntu 22.04 LTS / `5.10.25-nvidia-gpu` x86_64 |
| 运行形态 | k8s pod（cgroup v1，`kubepods/pod957486dd…`） |
| glibc | **2.35**（≥ 2.27 ✓） |
| Java | OpenJDK **11.0.29**（`/usr/lib/jvm/java-11-openjdk-amd64`；`JAVA_HOME` 未导出，`hdfs`/`hadoop` CLI 需手动指定） |
| Spark | **3.5.8**（`/opt/spark`，hadoop3 发行版） |
| Scala | **2.12.18** |
| Python | 3.10.12；pip 里另有 `pyspark 3.5.0`，跑 Spark 3.5.8 需 `PYTHONPATH=/opt/spark/python` |
| 容器内存 | cgroup 上限 **32 GiB**（pod 内 `free` 显示 available 12 GiB） |
| ulimit -n | 524288 |
| 磁盘 | `/` 100G，剩 **19G**（真实数据必须落对象存储） |
| Lance 环境变量 | **均未设置** → 索引缓存 6 GB、元数据缓存 1 GB、allocator 无上限（必须按 §5 改） |

## 2. 存储与元数据

| 项 | 值 |
|---|---|
| **对象存储（可用）** | S3 兼容：`http://oss.i.shaipower.com`（另有 `http://oss.i.basemind.com`），桶 `shidapeng` 可读写；`~/.aws` 已含 `shai` 与 `basemind` 两组凭据（`addressing_style` 已配） |
| **HDFS（不可用）** | Hadoop 3.3.1 存在、`hdfs dfs -ls /` 正常（77 项，含 Alluxio 痕迹），但 **Lance 不支持 `hdfs://`**；实测见 §6 |
| 认证 | **simple**（`core-site.xml` 未设 `hadoop.security.authentication`，节点无 `kinit`） |
| Hive metastore | Hive 3.1.3，`thrift://10.130.17.34:9083`，TCP 可达（P3 可做，但表数据只能落对象存储） |
| 内网 Nexus | ❌ `http://nexus.internal` 不可达（HTTP 000） |
| Maven Central | ✅ 可达，但下载被限速（303 MB 耗时数分钟仍未完成）；**改用 scp 上传 ~2.9 MB/s，13.8 s 完成** |
| Lance 在 S3 上的落盘形态 | `<prefix>/__manifest/_versions/*.manifest`、`__manifest/_transactions/*.txn`、`__manifest/data/*.lance`（实测 ls 得到） |

## 3. 六问答案

| # | 问题 | 答案 |
|---|---|---|
| 1 | Spark / Scala / JDK | Spark 3.5.8、Scala 2.12.18、JDK 11.0.29 → `lance-spark-bundle-3.5_2.12` |
| 2 | 存储与认证 | **S3 兼容对象存储**（`http://oss.i.shaipower.com`，桶 `shidapeng`），无 Kerberos；**HDFS 不被 Lance 支持**，原方案需改 |
| 3 | Hive metastore | 有：`thrift://10.130.17.34:9083`（Hive 3.1.3） |
| 4 | 网络与分发 | Central 可达但限速、内网 Nexus 不可达 → 分发走 **scp 预置 / 对象存储固定前缀**；不用 `--packages` |
| 5 | executor 内存 | dev pod 32 GiB；集群 executor 规格待确认 |
| 6 | 场景与规模 | **待你确认**：行数、维度、并发查询量 |

## 4. G0 门禁判定

| 门禁项 | 判定方式 | 结果 | 结论 |
|---|---|---|---|
| glibc ≥ 2.27 | `collect_env.sh` | 2.35 | ✅ |
| Spark ∈ 支持矩阵且 Scala 匹配 | `spark-submit --version` | 3.5.8 / 2.12.18 | ✅ |
| Spark 4.x ⇒ JDK ≥ 17 | `java -version` | 3.5.8 + JDK 11 | ✅ 不适用 |
| `dir` 根可读写 | 烟测（本地盘 / S3） | 两者均 10/10 | ✅（**存储选对象存储，不选 HDFS**） |
| jar 分发路径实测 | scp 上传 + sha256 校验 | `2935d9cc…` 两端一致 | ✅ |
| 缓存基线可算 | cgroup 32 GiB | §5 | ✅ |

**G0 结论：通过**（唯一待补：第 6 问的场景与规模，影响 P4 容量表，不阻塞 P1/P2）。

## 5. 内存基线（按 32 GiB 容器）

```
spark.executorEnv.LANCE_INDEX_CACHE_SIZE=4294967296      # 4g
spark.executorEnv.LANCE_METADATA_CACHE_SIZE=1073741824    # 1g
spark.executorEnv.LANCE_ALLOCATOR_SIZE=2147483648         # 2g
```

合计 7 GiB ≈ 容器的 22%，给堆与堆外留足余量。

## 6. 烟测结果（三轮，同一份 jar）

jar：`lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar`，sha256 `2935d9cc886f9b8b42940ea44edd2b4fd951203710d0324a703a39861daf9fb5`（本地构建，含 `ivf_rq`）。

| # | 根目录 | 结果 | 说明 |
|---|---|---|---|
| 1 | 本地盘 `/home/wanganyang/lance-smoke` | **10 passed, 0 failed** | 建表→写 64 行→计数→DELETE→`CREATE INDEX ... USING ivf_rq`（2 fragments）→`SHOW INDEXES`→`VECTOR_SEARCH`（最近邻 id=0）→tag 读快照→`REFRESH INDEX`→DROP |
| 2 | `hdfs://stepcluster/tmp/lance-smoke-wy` | **FAIL（决定性）** | `No object store provider found for scheme: 'hdfs'`，见 §0 原文 |
| 3 | `s3://shidapeng/lance-smoke-wy`（endpoint `oss.i.shaipower.com`） | **10 passed, 0 failed** | 与第 1 轮同样的 10 项全绿 |

## 7. 对原计划的影响（已回填 plan / roadmap）

- **P2 重写**：从「HDFS + Kerberos」改为「对象存储接入（S3/OSS）+ 写入/事务/长作业/压实四项验证」。Kerberos 风险消失；新增风险是对象存储的配额、限流与跨区延迟。
- **P3 保留**：metastore 现成（`thrift://10.130.17.34:9083`），只差 `lance-namespace-hive3` jar 与配置；但表数据只能落对象存储，`dir` 与 `hive3` 两种入口都要指向同一个 S3 前缀。
- **文档需修正**：`docs/src/config.md` 里 `hdfs://` 的示例在本仓构建上不成立（上游文档与实现不一致），我们自己的文档里要写明"存储只支持对象存储/本地"。
- **分发定稿**：内部 Nexus 不可用 → jar 用 scp 预置到节点或放对象存储固定前缀，不用 `--packages`。
- **环境怪癖**：pod 内 `/tmp/inspect.py` 会遮蔽标准库（脚本放 `/tmp` 时 `sys.path[0]=/tmp` 直接崩）；烟测脚本因此放在 `~/lance-tools/`。

## 8. 现场保留物（我创建的，未删）

| 路径 | 内容 | 为什么保留 |
|---|---|---|
| `~/lance-jars/lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar` | 303 MB，sha256 `2935d9cc…` | 复跑免重复上传 |
| `~/lance-tools/dir_namespace_smoke.py` | 烟测脚本副本 | 复跑 |

已删除：`~/lance-smoke`（本地测试数据）、`s3://shidapeng/lance-smoke-wy/`（前缀对象数已确认为 0）、`/tmp/lance-smoke-wy`（HDFS 临时目录）、`/tmp/probe.jar`、`/tmp/dir_namespace_smoke.py`。

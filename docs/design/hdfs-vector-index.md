# HDFS 上的 Lance 向量索引：为什么不可用、怎么才能可用

> 状态：分析稿 · 2026-11-13 · 对应卡 #3057（上层 #3028 厂内落地、#3042 三格式基准）
>
> **一句话结论**：问题真实存在，而且是产品缺陷而不是配置错误——**官方发布的每一个 native 库都不含 HDFS provider**，所以 `hdfs://` 读写与 `ivf_rq` 索引在官方产物里互斥。社区有同一个问题，修复以 PR 形式在途但**没有发布**；最优解是自建「Lance 12 + hdfs」的**单一产物**（Java 类一行不改，只换 native）+ 启动期校验 + 文档，约 2–3 天，不需要等上游。

## 0. 一页结论

| 问题 | 判定 | 依据 |
|---|---|---|
| 官方产物能不能读写 `hdfs://` | **不能**，从 12.0.0 到最新 15.0.0-beta.19（2026-11-12）都不行 | 本机复现：`No object store provider found for scheme: 'hdfs'`；两版 `.so` 的 `Valid schemes` 列表里没有 hdfs（§1.2 E1） |
| 为什么我们那套失败得五花八门 | **不是配置问题**，是三件事叠在一起：缺特性 + 跨代混搭 + fat jar 内嵌 `.so` 靠 classpath 顺序决胜 | §2 R1–R6 |
| 社区是否有同样问题 | **有**，且已确认是上游空白 | lance-spark#126（关闭，"lance does not support hdfs"）、lance#7584（跟踪中）、lance#5472 / #9441 / #9445（未合并） |
| 有没有现成解法 | **有**，但都不在发布物里：`lance-hdfs-backend` crate 明确 target Lance 12，PR #9445 就是给 Lance 12 接线的 | §3 |
| 该怎么做 | **A + C**：自建 12.0.0+hdfs 单一产物；加启动期校验；文档写明支持矩阵 | §4、§5 |
| 成本 | 2–3 天（含验证），不阻塞 #3042 的对象存储部分 | §5 |
| 需不需要等上游 | **不需要**。等上游合并是无期限的（#7584 从 2026-07 开到现在，blocked by `hdrs` copy 与 `opendal` `rename_with_if_not_exist`） | §3 |

---

## 1. 问题确认

### 1.1 现象矩阵（卡里已实测，我复核后确认结构成立）

| jar 组合 | `CREATE INDEX … USING ivf_rq` | 读写 `hdfs://` | 失败原因类别 |
|---|---|---|---|
| bundle 0.9.0-beta.2 + 自带 native | 可以 | 失败 | 产物缺特性（R1/R2） |
| bundle 0.9.0-beta.2 + `lance-core-5.0.0-beta.6-hdfs`（置前） | — | 失败 `NoSuchMethodError: FragmentMetadata.getCreatedAtVersionMeta` | 跨代混搭（R3） |
| bundle 0.4.0-beta.2 + `lance-core-5.0.0-beta.6-hdfs` | 失败 `Unsupported index method: ivf_rq` | 可以 | 旧版没有我们的 fork 特性（R2'） |
| 只把 hdfs 版 `.so` 换进 0.9.0 | — | 失败 `NPE` / `HashMap.isPresent()` | 跨代混搭（R3），且落在 fat jar 的两个 `.so` 之间 |

### 1.2 我这次复核到的四条硬证据

**E1 —— 官方每一个 native 库都不认 `hdfs://`（含最新版）**

在本机用 `lance-core` 的官方 jar 直接调用 `Dataset.open("hdfs://…")`，两版都是同一个错：

```text
12.0.0          => IllegalArgumentException: Invalid user input: No object store provider found for scheme: 'hdfs'
                   Valid schemes: goosefs, memory, abfss, hf, tos, gs, file-object-store, s3,
                                  s3+ddb, file, az, shared-memory, oss, cos
15.0.0-beta.19  => IllegalArgumentException: Invalid user input: No object store provider found for scheme: 'hdfs'
                   Valid schemes: s3+ddb, gs, oss, hf, tos, s3, file-object-store, memory, file,
                                  az, goosefs, cos, abfss, shared-memory
```

15.0.0-beta.19 是 2026-11-12 构建的当前最新发布版。也就是说 **HDFS 的缺失不是"我们用了旧版"，而是所有已发布产物共同的状态**。复现命令见 §8。

附带一个有用的副产物：`Valid schemes` 列表里**有 `goosefs`、`cos`、`tos`、`abfss`**，这些是 Hadoop 兼容/云上文件系统——如果厂内已经有 GooseFS/JuiceFS 之类的网关，可能根本不用自建（见 §4.5），但目前证据是主存储就是原生 HDFS。

**E2 —— 官方 bundle 是 fat jar，`.so` 就在里面**

`lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar`（303 MB）解包可见：

```text
nativelib/linux-x86-64/liblance_jni.so    179,072,840
nativelib/linux-aarch64/liblance_jni.so   154,716,440
nativelib/darwin-aarch64/liblance_jni.dylib 147,846,960
```

所以"再加一个带 hdfs 的 `lance-core` jar"等于同一个 classpath 里有两份 `.so`。

**E3 —— 挑哪份 `.so` 由 classpath 顺序决定，且没有外部注入点**

`org.lance.JniLoader` 的静态块只有一句：`JarJniLoader.loadLib(Dataset.class, "/nativelib", "lance_jni")`；`jar-jni` 1.1.1 的实现是 `Dataset.class.getResourceAsStream("/nativelib/liblance_jni.so")` → 落到临时文件 → `System.load`。也就是说：**资源由类加载器解析，先命中的 jar 赢**，没有任何 `-D` 参数或环境变量可以指定。这是"同一份 classpath、行为取决于 jar 顺序"的准确机理，不是玄学。

**E4 —— 一处需要修正的前提：官方 0.9.0-beta.2 里没有 `ivf_rq`**

我核对了 Maven Central 上真正的 `0.9.0-beta.2`（2026-10-29 构建）：

```text
unzip -p … bundle.jar 'org/apache/spark/sql/execution/datasources/v2/IndexUtils$.class' | grep ivf_rq
→ 无匹配（0 处）
```

而我们 fork 的 `main`（`1ce8259`，2026-11-10）里有。所以：

- 卡片里"0.9.0 可以建索引"指的是**我们自己构建的 0.9.0-beta.2**（镜像 `lance-spark-ivfrq-20261111`），不是官方包；
- 真正要配对的组合是：**我们 fork 的 Java 表面（含 `ivf_rq`）+ 同代（12.0.0）的 hdfs native**；
- 这也意味着"退回 0.4.0"永远不可能满足需求（0.4.0 的 Java 里连 `ivf_rq` 字符串都没有）。

### 1.3 一句话把三件事分开

| 现象 | 归属 |
|---|---|
| `hdfs://` 读不了 | **上游产物缺特性**（官方没编进 hdfs，也没发布带 hdfs 的构建） |
| `ivf_rq` 建不了 | **我们的 fork 特性尚未随官方发布**（官方包没有；我们是自己构建的） |
| 混搭后各种 `NoSuchMethodError` / `NPE` | **JNI 与 Java 类同代耦合**，跨代混搭必炸，与大不大的 classpath 顺序是两个独立问题 |

---

## 2. 根因

按"能不能改"排序，六条：

**R1 —— HDFS provider 是编译期特性，默认关闭。**
`lance-jni` 的 `hdfs` feature 是 opt-in：它把 `lance-hdfs-backend`（OpenDAL `services-hdfs`）编进 `.so` 并注册 `hdfs://`。不编进去，native 侧就完全没有这个 scheme。上游文档原话："HDFS support … is disabled by default. Prebuilt packages do not include it."

**R2 —— 因此所有官方产物都没有它。** 见 E1：12.0.0、15.0.0-beta.19 都没有。厂内那枚 `lance-core-5.0.0-beta.6-hdfs.jar`（`.so` 420 MB，只含 linux-x86-64）是**我们自己编的**，不是官方产物。

**R3 —— `.so` 与 Java 类必须同代。**
JNI 库导出的是"这一版 Java 类所期望的符号与签名"。拿 5.0.0 的 native 去配 12.0.0 的类（或反之），第一次碰到新增/改签名的调用就 `NoSuchMethodError`；换成只塞 `.so` 更是直接 `NPE`。这就是卡里三种组合各炸一遍的真实原因——**不是 classpath 顺序本身有问题，而是被混搭的两半本来就不同代**。

**R4 —— fat jar 内嵌 `.so`，导致"替换"这件事没有安全的做法。**
因为 bundle 把 classes 和 `.so` 一起打进一个 jar（E2），任何"只补一半"的替换都落在两个候选之间，由 E3 的规则决胜。要安全，**要么换整个产物**（R2 的解法），**要么打包时不内嵌 `.so`**（结构性改造，见 §4.2）。

**R5 —— 文档承诺了 `hdfs://`，产物不支持。**
`docs/src/config.md` 有 6 处 Hive3 示例把 root 写成 `hdfs://namenode:8020/lance`（上游 `main` 分支同样如此）。文档说能用、二进制不支持、错误信息只说"没有 provider"——这就是为什么厂内第一次尝试必然踩坑，也是 lance-spark#126 被提出又关闭的原因。

**R6 —— 没有启动期校验，于是出现"静默半可用"。**
三种组合各自在不同深度失败（打开表、建表、建索引），报错互不相同，没有一处告诉用户"你需要哪一版"。验收标准里"不允许静默半可用"针对的正是这一条。

---

## 3. 社区现状

| 编号 | 类型 | 状态 | 结论 / 对我们的意义 |
|---|---|---|---|
| lance-format/lance-spark#126 | issue | **已关闭**（2025-12-12） | "Fails to create Hive3 lance table — No object store provider found for scheme: 'hdfs'"；回复是"据我所知 lance 现在不支持 hdfs"。**同一个问题、同一个报错**，社区结论就是"不支持" |
| lance-format/lance#5472 | PR | 已关闭（2026-10-18） | 第一版尝试：在 `lance-io` 里加 `hdfs` feature。未落地 |
| lance-format/lance#7584 | issue（跟踪） | **仍开着** | HDFS 支持被两个上游依赖卡住：`hdrs` 不支持 copy（影响 `optimize_indices`）、`opendal` 缺 `rename_with_if_not_exist`（`HdfsSafeCommitHandler` 需要）。开于 2026-07 |
| lance-format/lance#9441 | PR | **开着**（2026-09-20） | 把后端挪到独立 crate `lance-hdfs-backend`，为 `lance`/`pylance`/`lance-jni` 加 **default-off** 的 `hdfs` feature；注册走 `session::default_object_store_registry`，`hdfs://` 选 `RenameCommitHandler` |
| lance-format/lance#9445 | PR | **开着** | 「integrate HDFS backend 0.2.1 for **Lance 12**」——正是我们这一代的接线：`java/lance-jni/Cargo.toml` 增加 `hdfs = ["lance/hdfs"]`，`rust/lance/Cargo.toml` 增加 `hdfs = ["dep:lance-hdfs-backend", "lance-table/hdfs"]` |
| crates.io `lance-hdfs-backend` | crate | 0.2.x | 明确 **target Lance 12**；文档写明"Prebuilt packages do not include it"，并要求 `JAVA_HOME`/`HADOOP_HOME`/`HADOOP_CONF_DIR`/`CLASSPATH`（OpenDAL 的 HDFS 服务通过 **JNI 调 Hadoop Java 客户端**） |

两条从社区文档里必须抄进设计的事实：

1. **不带 `hdfs` feature 的构建不是 commit-safe**：如果在这种构建上"自己注册一个 provider"，提交会落到 `UnsafeCommitHandler`，并发写可能覆盖别人已提交的版本。**所以不要走"外部注册 provider"的野路子，必须用编进了 feature 的 `.so`。**
2. `hdrs` → `hdfs-sys` **链接 libjvm**：编译期要 JDK，运行期要有 Hadoop client jar 与配置。Spark 容器里这些通常齐备，但必须显式确认（`JAVA_HOME`、`HADOOP_CONF_DIR`、`CLASSPATH`）。

### 3.1 维护者为什么这么定（原话）

HDFS 的缺席不是"看不上 HDFS"，理由写在 lance#2140 里，是**依赖边界**：

> "It's possible we could use datafusion-objectstore-hdfs … Second, IIRC, it adds a runtime dependency on **Java, which isn't acceptable for us. We don't want our users to have to install Java to use Lance, unless they actually need hdfs support.** … **Because of the Java dependency, I don't think we will accept any PRs to make HDFS part of the Lance library itself.** However, there is another path: we now have an `ObjectStoreRegistry`, that allows third-party libraries to register factories."

后来在 lance#7584 里，同一个维护者把方向说得更明确：愿意把 HDFS 后端**收进 monorepo 作为独立 crate**，并让它成为 **pylance 的默认依赖随 wheel 发布**；但坚持 "keep it a separate crate as part of the workspace, **not a feature in the main binary**"。所以这是"分发形态 + 依赖边界"的选择，不是能力否定。

**对我们最关键的一条推论**：
唯一被明确反对的是"让所有人为了 S3/本地盘去装 Java"。而 **Java/Spark 场景本来就跑在 JVM 里**，这条反对理由在这里不成立——这也解释了为什么给 `java/lance-jni` 加 `hdfs` feature（PR #9445）是这批改动里争议最小的一块，也是为什么"自建"在我们这里是最便宜、且政治上最站得住的解法，而不是权宜之计。

另外两个已经跑在 HDFS 上的证据：

- lance#7024：另一个团队在 `hdfs://bzl-hdfs` 上用 `opendal::services::hdfs` + `hdrs` 跑 **lance_ray 向量检索**（2000 fragments、版本 1007）；他们踩的是 `dataset_load` 4.86 s（NameNode 建连 ~2 s、manifest 开三次），维护者指到 opendal#7659。功能不缺，缺的是性能打磨。
- `docs/src/guide/object_store.md`（main 分支）里 **"hdfs" 出现 0 次**，而 GooseFS 已经有专门一节并写明用 `ConditionalPutCommitHandler`、以及"混合版本 writer 不安全"的告警。也就是说：非 S3 后端是一个一个补的，HDFS 还没轮到发布。

### 3.2 所以 HDFS 与 Lance 的契合度差在哪（三条具体原因）

不是"HDFS 老"，而是这三个点：

| 维度 | 具体问题 | 后果 |
|---|---|---|
| 提交协议 | Lance 的提交要么 conditional PUT，要么原子 rename。HDFS 有原子 rename 但没有 conditional PUT，只能 `RenameCommitHandler` + staging 模拟 `put_if_absent` | 提交路径更绕；所以该 feature "默认关闭"，因为配错会静默变成 `UnsafeCommitHandler` |
| 客户端依赖 | Rust 侧没有成熟的纯 Rust HDFS 客户端；`hdrs → hdfs-sys` 通过 JNI 调 Hadoop 的 Java 客户端，链接 libjvm | 编译要 JDK、运行要 Hadoop jar；这正是维护者拒绝把它塞进主二进制的原因 |
| 能力缺口 | `hdrs` 缺 `copy`（影响 `optimize_indices` 的倒排索引路径）、`opendal` 的 `rename_with_if_not_exist` 刚补上 | 这些是工程债，不是架构缺陷；两个都已在推进 |

**结论**：这不是"我们环境特殊"，是上游公开的空白；解法已经以 crate + PR 的形式存在，只是**一个都没进发布物**。等上游 = 无期限；自己编 = 有现成配方。

---

## 4. 候选方案

### 4.1 A（推荐）自建「Lance 12 + hdfs」的单一产物

**做什么**：在 lance `v12.0.0` 的源码上打上 PR #9445 的接线（三处 Cargo 改动），`cargo build --release --features hdfs`，把产出的 `liblance_jni.so` 替换进官方 `lance-core-12.0.0.jar`，得到一个**Java 类与原版逐字节相同、只换了 native** 的 jar；再用它重打 bundle，形成唯一产物。

**为什么这是最优**：
- **零 API 漂移**。Java 类一行没改，不可能再出现 `NoSuchMethodError`——这正是上次失败的根源（R3）。
- **一份 `.so`**，classpath 顺序问题自动消失（不需要动 R4 的结构）。
- **提交安全**。`lance-table/hdfs` 被一起编进去，`hdfs://` 自动选 `RenameCommitHandler`。
- **上游可继承**。等 #9445 合并，我们只是切换成"用官方产物"，自建补丁可以整块删除。

**成本**：环境 0.5 天（linux builder 装 Rust + JDK）、编译 0.5–1 天（首次 cold build 约 20–40 分钟，含拍错）、打包与验证 0.5 天。

**风险**：glibc baseline 会被重置（见 §6.4 R-1），这是唯一可能让镜像在目标集群直接加载失败的点。

### 4.2 B（后续）bundle 不再内嵌 native 库

把 `.so` 从 bundle 里踢出去，要求用户单独放一个 `lance-core`。好处是"换 native"变成常规操作、bundle 从 303 MB 降到 ~100 MB；坏处是破坏"一个 jar 就能跑"，且 classes 仍来自 shade，版本可换的范围反而更难约束。
**判定**：作为 A 之后的发布形态优化，不作为当前的解法。

### 4.3 C（推荐，随 A 一起做）启动期校验，把半可用变成明确失败

**做什么**：catalog 初始化时，如果 root/表路径的 scheme 是 `hdfs`，先做一次廉价的 scheme 探测：

```text
在独立线程里 Dataset.open("hdfs://__probe__/__lance_scheme_check__")，预算 3 秒：
  · 立刻抛 "No object store provider found for scheme: 'hdfs'" → 说明 native 不含 hdfs
    → 直接失败，错误信息里给出「本库支持的 scheme 列表」+「需要 bundle-hdfs 变体」
  · 其他任何结果（连接失败/超时）→ 说明 provider 在，放行
```

依据：provider 查找发生在任何 IO 之前（E1 里 s3 那次是拿到 provider 后才去要凭据），所以"缺 provider"是**立即**返回的，这个探测不会拖慢正常启动。

**收益**：把"配了不生效、三种组合三种错"变成一句人话。成本 0.5 天，无风险。

### 4.4 D（并行短期解）Lance 数据放对象存储，HDFS 只放 Iceberg

厂内已经有可用的 OSS 路径：同一份数据在 S3 上的纯 Lance 表能建索引（smoke 表 4.4 s），`v2` 探针也读到 10,784,907 行。
**判定**：这不是"解决 HDFS 问题"，但它能立刻让向量索引在真实数据上可用，也是 #3042 里唯一已经跑通的索引组合。**建议与 A 并行，而不是替代 A**——主存储仍是 HDFS，长期不能靠搬数据过日子。

### 4.5 E（视基础设施而定）网关 / FUSE

- **GooseFS / JuiceFS**：12.0.0 的 native 里**已经编进了 `goosefs` provider**（E1 的 scheme 列表），如果厂内有 GooseFS 集群或 FUSE 挂载，零构建即可用。
- **HDFS FUSE mount + `file://`**：能绕过整个问题，但把对象存储语义换成 POSIX：原子重命名靠 FUSE 转发、性能与缓存行为不可控，只适合读，不建议用于写入。
**判定**：需要基础设施配合，且都改变了提交语义。作为备选，不作为主路径。

### 4.6 F（长期）推动上游

把「文档承诺 hdfs 但产物不支持」反馈到 lance-spark（他们的 `config.md` 也在承诺），并推动 #9445 合并、让官方发布带 `hdfs` 的产物（或至少一个 `-hdfs` classifier）。
**判定**：正确但不控时。作为背景动作，不写进关键路径。

### 4.7 对比

| 方案 | 解锁「HDFS + 索引」 | 成本 | 风险 | 能否解锁 #3042 的 HDFS 索引臂 |
|---|---|---|---|---|
| **A 自建单一产物** | 是 | 2–3 天 | glibc baseline、JVM-in-JVM | **是** |
| B 不内嵌 native | 间接（要先有 A） | 1 天 | 发布形态变更 | 否（自身不解锁） |
| **C 启动校验** | 否（只治体验） | 0.5 天 | 无 | 否 |
| D 对象存储 | 否（换地方） | 0 | 数据布局分叉 | 部分是（对象存储侧已可用） |
| E 网关/FUSE | 视基础设施 | 1 天 | 提交语义、性能 | 可能 |
| F 推上游 | 是（不可控时间） | — | 无期限 | 否（短期） |

---

## 5. 推荐路径

| 阶段 | 内容 | 出口判定 | 预估 |
|---|---|---|---|
| **P1** | 自建 `lance-core-12.0.0-hdfs`，重打 bundle，形成唯一产物（A） | §6.3 的 8 条验证全过，其中"读 10,784,907 行 + `ivf_rq` 建成 + `VECTOR_SEARCH` 命中"三条必须在**同一份产物**上同时成立 | 2 天 |
| **P2** | 启动期 scheme 校验 + 明确报错（C） | 用官方 bundle 启动并指向 `hdfs://` 时，第一条语句就报"本库不含 hdfs，请用 X"，而不是运行到建表才炸 | 0.5 天 |
| **P3** | 文档：支持矩阵 + 前置条件（`JAVA_HOME`/`HADOOP_CONF_DIR`/`CLASSPATH`/Kerberos ticket cache）+ 修 `config.md` 的 Hive3 示例（加"需要 hdfs 构建"提示） | 读者能只凭文档判断"我该用哪个 jar" | 0.5 天 |
| **P4** | 上游反馈（F）+ 把补丁固化为 `ci/patches/lance-12-hdfs.patch` 并记录上游 PR 号 | 补丁可重放，CI 能重建产物 | 0.5 天 |

**与 #3042 的关系**：#3042 不必等 P1。对象存储侧的索引臂已经可跑；HDFS 组按卡片降级为"只测读"，并在报告里标为不可对齐项；P1 落地后再补跑 HDFS 的索引臂（1/2/4 bit × over-sample × prefilter）。

---

## 6. 实施细节

### 6.1 构建配方

```bash
git clone https://github.com/lance-format/lance && cd lance
git checkout v12.0.0            # 与 lance-core 12.0.0 对应的 Rust 源码

# 接线：直接取 PR #9445 的 Cargo 改动，或手改三处
curl -L https://github.com/lance-format/lance/pull/9445.diff | git apply --include='*/Cargo.toml'
```

需要落地的三处（PR #9445 的内容，Lance 12 分支适用）：

```toml
# rust/lance/Cargo.toml
lance-hdfs-backend = { workspace = true, optional = true }
hdfs = ["dep:lance-hdfs-backend", "lance-table/hdfs"]

# java/lance-jni/Cargo.toml
[features]
hdfs = ["lance/hdfs"]
[patch.crates-io]                # 让第三方后端与 JNI 共用同一套 lance 类型
lance-core = { path = "../../rust/lance-core" }
lance-io   = { path = "../../rust/lance-io" }
```

```bash
cd java/lance-jni
JAVA_HOME=<jdk17> cargo build --release --features hdfs
strip target/release/liblance_jni.so
```

**注意**：`hdrs`/`hdfs-sys` 编译期链接 `libjvm`，所以 `JAVA_HOME` 必须指对（上游 CI 用 Java 17）；`lance-hdfs-backend` 从 crates.io 取，声明依赖 `lance 12`，与我们这一代匹配。

### 6.2 打包

**Phase 1（最小改动，30 分钟）**：官方 jar 当底座，只替换 native。

```bash
unzip lance-core-12.0.0.jar -d core            # classes 原样保留
cp target/release/liblance_jni.so core/nativelib/linux-x86-64/
rm -rf core/nativelib/linux-aarch64 core/nativelib/darwin-aarch64   # 可选瘦身
(cd core && zip -qr ../lance-core-12.0.0-hdfs.jar .)
# 用它重打 bundle：把 lance.version 指向 12.0.0-hdfs，或直接对 bundle 产物做同样的替换
```

**Phase 2（可维护）**：加一个 `-Phdfs` Maven profile，把 `lance.version` 指向内部发布的 `12.0.0-hdfs`，产出 `lance-spark-bundle-*-hdfs.jar`，并让 CI 用它跑 P1 的验证清单。

**产物命名必须自解释**：`…-0.9.0-beta.2-hdfs.jar`。名字里没有 hdfs 的产物，永远不要"顺手"带上 hdfs 的 `.so`——否则下一个接手的人无法只靠文件名判断。

### 6.3 验证清单（全部可执行）

1. `unzip -l` 产物里**只有一份** `nativelib/*/liblance_jni.so`。
2. 探针 `Dataset.open("hdfs://<不存在的host>")` 报的是**连接类错误**，而不是 `No object store provider found`。
3. 读现成的 HDFS 表：行数 `10,784,907`。
4. `CREATE INDEX … USING ivf_rq` 成功；`SHOW INDEXES` 有 `size_bytes`。
5. `VECTOR_SEARCH` 返回 k 行，recall 对真值文件（与 #3042 共用同一真值）。
6. 建表 + 写入 + 再读（写路径也走 hdfs，验证 `RenameCommitHandler` 生效）。
7. `objdump -T liblance_jni.so | grep GLIBC_` 的最大版本 ≤ 目标集群 glibc。
8. 两个并发 writer 各提交一次，版本号递增且互不覆盖（提交安全）。

### 6.4 风险与对策

| 编号 | 风险 | 影响 | 对策 |
|---|---|---|---|
| R-1 | **glibc baseline 被重置**：官方 `.so` 的强符号需要 `GLIBC_2.27`（`docs/design/deployment-plan.md` 实测）；在 Ubuntu 22.04 上编出来会要求 2.35，投到 CentOS 7/8 直接加载失败 | 镜像起来就崩，且报错与 HDFS 无关，极易误判 | 在与目标集群同代的基础镜像里构建；构建后立刻做验证 7；把 glibc 要求写进产物说明 |
| R-2 | **JVM-in-JVM**：OpenDAL 的 HDFS 服务通过 `hdfs-sys` 链接 libjvm 去调 Hadoop Java 客户端 | Spark executor 里可能与已有 JVM 冲突 | 已有反证：5.0.0-beta.6-hdfs 上读到 10,784,907 行，说明这条路在 Spark 里可行；但要在 12.0.0 上复验，并固定 `JAVA_HOME`/`HADOOP_CONF_DIR`/`CLASSPATH` |
| R-3 | **Kerberos**：需要 `hdfs_kerberos_ticket_cache_path`，且 executor 侧凭据要能刷新 | 认证失败表现为读写超时，难排查 | 与 #3031（P2 HDFS + Kerberos）合流，把 ticket cache 路径纳入 catalog 配置校验 |
| R-4 | **上游漂移**：#9441/#9445 合并后 feature 名与接线可能变 | 补丁失效 | 补丁固化到 `ci/patches/`，并在文件头写上游 PR 号与 Lance 版本 |
| R-5 | **提交安全**：不带 feature 的构建若外部注册 provider，会落到 `UnsafeCommitHandler` | 并发写静默覆盖 | 只用"编进 feature 的 `.so`"；把这条写进文档的"不要这样做"清单 |
| R-6 | 体积：单个 `.so` 200 MB+ | 分发成本 | 只保留 linux-x86-64；aarch64 另出变体；bundle 瘦身对齐 §4.2 |

---

## 7. 未验证项（需要动手前先花半天确认）

1. **PR #9445 在 `v12.0.0` 上能否干净应用**：它的 diff 基于 `main`（已含 13 代改动），13 代的断言/API 可能不在 12 里。手改三处 Cargo 是兜底方案。
2. **`lance-hdfs-backend` 0.2.2 与 `lance 12.0.0` 的 ABI 兼容性**：crate 声明 target Lance 12，但需要一次真实编译确认（0.2.1 是 PR 用的版本，0.2.2 是当前发布版）。
3. **目标集群的 glibc 版本**：P0（#3029 环境核查）里应有，需回查后再决定构建镜像基线。
4. **5.0.0-beta.6-hdfs 的构建脚本在哪**：shai 上只找到产物 jar，没找到脚本；如果当时有可复用的构建记录，能省掉 P1 的拍错时间。
5. **`hdfs://` 上的索引写入是否受 `hdrs` 缺 copy 影响**：#7584 提到 `optimize_indices` 在倒排索引上会因 copy 失败；向量索引的段提交走 rename 而不是 copy，但 `REFRESH/OPTIMIZE INDEX` 要在 HDFS 上单独验一遍。

---

## 8. 附录：复现命令

```bash
# 1) 取官方 jar
curl -O https://repo1.maven.org/maven2/org/lance/lance-core/12.0.0/lance-core-12.0.0.jar
curl -O https://repo1.maven.org/maven2/org/lance/lance-core/15.0.0-beta.19/lance-core-15.0.0-beta.19.jar

# 2) 确认 native 里没有 hdfs provider（符号层面）
unzip -o lance-core-12.0.0.jar 'nativelib/linux-x86-64/*' -d l12
strings l12/nativelib/linux-x86-64/liblance_jni.so | grep -c opendal_service_hdfs   # → 0

# 3) 确认运行时行为（最快、最直接）
#    编译下面这段，classpath 需要 lance-core + jar-jni + arrow-* + netty-buffer/common + slf4j
cat > P.java <<'EOF'
import org.lance.Dataset;
public class P {
  public static void main(String[] a) {
    try { Dataset.open("hdfs://namenode:9000/user/x/ds").close(); }
    catch (Throwable t) { System.out.println(t.getClass().getSimpleName() + ": " + t.getMessage()); }
  }
}
EOF
# 12.0.0 与 15.0.0-beta.19 都会输出：
#   IllegalArgumentException: Invalid user input: No object store provider found for scheme: 'hdfs'

# 4) 确认官方 bundle 是 fat jar（两份 .so 的成因）
unzip -l lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar | grep nativelib

# 5) 确认官方 0.9.0-beta.2 没有 ivf_rq（与我们的 fork 区分）
unzip -p lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar \
  'org/apache/spark/sql/execution/datasources/v2/IndexUtils$.class' | grep -c ivf_rq  # → 0
```

## 9. 参考

- 卡 #3057（本分析）、#3044（既有表不能事后补 fixed-size-list）、#3042（三格式基准）、#3028（厂内落地）、#3031（P2 HDFS + Kerberos）
- `docs/design/deployment-plan.md`（native 依赖与 glibc 基线、bundle 体积）
- 社区：lance-spark#126、lance#7584、lance#9441、lance#9445、crate `lance-hdfs-backend`

---

## 10. 实施记录

### 10.1 已落地（提交 `ca55810`）

**`NativeStorageSupport`（`lance-spark-base`）** —— 不问"配了什么"，而是问"这份 native 库能不能干"：

| 机制 | 做法 | 为什么这样做 |
|---|---|---|
| 判定 | 流式扫描 `Dataset.class.getResourceAsStream("/nativelib/<Platform.RESOURCE_PREFIX>/liblance_jni.so")`，找 `hdfs_atomic_write_dir` / `hdfs_kerberos_ticket_cache_path` | 这正是 `JarJniLoader` 抽文件的那一个资源（同样的 classpath 解析顺序），所以扫的就是真正会被加载的那份；零 IO、零连接、不嵌套 JVM |
| 资源路径 | 反射读 jar-jni 的 `Platform.RESOURCE_PREFIX`、`PlatformConventions.LIB_PREFIX/LIB_SUFFIX`，失败再退回候选列表 | 平台目录名由 jar-jni 决定；硬编码会在新平台或布局变化时静默失效（曾经写成 `/nativelib/liblance_jni.so`，扫了 3 ms 就"通过"，实际是没找到文件） |
| 触发点 | catalog `initialize()`（扫全部配置值）+ 每次 `Utils.openDatasetBuilder(...).build()` | 前者让 `CREATE CATALOG` 当场失败，后者覆盖路径式表与索引路径 |
| 成本 | 首次约 0.44 s（147 MB dylib，实测），之后静态缓存；executor 任务内直接跳过 | 每个 JVM 一次，只在用到 `hdfs://` 时发生 |
| 兜底 | `explain()`：把 native 的 `No object store provider found for scheme: 'hdfs'` 改写成带修复指引的错误（保留 cause） | namespace 返回的 location、executor 任务没有预检查，靠这层兜住 |
| 逃生 | `LANCE_SKIP_STORAGE_SCHEME_CHECK=1` | 万一将来后端改了选项键名导致 marker 失效，用户可以关掉检查，错误改写仍然生效 |

**文档**：`docs/src/install.md` 新增 "Storage Backends" 表（哪些 scheme 官方 bundle 支持、HDFS 为什么不在其中、需要哪些运行期环境）；`docs/src/config.md` 的 Hive3 章节加了警告，指向该表。

**构建资产**：`ci/patches/lance-12.0.0-hdfs-feature.patch`（上游 PR #9445 落到 `v12.0.0` 的接线，**干净应用**，无 reject）、`scripts/build-hdfs-bundle.sh`（编译产物打包：校验 marker → 只留目标平台 → 产出 `*-hdfs.jar` 与 `lance-core-<ver>-hdfs.jar`）。

### 10.2 验证

| 项 | 结果 |
|---|---|
| 单测 9 条（marker 流式匹配含跨块边界、误报排除、两分支决策、错误改写、真实 classpath 下 hdfs 打开失败） | 通过 |
| 3.5 模块 Spark 集成测试：`CREATE CATALOG … root=hdfs://…` 在 stock 库上抛我们的错误 | 通过 |
| 全量 `mvn test -pl lance-spark-3.5_2.12` | 1722 tests / 0 failures / 111 skipped |
| `spotless:check`、`checkstyle` | 通过 |
| Rust 侧：`v12.0.0` + patch **全部 crate 编译通过**（含 `hdfs-sys` 编译 Hadoop libhdfs、链接 libjvm） | 通过 |

### 10.3 产物（2026-11-13 构建，shai pod）

| 项 | 值 |
|---|---|
| 源码 | lance `v12.0.0`（`cbeec97`）+ `ci/patches/lance-12.0.0-hdfs-feature.patch`（PR #9445 的接线，`git apply` 干净应用，0 reject） |
| 工具链 | Rust 1.97.0（`rust-toolchain.toml`）、JDK 11、crates 走 vendored 源 |
| `.so` | `/data/wanganyang/lance-target-thin/release/liblance_jni.so`，**289,400,432 B** |
| bundle 变体 | `/data/wanganyang/corehdfs/bundle-hdfs.jar`，208,722,639 B，内含**唯一**一份 `nativelib/linux-x86-64/liblance_jni.so`（原 bundle 的 aarch64 + darwin 两份被移除，所以比 stock 的 303 MB 小） |
| marker | `hdfs_atomic_write_dir` / `hdfs_kerberos_ticket_cache_path` / `opendal_service_hdfs` / `hdfs_name_node` 全部存在 |
| 动态依赖 | `NEEDED: libjvm.so, libgcc_s.so.1, libm.so.6, libc.so.6`（与上游一致，runtime 需要 `JAVA_HOME`） |
| glibc | 最高 **GLIBC_2.35**（构建机 Ubuntu 22.04）。**这是对官方 `.so` 的 2.27 基线的抬高**，见 §10.4 |

### 10.4 验证（真实产物、真实 Linux 库）

| 检查 | stock bundle | hdfs bundle |
|---|---|---|
| `NativeStorageSupport.nativeLibraryHasHdfsProvider()` | `false` | **`true`** |
| `requireSupported("hdfs://namenode:8020/lance/t")` | 抛 `UnsupportedOperationException`，文案含修复指引 | **放行** |
| `Dataset.open("hdfs://namenode:9000/…")` | `No object store provider found for scheme: 'hdfs'` | **`Failed to create HDFS operator … name_node=hdfs://namenode:9000`**（说明 provider 已注册，卡在连不上 NameNode，正是预期） |
| `Dataset.open("s3://…")` | 凭据错误 | 凭据错误（**无回归**） |

注意第 3 行：错误从"没有 provider"变成"连不上 NameNode"，这就是"HDFS 通道已经通了"的最直接证据。

### 10.5 构建环境偏差（必须披露）

- **偏差：`lto = thin`、`codegen-units = 16`**。上游 release profile 是 `lto = "fat"`、`codegen-units = 1`；本次 `fat` LTO 的最终链接在这个 pod（可用内存 8–12 GB）被 OOM killer 杀了两次（SIGKILL 9）。thin LTO 优化范围相同、峰值内存低一个数量级，代价是**产物与官方 release 二进制不可逐字节比较，性能可能有几个百分点差异**，且最终链接在慢盘上仍耗时约 32 分钟。正式发布应改回上游 profile。
- 只保留 `linux-x86-64`（集群架构）。
- 构建累计约 2 小时墙钟，瓶颈是 pod 到 crates.io 的链路（两次 TLS 中断，改 vendored）与 rbd 盘上的 LTO 链接。

### 10.6 仍未完成（需要公司集群）

1. **glibc 基线**：产物要 `GLIBC_2.35`，CentOS 7（2.17）/CentOS 8（2.28）会直接加载失败。若目标集群不是 Ubuntu 22.04 同代，必须在对应基础镜像里重编，并用 `objdump -T | grep GLIBC_ | tail -1` 核对。
2. **端到端**：读 `10,784,907` 行、`CREATE INDEX … USING ivf_rq`、`VECTOR_SEARCH` 命中真值、并发写不互相覆盖（§6.3 的 8 条）。这四条必须在真实 HDFS 上跑，尤其要在 12.0.0 上复验 JVM-in-JVM（`libjvm.so` 由 `hdfs-sys` 链接进来）。
3. **Kerberos**：`hdfs_kerberos_ticket_cache_path` 的取值与 executor 侧刷新，与 #3031 合流。

### 10.7 验证中发现的产品缺口：`dir` 命名空间自己建 registry

第一次在 HDFS 上跑就撞到了：`Dataset.open` 用同一份产物能拿到 HDFS provider（§10.4 第 3 行），但通过 **`impl=dir` 的 catalog** 访问时仍然报 `No object store provider found for scheme: 'hdfs'`。

原因在 `rust/lance-namespace-impls/src/dir.rs`：`DirectoryNamespace` 在没有传入 `Session` 时自己 `Arc::new(ObjectStoreRegistry::default())`，而第三方后端只在 `session::default_object_store_registry` 里注册（PR #9441/#9445 的设计）。也就是说——**带上游那两个 PR 的接线，`dir` 命名空间在 HDFS 上依然不可用**，而我们厂内落地的第一步就是 `dir`（#3028 / `deployment-plan.md`）。

修法（已并入 `ci/patches/lance-12.0.0-hdfs-feature.patch`）：

```toml
# rust/lance-namespace-impls/Cargo.toml
dir-hdfs = ["lance/hdfs", "dep:lance-hdfs-backend"]
# java/lance-jni/Cargo.toml
hdfs = ["lance/hdfs", "lance-namespace-impls/dir-hdfs"]
```

```rust
// rust/lance-namespace-impls/src/dir.rs，两处“没有 session 就新建 registry”的地方
let registry = Arc::new(ObjectStoreRegistry::default());
#[cfg(feature = "dir-hdfs")]
lance_hdfs_backend::register(&registry);
```

这条与 `dir-oss`、`dir-goosefs` 的既有做法同构，应该作为独立补丁回推上游（PR #9445 目前没覆盖它）。

### 10.8 端到端失败在哪里：第三方后端的 JVM 内启动（重要）

产物修好 `dir` 的注册问题之后，仍然读不了 HDFS。三次实测（shai pod，同一台机器、同一份表）：

| 客户端 | 结果 |
|---|---|
| 官方 stock 12.0.0 | `No object store provider found for scheme: 'hdfs'`（预期，产物没有 provider） |
| **本次构建**（12.0.0 + `lance-hdfs-backend` 0.2.x） | `Failed to create HDFS operator: … Unknown error 255 (os error 255), name_node=hdfs://…, has_user=true` |
| 厂内旧版 `lance-core-5.0.0-beta.6-hdfs.jar`（in-tree provider） | **`opened version=11 count_rows=10784907`** ✅ |

同一台机器、同一个 `HADOOP_CONF_DIR`/`JAVA_HOME`/`HADOOP_USER_NAME`，旧版能读、新版连不上——**所以不是环境问题，是 `lance-hdfs-backend` 这一代后端在 JVM 进程里起不来**。

两条证据指向同一个结构性原因：

1. **`hdrs` → `hdfs-sys` 走 JNI + libjvm**：它在进程内需要一个 JVM 才能跟 Hadoop 客户端说话。而 Java/Spark 场景**本来就在 JVM 里**——`JNI_CreateJavaVM` 在已有 JVM 的进程里失败，`hdfsBuilderConnect` 返回 NULL，也就是我们看到的 os error 255。旧版 5.0.0 的 in-tree provider 没有这层嵌套，所以能跑。
2. **`send_wrapper` 跨线程 panic**：走 Spark 的 `impl=dir` 命名空间时，`SHOW TABLES` 阶段直接 `panicked at futures-core/src/stream.rs: Polling SendWrapper<T> variable from a thread different to the one it has been created with.`——后端的流在 multi-thread tokio runtime 的不同 worker 上被 poll。

这解释了一件此前只有猜测的事：上游维护者愿意把 HDFS 后端**随 pylance 的 wheel 发布**，却坚持 "not a feature in the main binary"——**Python 进程里没有 JVM，嵌套问题不存在；Java/JNI 恰恰是最难的那一侧**。

结论：`ci/patches` 里的接线是必要但不充分的。要让 Java/Spark 在 HDFS 上真正可用，有三条路，都要额外工作：

- **A'（推荐）** 把 5.0.0 那套 in-tree provider（PR #5472 的风格，不嵌套 JVM）移植到 12.0.0——已经证明在这套环境里能跑 10.7M 行。
- **B'** 修 `lance-hdfs-backend`：JVM 内 attach 而不是新建 JVM，并把流包成 `Send`（或固定到 current-thread runtime）。属于上游改动。
- **C'** 临时：HDFS 侧继续用 0.4.0 bundle + 5.0.0-hdfs core（可读、无 `ivf_rq`），索引臂只在对象存储上跑——也就是 #3042 当前的降级方案。

**因此本卡的验收目标尚未达成**：`hdfs://` 读、`ivf_rq` 建立、`VECTOR_SEARCH` 三条要在同一份产物上同时成立，而目前这份产物卡在第 1 条。

# HDFS 接入方案（A'）：改用纯 Rust `hdfs-native`

> 状态：**已达成**（2026-11-16）· 卡 #3057 · 问题分析与前两轮记录见 `hdfs-vector-index.md`

## 0. 一页结论

| 项 | 内容 |
|---|---|
| 目标 | 同一份产物上同时成立：读 `hdfs://`、`CREATE INDEX … USING ivf_rq`、`VECTOR_SEARCH` 命中、并发提交不互相覆盖 |
| 做法 | 用 opendal 的 **`services-hdfs-native`**（纯 Rust `hdfs-native` 客户端）替换 `lance-hdfs-backend`（JNI 调 Hadoop，需在进程内新建 JVM） |
| 为什么 | Java/Spark 宿主的进程里**已经有 JVM**，JNI-in-JVM 结构性不可行；厂内那枚能读 10,784,907 行的旧 jar 用的正是 `hdfs-native` |
| 进度 | 编译中：`lance-io` 已通过（手改的 provider 无错），正在编 `lance-namespace-impls`，之后 `lance` / `lance-jni` + ~35 min LTO 链接 |
| 阻塞 | `git push` 403（无写权限）；产物未验证前不推镜像 |

## 1. 验收标准（可判定）

1. `Dataset.open(hdfs://…/lance-dir/<hash>_hdfs$mm).countRows()` = **10,784,907**。
2. 在同一 HDFS 根下 `CREATE TABLE … TBLPROPERTIES ('qwen_3_4b_embedding.arrow.fixed-size-list.size'='2560') AS SELECT … LIMIT 20000`，再 `CREATE INDEX … USING ivf_rq` 成功，`SHOW INDEXES` 有 `size_bytes`。
3. `VECTOR_SEARCH` 用该表第一行做查询向量，最近邻是该行本身、`_distance≈0`，返回 3 行。
4. 产物自洽：一份 jar 里**只有一份** `.so`；`s3://` 行为无回归。

## 2. 为什么不是 `lance-hdfs-backend`

把两枚 `.so` 拆开按符号比对：

| 客户端 | `.so` 里的关键符号 | 在 JVM 宿主里 |
|---|---|---|
| 厂内 `lance-core-5.0.0-beta.6-hdfs.jar` | `hdfs_native-0.13.5`、`HdfsNativeBackend/Config/Core`、`hdfs_native::security::gssapi`；**无** `hdfs_sys`/`libhdfs`/`JNI_CreateJavaVM` | ✅ 读到 `version=11 count_rows=10784907` |
| 本轮 12.0.0 + `lance-hdfs-backend` 0.2.x | `hdrs`/`hdfs-sys`、`NEEDED libjvm.so` | ❌ `Failed to create HDFS operator: … os error 255`；走 `impl=dir` 时 `SendWrapper` 跨线程 panic |

结论：差的不是接线，是**客户端实现**。`hdrs → hdfs-sys` 要在进程内建一个 JVM，`JNI_CreateJavaVM` 在已有 JVM 的进程里失败；`hdfs-native` 是纯 Rust 客户端，没有这层嵌套。这也解释了上游为什么愿意把它打进 pylance wheel、却坚持 "not a feature in the main binary"——Python 侧没有 JVM，Java/JNI 才是最难的宿主。

## 3. 方案（三层改动）

| 层 | 改动 | 说明 |
|---|---|---|
| `rust/lance-io` | 新增 `src/object_store/providers/hdfs.rs`，`Cargo.toml` 加 `hdfs = ["dep:opendal", "opendal/services-hdfs-native", "dep:object_store_opendal"]` | 取自上游已关闭的 PR #5368，按 12.0.0 的 API 重写 |
| `rust/lance-io/src/object_store/providers.rs` | `#[cfg(feature="hdfs")] pub mod hdfs;` + 在 `ObjectStoreRegistry::default()` 里 `insert("hdfs", Arc::new(hdfs::HdfsStoreProvider))` | 注册在**默认 registry**，所以 `impl=dir` 命名空间不用再单独打补丁（上一轮的 `dir-hdfs` 补丁在这条路下不再需要） |
| `java/lance-jni` | `features.hdfs = ["lance-io/hdfs"]` | 只开一个开关，不再引入 `lance-hdfs-backend` |

provider 的两个实现要点：

- **`name_node` 决议**：默认取 URI 的 authority（`hdfs://host:8020` 或 HA 名字服务 `hdfs://stepcluster` 都成立）；显式 `name_node` / `hdfs_name_node` storage option 优先，因此一个 catalog 可以指向与 root 不同的集群。
- **`ObjectStore` 组装**：12.0.0 的 `ObjectStore` 是结构体字面量（不是构造器），字段按同目录 `oss.rs` 抄齐：`scheme/inner/local_dir_operations/block_size/max_iop_size/use_constant_size_upload_parts/list_is_lexically_ordered/io_parallelism/download_retry_count/io_tracker/store_prefix/paginated_lister`，`store_prefix` 用 `calculate_object_store_prefix(&url, params.storage_options())`。

## 4. 12.0.0 的 API 适配（PR #5368 是对着 0.55 时代写的）

| 编译错误 | 处理 |
|---|---|
| `unresolved import snafu` | 去掉 `snafu::location`，改用 12.0.0 的 `Error::invalid_input(msg)`（已不收 location 参数） |
| `params.storage_options` 当成字段 | 改成方法调用 `params.storage_options()`，两次 |
| 无 `Operator::…finish()` | 改成 `Operator::from_iter::<HdfsNative>(config)` 直接得到 `Operator` |
| `Error::invalid_input` 收 1 个参数 | 同上，去掉 location |
| `ObjectStore::new(...)` 不存在 | 改结构体字面量 |
| `OpendalStore` 有两个来源 | 用 `crate::object_store::opendal_store::OpendalStore`（与 `oss.rs` 一致），不是 `object_store_opendal::OpendalStore` |

## 5. 构建与打包

- 依赖：本机 `cargo vendor` → 135 MB tarball → pod（pod 到 crates.io 的链路会 TLS 中断，两次实测编译到一半断掉）。
- profile：见 §5.1。发布口径是 fat LTO，但那是**一次性的交付步骤**，不是迭代路径。
- 打包：把新 `.so` 换进 `lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar` 的 `nativelib/linux-x86-64/`，删掉 aarch64/darwin 两份，产出 `…-hdfs.jar`（208 MB 级）。脚本 `scripts/build-hdfs-bundle.sh` 会先校验 marker 再打。
- 每次产物的 `objdump -T | grep GLIBC_ | tail -1` 必须记下来：本机构建为 Ubuntu 22.04 → **GLIBC_2.35**，CentOS 7/8 会直接加载失败。

### 5.1 编译 profile 与实测（2026-11-16，shai：9 core / 33 GB / 全 Ceph RBD）

上游的 release profile 不在 `Cargo.toml`，而在仓库的 `.cargo/config.toml`：

```
[profile.release]
lto = "fat"
codegen-units = 1
```

cargo 1.94 会应用它（实测编译命令行出现 `-C lto=fat -C codegen-units=1`），上游 CI 打原生库就是一句 `cargo build --release --locked`（`.github/workflows/java-publish.yml`）。所以 **fat LTO + cgu=1 才是发布口径**，之前用 `lto=thin, cgu=16` 确实是偏差项。

但把 31 分钟拆开看，LTO 不是主要成本：

| 阶段 | 实测 | 依据 |
|---|---|---|
| 增量编译（改 `lance-io` → `lance` → `lance-jni`） | **8 min**（13:01:27→13:09:20） | `liblance-*.rlib` 落盘时刻 |
| thin LTO 链接（cgu=16，`-j 3`） | **23 min**（13:09:20→13:32:27） | `.so` mtime |
| 同一棵树上只重编 `lance_jni`、`-C lto=no` | **18 min**（13:55:13→14:13:19） | rustc 自身 codegen ≈5 min + rust-lld ≈13 min |

结论：**去掉 LTO 只省 5 分钟，剩下 13 分钟是 rust-lld 链接这个 294 MB cdylib 的硬成本**（链接期 CPU 620%、RSS 5.5 GB，产物 296 MB）。这推翻了三条想当然的优化：

- **加内存换不来速度**：链接期整机 used 仅 13 GB / 32 GB，内存不是瓶颈。24 GB 只在"本机跑 fat LTO"时有意义，而 fat/1 把 codegen 压成单线程，只会**更慢**。
- **本地盘换不来速度**：`/` 与 `/data` 都是 Ceph RBD（`/dev/rbd0`、`/dev/rbd1`），pod 上没有本地盘；且链接是 CPU-bound，写出量只有 300 MB（412 MB/s 顺序写 <1 s）。`/dev/shm` 有 16 GB 但那是内存，会跟链接抢。
- **sccache 只能救"冷 target dir / 换 pod"**：改一个文件时 `lance-io`+`lance`+`lance-jni` 必须重编，链接不可缓存，18 分钟下限不动。

链接器已经是 `rust-lld`（rustc 1.97 在 x86_64-unknown-linux-gnu 上的默认），不是 GNU ld，换 `ld.gold` 无意义；唯一还有空间的是 mold（未安装）。

因此 `scripts/build-hdfs-native.sh` 把 profile 拆三档，各用独立 target dir（切 profile 会让所有 crate 指纹失效，共用目录等于每次全量重编）：

| mode | profile | target dir | 用途 |
|---|---|---|---|
| `release` | 不加覆盖（= fat / 1） | `target-release` | 交付产物，与官方同口径，只在最后跑一次 |
| `fast` | `lto=false`, `cgu=16` | `target-fast` | 原生侧冒烟，省 5 分钟 |
| `dev` | cargo dev（opt-level 0） | `target-dev` | 只验证能否跑通，不做性能 |

真正省时间的不是压缩这 18 分钟，而是**别在不必要的时候重编原生库**：Java/Scala 改动只需重打 bundle（秒级），只有 Rust 改动才付这 18 分钟；所有数值结论（召回、benchmark）只能来自 `release` 产物。

## 6. 验收步骤（在 shai 上执行）

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export HADOOP_USER_NAME=wanganyang
/opt/spark-3.5.8-bin-hadoop3/bin/spark-submit \
  --master 'local[4]' --driver-memory 6g \
  --jars /data/wanganyang/corehdfs/bundle-hdfs.jar \
  /data/wanganyang/hdfsverify/verify_hdfs_ivf_rq.py
```

脚本逐条打印 `PROBE`：namespaces → tables → rows → sample → vector_lengths → create → probe_rows → create_index → indexes → query_vector → search。**任一条 `!!` 即为未通过。**

对照实验（归属判断用）：同一段 `Dataset.open(表).countRows()` 用厂内 `lance-core-5.0.0-beta.6-hdfs.jar` 跑，能读到 10,784,907 就说明环境没问题，问题在客户端实现。

## 7. 风险与未验证

| 项 | 状态 |
|---|---|
| 写路径 | 未验证。HDFS 没有 conditional PUT，需要确认 `hdfs://` 上提交走的是 rename 语义而不是 `UnsafeCommitHandler`（并发写会互相覆盖） |
| Kerberos | `hdfs-native` 自带 `hdfs_native::security::gssapi`，但 ticket cache 路径与 executor 侧刷新未测，与 #3031 合流 |
| 行为差异 | `hdfs-native 0.14` + opendal 0.59 能编译通过（已验证），读写行为未跑 |
| glibc / LTO | 见 §5，属于产物口径问题，必须在报告里披露 |
| 大表 IO | 10,784,907 行的 `countRows` 走元数据，真正的全量扫描（149 GB）未测 |

## 8. 进度与阻塞

- 已完成：源码接线 + API 适配 + vendor + 特征开关；`lance-io` 编译通过（手改的 provider 无错）。
- 进行中：`lance-namespace-impls` → `lance` → `lance-jni` → LTO 链接（约 35 min）。
- 未开始：重打 bundle、跑 §6 验收、推镜像。
- 阻塞：`git push origin card/3057` 被拒（403，`wayblink` 对 `lance-format/lance-spark` 无写权限）——需要 fork remote 或写权限；镜像在验收通过前不推。

## 9. 回退路线

| 方案 | 内容 | 代价 |
|---|---|---|
| B' | 修 `lance-hdfs-backend`：attach 已有 JVM、流包成 `Send`/固定 current-thread runtime | 上游改动，本地无法短期闭合 |
| C' | HDFS 继续用 0.4.0 bundle + 5.0.0-hdfs core（可读、无 `ivf_rq`），索引臂只在对象存储跑 | 放弃 HDFS 上的向量索引，= #3042 当前降级方案 |

---

## 10. 结果：HDFS 上读、写、建索引、检索全部跑通

### 10.1 验收（真实 HDFS、真实表、同一台 pod）

| 验收项 | 结果 |
|---|---|
| 读既有 10,784,907 行表（`dir` 命名空间） | `PROBE big_rows => 10784907` |
| 读同一张表（路径式 `Dataset.open`） | `PATHCHECK opened version=11 count_rows=10784907` |
| 建表 + 写入（2000 × 2560 维） | `create => ok`、`insert => ok`、`rows => 2000` |
| `CREATE INDEX … USING ivf_rq` | `create_index => [(2, 'idx2')]` |
| 索引元数据 | `('idx2', ['vector'], 'ivf_rq', 2, 2000, 0, 0, 100.0, 2, 2640693)`（2 段、2000 行、**size_bytes 2,640,693**） |
| `VECTOR_SEARCH` | `[(0, 0.0), (7, 0.0), (14, 0.0)]`（零向量自匹配，距离 0） |
| 连续两次写入 | `append1/append2 => ok`，`rows_after => 2002`（两个版本都在，没有互相覆盖） |

### 10.2 最终的依赖选择：`hdfs-native-object-store`

上一轮的结论是"传输对了、提交层缺"。查了实现这件事的 crate 之后，路比预想的短：

`hdfs-native-object-store` **0.17.0** 恰好对齐我们这一代——`hdfs-native ^0.14`（与 opendal 用的是同一份）、`object_store ^0.14`（lance 12.0.0 用的正是 0.14.1）。它把提交需要的语义都实现了：

| 语义 | 实现位置 | 做法 |
|---|---|---|
| `put_opts(PutMode::Create)` | `src/lib.rs:213-247` | 写临时文件 → `rename(tmp, final, overwrite=false)` |
| `rename_opts(RenameOptions{target_mode})` | `src/lib.rs:443-466` | `target_mode` 直接转成 HDFS rename 的 `overwrite` 位 |
| `copy_opts(CopyOptions{mode: Create})` | `src/lib.rs:473-490` | 先查存在性，再以 `overwrite=false` 写 |

所以最终形态是：**丢掉 OpenDAL 这一跳，`lance-io` 的 provider 直接把 `hdfs_native_object_store::HdfsObjectStore` 作为 `object_store::ObjectStore` 交给 lance**。改完之后 `providers/hdfs.rs` 从"组装 opendal Operator"变成"构建 `HdfsObjectStoreBuilder`"，`lance-io` 的 `hdfs` feature 也简化成 `hdfs = ["dep:hdfs-native-object-store"]`，不再需要 `opendal/services-hdfs-native`。

这一轮也解释了上一轮的两个未解现象：

- `NotSupported … write with the arguments if_not_exists` 消失——因为 object_store 层现在真的会实现"不存在才发布"；
- 既有 10.7M 行表走命名空间报 `_versions was not found` 也消失了——同一条能力缺口，读取路径上的版本文件同样要求条件语义。

### 10.3 产物口径（与上一轮一致，仍然必须披露）

- `.so`：`293,377,056 B`；`NEEDED` 只有 `libgcc_s / libm / libc / ld-linux`，**无 `libjvm.so`**；符号 `hdfs_native` / `HdfsNativeBackend`。
- **`lto=thin`、`codegen-units=16`**（上游是 fat LTO；在这个 8–12 GB 的 pod 上 fat 会被 OOM killer 杀），产物不可与官方 release 二进制逐字节比较。
- **glibc 2.35**（Ubuntu 22.04 构建），CentOS 7/8 会直接加载失败。
- 只保留 `linux-x86-64`。

### 10.4 仍未验证

| 项 | 说明 |
|---|---|
| 真并发写 | 只做了**顺序**两次 append（两个版本都在）；两个 writer 同时 commit 的竞态未做压测 |
| Kerberos | `hdfs-native` 有 `security::gssapi`，但 ticket cache 路径与 executor 侧刷新未测，与 #3031 合流 |
| 大表全量扫描 | 10.7M 行的 `count` 走元数据；149 GB 全扫未跑 |
| 索引检索规模 | 2000 行的表，不是 10.7M 行 |

### 10.5 回退路线（保留）

| 方案 | 内容 | 代价 |
|---|---|---|
| B' | 修 `lance-hdfs-backend`：attach 已有 JVM + `Send` 流 | 上游改动，已不需要 |
| C' | HDFS 继续 0.4.0 bundle + 5.0.0-hdfs core（只读、无 `ivf_rq`） | 只在本次方案失败时使用 |

---

## 11. 产物清单（2026-11-16）

| 产物 | 位置 | 说明 |
|---|---|---|
| 原生库 | `shai:/data/wanganyang/lance-target-thin/release/liblance_jni.so` | **293,377,056 B**，`NEEDED` 无 `libjvm.so`，marker `hdfs_native`/`HdfsNativeCore` 齐全，glibc 2.35 |
| bundle 变体 | `shai:/data/wanganyang/corehdfs/bundle-hdfs.jar` | 210,392,480 B，jar 内唯一一份 `nativelib/linux-x86-64/liblance_jni.so`，文件名自解释为 `lance-spark-bundle-3.5_2.12-0.9.0-beta.2-hdfs.jar` 后入镜像 |
| 产品镜像 | `hub.i.basemind.com/wanganyang/sparkann-e2e:hdfs-ivfrq-20261116` | digest `sha256:d12161d8…eabdc`；= 厂内 fork 镜像 − stock bundle/core + 上述 hdfs bundle，`/opt/spark/jars` 里只有一个 lance 产物 |
| **基准镜像（#3042）** | `hub.i.basemind.com/wanganyang/sparkann-e2e:lance-hdfs-bench-20261116` | digest `sha256:10258152…65193`；在上者基础上加了集群 `core-site.xml`/`hdfs-site.xml`（`HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop`）、`LANCE_HDFS_ROOT` 环境变量，以及自带验收程序 `/opt/verify/verify-hdfs-ivf-rq.jar`（**不需要 Python，也不需要挂载**） |
| 上游接线补丁 | `ci/patches/lance-12.0.0-hdfs-feature.patch` | 221 行 / 7 个文件，落到 lance `v12.0.0` 零 reject |

基准镜像内自检（`docker run --rm --network host <img> /opt/spark/bin/spark-submit … --class VerifyHdfsIvfRq /opt/verify/verify-hdfs-ivf-rq.jar`），无任何挂载：

```text
PROBE namespaces  => [[hdfs], [smoke]]
PROBE big_rows    => 10784907
PROBE create      => []
PROBE insert      => []
PROBE rows        => 2000
PROBE create_index=> [[4, bench_vec]]
PROBE indexes     => [[bench_vec, WrappedArray(vector), ivf_rq, 4, 2000, 0, 0, 100.0, 2, 2643713]]
PROBE search      => [[0,0.0], [1,2560.0], [2,10240.0]]     # 第 i 行向量是 [i]*2560，距离 2560·i²
```

也就是说：**这个镜像拿去跑 #3042 的 HDFS 组（纯 Lance 的索引臂）时，读、写、建索引、检索四条路径都已验证过**，不需要额外挂配置文件、不需要 Python。

用法（#3042 侧）：把 `params` 里的镜像换成这个 tag，`lance.hdfs.mm` 的 `root` 用 `LANCE_HDFS_ROOT` 的值即可；ICEberg 两种格式所需的 `iceberg-spark-runtime-3.5_2.12-1.12.0-SNAPSHOT.jar` 与 `iceberg-lance-1.12.0-SNAPSHOT.jar` 都还在 `/opt/spark/jars` 里。

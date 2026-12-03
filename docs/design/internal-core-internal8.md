# internal.8 构件发布与连接器 pin 升级（2026-12-03）

状态：已完成。`org.lance:lance-core:14.0.3-internal.8` 双平台构件已发布到 lance fork 的
GitHub Packages；`lance-spark` 的 `dev` 把 `<lance.version>` 从 `14.0.3-internal.7` 升到
`14.0.3-internal.8`；base 与 Spark 3.5 目标回归全绿。本文记录坐标、行为差异、验收证据、
升级与回滚方式。

## 1. 结论与影响

- `internal.7` 的 native 库没有 distance-bounds API。连接器的上下界只能通过反射桥接走降级
  路径：单查询退回 namespace，批量与命名索引组合明确失败；`LanceVectorDistanceBounds.available()`
  为假。
- `internal.8` 在 `ebd4bf5` 上把可选 Float bounds 从 Java `Query` 透传到真实 blocking
  scanner 与 FFI query 转换。`[lower, upper)` 由 native 搜索执行，单查询、批量、命名索引
  都保持原有分布式计划，不再静默丢弃边界。
- `dev` 的默认 pin 已指向 internal.8，因此按仓库默认构建出的连接器即为 bounds 可用版本，
  不再需要 `-Dlance.version` 覆盖。`internal.7` 未被覆盖，回滚只需把 pin 改回。

## 2. 构件坐标与校验和

- 仓库：`https://maven.pkg.github.com/wayblink/lance`
- 坐标：`org.lance:lance-core:14.0.3-internal.8`
- 源码提交：`ebd4bf5`（lance-fork `internal/14.0.3`）；版本与文档提交 `53f72db`

| 文件 | 大小（字节） | sha256 |
| --- | --- | --- |
| `lance-core-14.0.3-internal.8.jar` | 209,365,334 | `4ea372a699d88fbc71a107380d457e2bf792311d7c4dd01679ad70c2f6f51ad5` |
| `lance-core-14.0.3-internal.8.pom` | 24,518 | `823bc64f88a9a1164e7b0ed6dbe10cadb6ea394718b3bf95059e0822c72493b1` |
| `lance-core-14.0.3-internal.8-sources.jar` | 280,684 | `c63608d2d2c19ae78c525d005af91cbcf5db709619b89a3e44c8958e6c1dc3ba` |
| `lance-core-14.0.3-internal.8-javadoc.jar` | 2,049,446 | `7a9c7e4495c1244dfb1aca3904790177a926ae22dd715a166b76630b20d19bef` |
| `liblance_jni.so`（linux-x86-64） | 306,707,792 | `708a6dd30d5e31aa6e4954eb391aa2514b389ef6312c8556b8a3e5d9451f066f` |
| `liblance_jni.dylib`（darwin-aarch64） | 260,860,176 | `0fd28e77bfb3a9f793939d1010f7191cc895f6eb385c5fbcd354911e912c7801` |

发布方式为 `mvn deploy:deploy-file`（token 需 `write:packages`），四个文件加
`maven-metadata.xml` 均已上传。从空本地仓库用 `dependency:get` 验证：下载成功、jar 的 sha256
与上表一致、`_remote.repositories` 记录来源为 `lance-github-packages`。`internal.7` 与更早
版本未被覆盖。

## 3. 行为差异

| 场景 | internal.7 | internal.8 |
| --- | --- | --- |
| 单查询 `VECTOR_SEARCH` 带上下界 | namespace 降级，边界由连接器后置裁剪 | native 搜索执行 `[lower, upper)` |
| 批量查询带上下界 | 明确失败（无法等价降级） | 每个 query 独立在 native 内应用边界 |
| 命名索引 / 显式索引 + 边界 | 明确失败 | 保持命名索引计划，边界下推 |
| `LanceVectorDistanceBounds.available()` | `false` | `true` |
| 旧客户端（internal.7 编译）在新 jar 上 | — | 运行通过，无 `NoSuchMethodError` |

## 4. 验收证据

- 构件内部：jar 含且仅含两个 `nativelib` 叶子（linux-x86-64、darwin-aarch64），嵌入库的
  sha256 与独立产物一致；2,272 个 class；与 internal.7 一样无 `META-INF/MANIFEST.MF`。
- Linux（shai，同 commit 的 `liblance_jni.so`）：两 fragment 验收测试 5 例 0 失败；以
  internal.7 编译的旧客户端在新 jar 上默认查询返回 `[0,1,2]`、带上界返回 `[1]`，
  `/proc/self/maps` 确认加载的是该库。正式 jar 的独立 LoadCheck 在 Linux 上加载
  `org.lance.Dataset`（即加载嵌入的 `.so`）并打印 `Optional[1.0]` / `Optional[5.0]`。
- macOS（同 commit 的 `liblance_jni.dylib`）：连接器 bounds 测试 2 例 0 失败；`javap` 确认
  `getLowerBound` / `getUpperBound` 与两个 builder setter 存在，jar 加载正常。
- 连接器回归（pin = internal.8，本工作树 `lance-spark-wt/3386`）：
  - `lance-spark-base_2.12` 全量 **1001 例，0 失败，0 错误，0 跳过**；
  - `lance-spark-3.5_2.13` 目标集 **283 例，0 失败，0 错误，2 跳过**；跳过均来自
    `SparkSearchTableFunctionTest` 的 SEARCH `structuredQuery` 分支（`lance-core` 的
    `dir.rs` 尚未支持，属已知能力缺口，与本 pin 无关）；
  - 其中 `SparkDistributedVectorSearchTest` 31 例全绿，覆盖真实 Spark + native 分布式
    向量搜索。

## 5. 升级与回滚

升级到其他分支或机器：把 `<lance.version>` 改为 `14.0.3-internal.8`，并在 Maven
`settings.xml` 配置 id 为 `lance-github-packages` 的 server（用户名 + `read:packages`
token）；或不走 registry，从 lance-fork `internal/14.0.3` 的 `53f72db` 构建并本地安装。
没有 token 的干净 CI 无法解析该坐标，这一点与 internal.7 相同。

回滚：把 `<lance.version>` 改回 `14.0.3-internal.7` 并重新构建，行为回到第 3 节的左列
（bounds 降级；批量/命名索引在带边界时失败）。不要混用 internal.8 的 Java 类与 internal.7
的 native 库，也不要反过来混用：前者会被旧库静默忽略边界，后者可能在 JNI 方法查找时失败。

## 6. 已知限制

- `internal.8` 的 macOS 库是 `release-no-lto` 构建，不是 release profile 的 fat LTO：
  功能与加载正确，macOS 上测得的性能数字不能与 fat-LTO 构件比较。
- jar 与 internal.5/6/7 一样是手工重包（解包 Linux 产物、补入 macOS 库、`jar cfM`），
  没有 MANIFEST；provenance 依赖本文和 `java/INTERNAL-BUILD.md` 的 sha256 表。
- GitHub Packages 消费需要 token；没有 token 且没有本地安装的干净环境仍会解析失败。
- SEARCH `structuredQuery` 的 2 个跳过项不在本次范围，需要在 `lance-core` 侧补齐后再开。

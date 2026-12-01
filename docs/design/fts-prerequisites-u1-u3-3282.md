# FTS 三个开工前前提的本地实测（#3282 → 驱动 #3263）

结论先写：**U1 被否证**（namespace `queryTable` 的 FTS 结果没有稳定全序，同分数据下 offset 分页会重复与遗漏）；**U2 在分数层面被确认、在同分顺序层面被否证**（top-k 的分数序列精确、无 recall 缺口，但同分行次序不稳定、重复执行可不同）；**U3 被确认**（Spark 在所有观测形状下都保留全局 Sort/Top-k/Limit，`pushLimit`/`pushTopN`/`pushOffset` 的返回值与 `hasResidualPredicates` 时序符合设计假设）。因此 #3263 的改动 A、C 可以按原计划推进；**B 不能按“固定 snapshot + 稳定全序 + offset continuation”的原设计默认启用**；B' 的前提（`_rowid` 过滤，U5）本卡未覆盖，但其优先级因此上升。

本地探针全部通过：6 个测试、12.77 s，命令与复跑方式见 §6。所有数字来自一次真实运行（`/tmp/probe-final.log`，2026-11-25），同分类计数在每次运行之间本身就会变化——这正是 U1 的结论。

## 1. 结论表

| 前提 | 结论 | 一句话依据 |
|---|---|---|
| U1 服务端稳定全序（同分如何排） | **否证** | 三次相同全量请求返回三种不同的同分行顺序（§2.2） |
| U1 offset 在全局排序后精确跳过 | **仅在分数严格唯一时成立；同分时不成立** | 同分 fixture 的 4 种 page size 全部出现重复=遗漏；分数唯一 fixture 完全精确（§2.3、§2.4） |
| U1 k 的服务端上限 | **未观察到上限/拒绝** | k=25/26/1000/`Integer.MAX_VALUE` 都返回全部 25 行；`k=0` 表示“不限制”（§2.1） |
| U2 单列 `lance_match` 的 limit top-k 精确性 | **分数层面确认** | 4 类查询、k=1..N（或边界 k）的返回分数逐项等于全量 top-k 分数，0 违例（§3.1） |
| U2 同分行的 top-k 顺序可依赖 | **否证** | tie 顺序与全量排序一致率 0/21、0/7、1/7、2/4；同一查询重复执行可换序（§3.2） |
| U3 `pushTopN=false` 时 Spark 保留全局 Sort/Limit | **确认** | 10 种查询形状的 executedPlan 全部保留 `TakeOrderedAndProject`/`CollectLimit`（§4.1） |
| U3 `pushTopN=true` 时是否保留 | **保留（比预期更保守）** | k 已下推（请求 k=5）的同时，计划里仍有 `TakeOrderedAndProject(limit=5)`（§4.1） |
| U3 pushdown 返回值与 residual 时序 | **确认** | 有 residual 时 pushLimit/pushTopN/pushOffset 全部 false，scan 的 k=`Integer.MAX_VALUE`、offset=null（§4.2） |

## 2. U1：namespace `queryTable` 的排序与 offset

### 2.1 服务端 k/offset 语义（先固定契约）

目录 namespace + Rust 本地 FTS，fixture 30 行、25 行命中 `alpha`（20 行同分 0.2074314、5 行同分 0.26617303、5 行不命中）。直接调用 `DirectoryNamespace.queryTable`（绕过 Spark），测得的硬事实：

| 输入 | 结果 |
|---|---|
| `k=1 / 24 / 25 / 26 / 1000 / 2147483647` | 1 / 24 / 25 / 25 / 25 / 25 行 |
| `k=0` | **25 行（= 全部命中，0 表示不限制，不是“0 行”）** |
| `k=10, offset=0 / 1 / 24 / 25 / 26 / 1000` | 10 / 10 / 1 / 0 / 0 / 0 行 |
| `offset=-1` | `InvalidInputException: Invalid limit/offset: InvalidInput { source: "Offset must be non-negative" }`（lance `rust/lance/src/dataset/scanner.rs:2299`） |
| 本地上限 | 20 行表上 k=`Integer.MAX_VALUE` 正常返回；未观察到服务端截断或报错 |

k 的语义是“**从 offset 起最多返回 k 行**”（`min(k, N-offset)`），这对 continuation 是有利的；但两个陷阱必须在实现里防住：**`k=0` 会把有界读取悄悄变成全量读取**；**负 offset 由服务端报错而不是返回空**。

### 2.2 同分行没有稳定全序（U1 的核心否证）

同一份请求连续 3 次，全量结果（k=1000）返回的 id 顺序：

```
第 1 次 [22, 20, 23, 24, 21, 8, 9, 0, 10, 11, 1, 5, 12, 13, 2, 14, 7, 3, 6, 18, 19, 16, 17, 15, 4]
第 2 次 [23, 24, 20, 21, 22, 8, 9, 0, 10, 11, 1, 5, 12, 13, 2, 14, 18, 19, 16, 17, 15, 7, 3, 6, 4]
第 3 次 [23, 24, 20, 21, 22, 8, 9, 0, 10, 11, 1, 5, 12, 13, 2, 14, 18, 19, 16, 17, 15, 7, 3, 6, 4]
```

第 1 次与后两次不同，且**高分组内部（22/20/23/24/21）本身也在换序**。分数降序这一层是稳定的（前 5 个都是 0.266，后 20 个都是 0.207），同分内部的次序不稳定。服务端并不保证 `(score, rowid)` 全序。

### 2.3 同分数据下 offset 分页重复/遗漏（否证）

按 `k=pageSize, offset=page*pageSize` 逐页取完，再与全量结果对比（3 次重复；每页行数都精确等于 `min(pageSize, N-offset)`，错的只是内容）：

| pageSize | 页数 | 拼接行数 | 重复 id 数 | 遗漏 id 数 | 三次运行一致？ |
|---|---|---|---|---|---|
| 1 | 25 | 25 | 11 | 11 | 否 |
| 2 | 13 | 25 | 6 | 6 | 否 |
| 3 | 9 | 25 | 7 | 7 | 否 |
| 7 | 4 | 25 | 5 | 5 | 否 |

（这是最终 run 的数字；上一轮同类运行是 11/8/6/4 与 11/8/7/5，**计数本身每次都在变**，这也是无全序的直接体现。分页拼接的首几个 id 例如 pageSize=1 为 `[20, 23, 20, 21, 23, 0, 12, ...]`：20、23 各出现两次。）

### 2.4 分数严格唯一时 offset 分页精确（U1 的成立边界）

另一份 fixture：20 行、20 个严格不同的分数（tf=1..20，分数 0.46960664 → 0.35151437 单调下降）。同一套分页：

| pageSize | 拼接结果 | 重复/遗漏 | 与全量顺序一致 |
|---|---|---|---|
| 1 | `[19..0]` | 0 / 0 | 是 |
| 2 | `[19..0]` | 0 / 0 | 是 |
| 3 | `[19..0]` | 0 / 0 | 是 |
| 7 | `[19..0]` | 0 / 0 | 是 |

结论要分开写：**offset 机制本身是“排序后跳过”**（唯一分数时可作为 exact continuation）；**失败只来自同分行没有全序**。因此 A 类“缩小 residual”不影响它，B 类只要碰上同分就不成立。

### 2.5 Spark 端的 offset 根本不会被下推（ranked 查询）

`LanceSplit`/Spark 的物理计划侧观测（`ORDER BY _score DESC LIMIT p OFFSET o`，8 分片表）：

| 观测项 | 结果 |
|---|---|
| executedPlan | `TakeOrderedAndProject(limit=o+p, orderBy=[_score DESC])`（Spark 自己保留全局 TopN） |
| queryTable 请求 | 每页 `k = o + p`、**`offset=null`**（例如 o=0→k=1、o=24→k=25） |
| 端到端分页（同分数据，p=1/2/3/7） | 重复/遗漏 = 12/12、8/8、8/8、6/6 |
| 端到端分页（分数唯一，p=1/2/3/7） | 重复/遗漏 = 0/0，且拼接顺序等于全量顺序 |

也就是说：**即使不看服务端 offset，Spark 自己的 `LIMIT/OFFSET` 翻页在同分数据上同样会重复与遗漏**，因为它每页都重新向服务端要 `o+p` 行、而服务端的同分顺序每页都可能不同。`offset` 真正被下推只有一种情况：**单分片 + 无排序**的 `LIMIT/OFFSET`（`k=5, offset=2` 被推下去）；多分片时 `offset=null`；ranked 查询在任何分片数下都不推 offset。

对应代码：`LanceScanBuilder.java:632-634`（`k`/`offset` 只在无 residual 时下推）、`LanceScanBuilder.java:710-726`（`pushOffset` 要求 `getFragments().size()==1`）、`LanceScanBuilder.java:728`（`isPartiallyPushed()` 恒 true → Spark 保留 Limit）、`LanceSearchQuery.java:281-290`（`toQueryTableRequest` 写 `k`/`offset`）、`LanceSearchColumnarPartitionReader.java:87`（`namespace.queryTable(...)`）。

## 3. U2：单列 `lance_match` 的 top-k 精确性

### 3.1 分数层面精确（确认）

fixture 39 行，含 6 组同分（组大小 3/3/3/6/6/3），`alpha` 命中 21 行；另有 4 行 typo `gama` 只被 fuzziness 命中。对 namespace 路径的每种查询，比较 `ORDER BY _score DESC LIMIT k` 与全量（k=MAX）结果：

| 查询 | n | 探测的 k | 分数前缀精确 | 完整 tie 组集合相等 |
|---|---|---|---|---|
| `lance_match(body,'alpha')`（同分） | 21 | 1..21 全扫 | 全部 | 5/5 |
| `lance_match(body,'gama','fuzziness=1')` | 10 | 1,2,3,6,9,10,11 | 全部 | 2/2 |
| `lance_match_phrase(body,'alpha beta',2)` | 21 | 1,2,3,6,20,21,22 | 全部 | 3/3 |
| `lance_match(body,'alpha gamma','operator=AND')` | 3 | 1,2,3,4 | 全部 | 2/2 |

本地路径（catalog-only namespace，Spark 全局排序）同样分数前缀全精确（同分 21 个 k、phrase 7 个 k）。**没有观察到“每分片 top-k 合并”造成的 recall 缺口**：返回的 k 个分数就是全量匹配集里最高的 k 个分数；`k=N+1` 也只返回 N 行。同时，探针断言了 namespace 路径每次 LIMIT 都真的把 `k` 发给 `queryTable`（`request.getK()==k`），local 路径不调用 `queryTable`，所以测的确实是服务端 top-k 而非 Spark 端补齐。

### 3.2 同分顺序不稳定（否证“可依赖顺序”）

同一批 k 下，返回 id 顺序与“全量结果按分数排序后的前缀”一致的比例：namespace 0/21、0/7、1/7、2/4；local 5/21、1/7。且**同一查询重复执行会换序**：local `k=3` 两次分别返回 `[9,10,11]` 与 `[10,9,11]`（三次独立运行中 k=1 也出现过 `[9]` vs `[10]`）。

结论要分两层说：**top-k 的“内容”（分数集合）精确、可用**；**top-k 的“次序”（同分行之间）不可用**。I3（无 residual 的 `ORDER BY _score DESC LIMIT k`）只看结果集合时是安全的；任何“翻页/续取”都要求次序，因此不安全。

## 4. U3：Spark 计划合同与 pushdown 返回值

### 4.1 executedPlan（namespace 路径，10 种形状）

| 形状 | rows | Sort/TopN | CollectLimit | Filter | 请求 k | 请求 offset |
|---|---|---|---|---|---|---|
| `WHERE lance_match(...)` | 25 | 无 | 无 | 无 | `2147483647` | null |
| `... LIMIT 5` | 5 | 无 | `CollectLimit 5` | 无 | 5 | null |
| `... ORDER BY _score DESC LIMIT 5` | 5 | `TakeOrderedAndProject(limit=5)` | 无 | 无 | 5 | null |
| `... AND MOD(id,2)=1` | 12 | 无 | 无 | `Filter(mod(...)=1)` | `2147483647` | null |
| `... AND _score > 0` | 25 | 无 | 无 | `Filter(isnotnull(_score) AND (_score>0.0))` | `2147483647` | null |
| `... AND MOD(id,2)=1 LIMIT 5` | 5 | 无 | `CollectLimit 5` | `Filter(mod...)` | `2147483647` | null |
| `... AND _score > 0 LIMIT 5` | 5 | 无 | `CollectLimit 5` | `Filter(...)` | `2147483647` | null |
| `... AND MOD(id,2)=1 ORDER BY _score DESC LIMIT 5` | 5 | `TakeOrderedAndProject(limit=5)` | 无 | `Filter(mod...)` | `2147483647` | null |
| `... AND _score > 0 ORDER BY _score DESC LIMIT 5` | 5 | `TakeOrderedAndProject(limit=5)` | 无 | `Filter(...)` | `2147483647` | null |
| `... ORDER BY _score DESC LIMIT 2 OFFSET 2` | 2 | `TakeOrderedAndProject(limit=4)` | 无 | 无 | 4 | null |

两条要点：**residual 一律 k=`Integer.MAX_VALUE` 且 Spark 保留 Filter + 全局 TopN/Limit**；**即使 k 被成功下推（`order-limit` 的请求 k=5），Spark 仍保留 `TakeOrderedAndProject(limit=5)`**——即服务端排序只作为候选裁剪，最终次序仍由 Spark 兜底。

### 4.2 直接调 `LanceScanBuilder` 的返回值（复刻 Spark 的调用顺序：先 pushPredicates，再 pushLimit/pushTopN/pushOffset）

| 场景 | 返回值 | build 出来的 scan |
|---|---|---|
| 无 predicate，`pushLimit(5)` | **true** | k=5 |
| 无 predicate，`pushTopN([_score DESC],5)` | **true** | k=5 |
| 无 predicate，`pushOffset(2)` | 8 分片 **false**；1 分片 **true** | offset 仅单分片可用 |
| `pushPredicates([_score > 0])`（Spark 可翻译、Lance 强制 residual，残留 1 条）后 pushLimit/pushTopN/pushOffset | **false / false / false** | k=`2147483647`、offset=null |
| `pushPredicates([id > 0])`（完全下推，残留 0）后 `pushLimit(5)` | 残留 0，**true** | — |
| `pushTopN([id ASC],5)` / `pushTopN([_score ASC],5)` | **false / false** | FTS top-N 只接受单键 `_score DESC` |

### 4.3 对 C 的影响

C（local 候选上限，默认关）的 plan 安全前提成立：Spark 在 residual 与非 residual、有无 `ORDER BY` 的所有观测形状下都保留了全局 Sort/Limit，所以“给每 fragment 一个候选上限”不会因 `pushTopN` 返回 true 而丢掉全局正确性。注意 C 还依赖“native per-fragment `limit` = 该 fragment 内按 score 的 top-N”这一层，本卡的 SQL 路径**无法触发**（`pushTopN=false` 时 `limit` 不下发到 fragment），实现 C 时必须补一个 native/unit 级验证，否则 recall 论证不完整。

## 5. 对 #3263 四个改动的影响

| 改动 | 能否按原设计实施 | 依据 |
|---|---|---|
| **A** 严格等价过滤下推（`MOD`/`LIKE`/算术 → Lance SQL） | **可以** | 与 U1/U2 无关；U3 证明 residual 时不越过安全边界（k=MAX、Spark 保留 Filter/Sort）。A 只是缩小 residual 面与 `k=MAX` 触发面 |
| **B** namespace 有界读取（固定 snapshot + 稳定全序 + offset continuation） | **不能默认启用** | U1 否证：同分数据下 offset 分页重复/遗漏（§2.3），Spark 端分页同样如此（§2.5）。原设计的安全论证依赖“`(score DESC, rowid ASC)` 全序”，服务端未提供。要救 B 必须：① 先让 native 单列 match 的堆/合并使用 `(score,rowid)` 全序（core 改动，不属 #3263）；或 ② 放弃 offset，改用 B' |
| **B'** rowid 范围递归切分 | **前提未验证，但优先级上升** | B' 不依赖排序，U1 的否证不影响它；但它依赖 U5（`_rowid` 是否可作 `filter`、`prefilter=true` 是否严格“先过滤再排序”）。本卡未覆盖 U5，建议 #3263 先做 U5 专项再决定 |
| **C** local 候选上限（默认关） | **可以推进（plan 层面确认）** | U3 的 10 种形状 + 直接返回值都支持；但“per-fragment top-N”语义需在实现时补测（§4.3） |
| **D** 确定性与观测 | 结论被本卡支持 | 短期测试必须用 `ORDER BY _score DESC, _rowid ASC` 才能复现；但该排序当前不被 `pushTopN` 接受（退回 k=MAX），用户级翻页需要 native 全序 |

另外三条实现级硬约束（都来自实测，不是推测）：

1. 有界读取**绝不能传 `k=0`**（等于全量），必须 `k>=1` 或显式 `Integer.MAX_VALUE` 表达“全部”。
2. `offset<0` 由服务端抛 `InvalidInputException`，客户端应提前校验。
3. ranked 查询的 offset 不可能靠 Spark 下推（只有单分片且无排序时才推），任何分页都由 reader 自己发 `offset`；而 reader 自己发 offset 的前提是服务端有稳定全序——正是否证的那一条。

## 6. 复跑方式与产物

探针（本分支 `card/3263-probe`，从 dev `dbd1205` 建）：

- `lance-spark-base_2.12/src/test/java/org/lance/spark/read/BaseFtsPrerequisiteProbeTest.java:167`（U1 同分分页与 k/offset 契约）、`:297`（U1 分数唯一分页）、`:366`（U1 Spark 端 `LIMIT/OFFSET`）、`:486`/`:568`（U2 top-k 与 tie 统计）、`:681`（U3 executedPlan）、`:804`（U3 直接 pushdown 返回值）、`:1068`（Arrow IPC 解码）
- `lance-spark-3.5_2.12/src/test/java/org/lance/spark/read/FtsPrerequisiteProbeTest.java`（Spark 3.5 绑定，`-Dtest=FtsPrerequisiteProbeTest` 选中）

```bash
cd /Users/jyxc-dz-0101035/workspace/lance-spark-wt/3263-probe
./mvnw -s /tmp/dsh-mvn-settings.xml -q -pl lance-spark-3.5_2.12 -am \
  -Dspotless.skip=true -Dtest='FtsPrerequisiteProbeTest' \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

注意：任务书给的 `-DfailIfNoTests=false` 对 surefire 的“指定了 `-Dtest` 但本模块没有匹配”不生效，base 模块会因 “No tests matching pattern” 失败；必须加 `-Dsurefire.failIfNoSpecifiedTests=false`（或 `-pl` 只跑 3.5 模块并先安装 base）。本机（macOS/aarch64，JDK 11.0.29，Spark 3.5.5，Scala 2.12，lance-core 14.0.3，lance-namespace 0.12.0）实测 6 个测试 12.77 s。

复现要点：同分/顺序类数字每次运行都会变化（U1 结论之一）；判断“分页是否精确”要看**重复=遗漏的成对出现**与分数唯一分组的对照，而不是单次 id 序列。

## 7. 未确认 / 本地不可达（不要当成结论）

- **服务端 k 上限**：本地 25 行表上 `k=Integer.MAX_VALUE` 正常；真实上限（若有）需要大表/集群验证。
- **同分顺序的成因**：本地是 `DirectoryNamespace`（Rust 本地，8 fragments，`local[4]`）；集群经 REST/namespace 服务端时是否同样不稳定、是否与段数/并行度相关，需要集群专项（10M 表，同分构造）。
- **10M 规模分页代价**：本卡只测正确性，未测 IPC 量/延迟；B 若要走分页，必须另测每页 Arrow IPC 体积与往返开销。
- **U5（`_rowid` 过滤 / `prefilter=true` 严格性）与 U8（`wand_factor`/exactness certificate）** 不在本卡范围，分别决定 B' 与“有界 top-k 是否可称精确”。
- **cluster 侧真实 namespace 实现**：`queryTable` 的 offset 行为以服务端实现为准，本卡只覆盖 DirectoryNamespace。

## 8. 对看板其他卡的提示

- #3263 开工前请把本卡 §5 作为 B 的准入条件写进设计：**B 的 offset continuation 在 U1 成立前不得默认开启**；若要推进 B，先把“native `(score,rowid)` 全序”拆成独立 core 工作项。
- #3264（grouped fragment + 全局 scorer）的候选上限设计同样受益于 U3 的结论：Spark 的全局 TopN 是安全网，per-fragment 截断只影响候选量，不影响正确性——前提是截断按 score 而非按扫描顺序（需要在 native 侧确认）。

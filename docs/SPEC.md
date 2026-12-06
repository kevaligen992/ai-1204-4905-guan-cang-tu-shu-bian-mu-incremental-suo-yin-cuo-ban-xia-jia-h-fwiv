# 规格契约文档 · `book_isbn_index`

## 1. 模块边界与依赖 DAG

所有功能模块按独立子包物理隔离在 `src/book_isbn_index/` 下，跨模块依赖仅通过 `contracts.py`、`service.py` 与 `__init__.py` 公开契约完成，无循环依赖：

- `marc_delta_parser`（无模块上游依赖）
- `withdrawal_fence`（仅依赖 `core/marc_store_db.py`）
- `isbn_inverted_packer` -> `marc_delta_parser.contracts`
- `subject_quant_shard` -> `marc_delta_parser.contracts`
- `catalog_epoch_revert` -> `core/marc_store_db.py`, `isbn_inverted_packer.contracts`, `subject_quant_shard.contracts`, `withdrawal_fence.service`
- `bibliographic_searcher` -> `marc_delta_parser`, `isbn_inverted_packer.contracts`, `subject_quant_shard`, `withdrawal_fence.service`
- `library_release_log` -> `core/marc_store_db.py`, `isbn_inverted_packer.contracts`, `subject_quant_shard.contracts`, `withdrawal_fence.contracts`, `catalog_epoch_revert.contracts`

## 2. 核心数据结构与数学规格

### 2.1 ISBN 规范化与多语偏移切分 (`marc_delta_parser`)
- **ISBN-13**：校验前 12 位加权和 $\sum_{i=0}^{11} d_i w_i \pmod{10}$（偶数位权重 1，奇数位权重 3），校验位为 $(10 - r) \bmod 10$，前缀限定 `978`/`979`。
- **ISBN-10**：校验 $\sum_{i=0}^{9} (10 - i) v_i \equiv 0 \pmod{11}$（末位 `X=10`），开启 `convert_isbn10_to_13` 时加前缀 `978` 重算第 13 位。
- **字符偏移保真**：先合并基础字符与紧随的 Unicode 组合标记（`combining(ch) > 0` 或类别 `Mn`），再对每个簇执行 NFKC 与重音折叠，并保留原始 `[start, end)` 切片边界，保证任意输出 token 满足 `raw_text[start:end] == surface`。中文连续串在 `enable_cjk_bigrams=True` 且长度 $\ge 2$ 时输出重叠二元组。

### 2.2 BM25 与平移单趟 Welford 文档权重归一化 (`isbn_inverted_packer`)
- **BM25 IDF**：$\text{IDF}(t) = \ln\left(1 + \frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5}\right)$。
- **平移 Welford 方差归约**：以首元素 $a = x_0$ 作平移锚点，设 $u_i = x_i - a$，单趟更新 $\bar{u}_k = \bar{u}_{k-1} + (u_k - \bar{u}_{k-1})/k$ 与 $M_{2,k} = M_{2,k-1} + (u_k - \bar{u}_{k-1})(u_k - \bar{u}_k)$，方差 $\sigma^2 = \max(0, M_2 / N)$，标准差 $\tilde{\sigma} = \sqrt{\sigma^2 + \varepsilon}$。全常量分布（$\sigma^2 \le 10^{-18}$）直接返回 `z = 0.0`。

### 2.3 分组 INT8 主题向量量化 (`subject_quant_shard`)
- 向量按 `group_size` 切分为连续分组（支持非整除尾组）。
- **全零分组保护**：当分组内 $\max |x| = 0$ 时标记 `is_zero_group=True`，设 `scale=1.0, zero_point=0`，量化码全零，不执行除法。
- **非对称保零对齐**：将数值范围扩展包含 `0.0`（$r_{\min} = \min(\min x, 0), r_{\max} = \max(\max x, 0)$），计算 $\text{scale} = \max((r_{\max}-r_{\min})/(q_{\max}-q_{\min}), s_{\text{floor}})$，零点取整裁剪 $z = \text{clip}(\text{round}(q_{\min} - r_{\min}/\text{scale}), q_{\min}, q_{\max})$。真实 `0.0` 映射至 `q = z`，反量化 $(z - z)\cdot\text{scale} = 0.0$ 精确成立。
- **容限**：单位范围主题向量分组 INT8 反量化相对 FP64 参考最大绝对误差 $< 0.01$，所有零位置误差严格等于 `0.0`。

### 2.4 下架水位栅栏与乐观锁 (`withdrawal_fence`)
- 生效窗口采用 UTC 半开区间 `[effective_from, effective_until)`，`effective_until=None` 表示无限期生效。
- **窗口重叠判定**：两半开区间 `[a_0, a_1)` 与 `[b_0, b_1)` 不重叠当且仅当 $(a_1 \neq \text{None} \land a_1 \le b_0) \lor (b_1 \neq \text{None} \land b_1 \le a_0)$。端点相接 `[t1, t2)` 与 `[t2, t3)` 允许并存。
- **乐观并发控制**：每条 ISBN 在 `isbn_version_locks` 维护单调递增 `current_version`，写入事务校验 `expected_version == current_version`，不匹配返回 `STALE_VERSION_CONFLICT` 且不推进全局 `withdrawal` 水位。

### 2.5 世代回滚与阶段缓存失效 (`catalog_epoch_revert`)
- 阶段依赖图先经 DFS 环检测，发现环即拒绝并返回精确环路径。
- 阶段缓存键 `SHA256(stage_name, code_version, stage_config, upstream_digest, withdrawal_watermark)[:24]`，上游参数或下架水位任一变化均自动触发缓存失效并重算。
- 世代回滚在 SQLite WAL `BEGIN IMMEDIATE` 事务中原子切换 `is_active=1` 指针，同时将较新世代标记为 `REVERTED` 并清理其阶段缓存。

### 2.6 RRF + IPS 融合排序与空态安全评估 (`bibliographic_searcher`)
- **RRF 秩融合**：$\text{RRF}(d) = \frac{w_{\text{lex}}}{k + r_{\text{lex}}(d)} + \frac{w_{\text{vec}}}{k + r_{\text{vec}}(d)}$（仅累加命中通道）。
- **IPS 曝光纠偏**：按历史曝光位 $p \ge 1$ 计算倾向度 $\pi(p) = \max(\pi_{\min}, p^{-\gamma})$，逆倾向权重 $w_{\text{ips}} = 1 / \pi(p)$，最终得分 $\text{RRF}(d) \cdot (1 + \alpha \ln(1 + \max(0, w_{\text{ips}} - 1)))$。
- **空集语义**：检索零命中返回 `EMPTY_HIT_SET`；评估模块将 `EMPTY_HIT_SET`、`NO_RELEVANT_GROUND_TRUTH`、`EMPTY_HIT_AND_EMPTY_TRUTH` 与 `OK` 显式区分，宏平均仅对 `relevant_count > 0` 的查询求均值，零有效查询时安全归零。

### 2.7 错版批次回滚治理、下架单裁定与清单留档 (`catalog_epoch_revert` + `withdrawal_fence` + `library_release_log`)
- **回滚后重算基线**：世代指针原子切回目标旧世代后，回滚编排必须从该世代持久化的 `segment_payload_json` 重新装载倒排/量化段，并实时查询栅栏表得到 `as_of` 生效订单；回滚清单与核对结论一律基于本次重算，禁止复用任何历史清单中的 ISBN 集合（清单字段 `recomputation_basis=RECOMPUTED_FROM_ACTIVE_RESTORED_EPOCH_BUNDLE_AND_LIVE_FENCES`、`reused_legacy_manifest=false`）。回滚后的每次检索同样按激活世代段 + 实时栅栏计算，旧检索结果不缓存、不沿用。
- **数量守恒台账**：对恢复后馆藏 $C$ 恒有 `published_active + withdrawn_in_catalog == catalog_total`（在馆可检索 + 在馆下架 = 恢复后馆藏总量）；全部 ACTIVE 下架单按是否属于恢复后馆藏划分为 `in_catalog_orders` 与 `outside_catalog_orders`，且 `retained_guard_orders + archived_orders == outside_catalog_orders`、`in_catalog_orders + outside_catalog_orders == total_orders`。
- **下架单去留裁定策略** `rollback_governance.outside_catalog_action`：
  - `retain_guard`（默认，系统裁定的安全基线）：已不在恢复后馆藏的下架令全部裁定 `RETAIN_AS_GUARD`（码 `OUTSIDE_ORDER_RETAINED_AS_GUARD`），原栅栏保持 `ACTIVE`，并按 `order_id` 幂等 upsert 到 `withdrawal_guards` 护栏登记表；同一订单多次回滚仅递增 `rollback_count`、保留 `first_rollback_id`，避免名单随回滚次数无限增长。日后重编批次若再次引入同一 ISBN，发布结果的 `guard_protection.guard_isbn_hits` 会显式报告，检索侧仍由实时栅栏屏蔽，错版不会再现。
  - `adjudicate_by_reason`：按 `reason_action_overrides`（值为 `retain_guard`/`archive_orders`）逐原因裁定；`MISPRINT` 前缀的错版原因受安全下限保护，即使覆盖表要求归档也强制 `RETAIN_AS_GUARD`（码 `MISPRINT_GUARD_RETAINED`）；命中非错版归档覆盖的订单裁定 `ARCHIVE_ORDER`（码 `REASON_POLICY_ARCHIVED`）。
  - `archive_orders`：随回滚清理全部馆外订单，逐条走与撤单一致的当前锁版本推进（水位单调 +1、锁版本 +1、订单置 `REVOKED`），护栏登记行置 `ARCHIVED`；该策略在 `archive_requires_acknowledgement=true`（默认）时必须由调用方显式 `archive_acknowledged=true`，否则在切换世代指针之前拒绝（`ARCHIVE_POLICY_REQUIRES_ACKNOWLEDGEMENT`，API 映射 400、CLI 退出码 2）。
  - 在恢复后馆藏内的订单裁定 `KEEP_ACTIVE`（码 `WITHDRAWAL_STAYS_ENFORCED`），继续生效并计入 `withdrawn_in_catalog`。
  - 护栏的长期去留只能通过 `POST /api/v1/withdrawals/guards/release`（或 CLI `guard-release`）携带乐观锁 `expected_version` 逐单释放：成功后底层订单 `FENCE_REVOKED`、护栏行置 `RELEASED`；重复释放返回 `GUARD_NOT_ACTIVE`。
- **清单各自留档、绝不覆盖**：所有对账导出（`release_*`）与回滚清单（`rollback_manifest_*`）文件名均由 `前缀_世代_事件[_wmN]_UTC紧凑时间_随机nonce.json` 构成，经 `write_json_archive` 以唯一名临时文件 + 原子改名落盘，目标已存在时抛 `FileExistsError` 而不是替换；每份文件在 `manifest_archive` 表登记 `kind/archive_key/file_path/digest`。多次回滚或多次对账导出产生的文件路径互不相同，历史文件的摘要仍可由 `verify_manifest` 独立校验（回滚清单 schema `book_isbn_index.rollback_manifest.v1`，摘要材料为 `{"schema", "rollback"}`）。

## 3. SQLite WAL 持久化与退化原因码表

| 状态/原因码 | 所属模块 | 含义 |
|---|---|---|
| `INVALID_ISBN13_CHECKSUM` / `INVALID_ISBN10_CHECKSUM` | M1 | MARC `020` 字段 ISBN 校验位错误，记录进入隔离列表 |
| `NON_FINITE_SUBJECT_VECTOR` | M1 | 主题向量含 `NaN` 或 `Inf`，记录被拒绝 |
| `WINDOW_OVERLAP_CONFLICT` | M4 | 新提交下架窗口与已有生效窗口存在半开交集 |
| `STALE_VERSION_CONFLICT` | M4 | 提交的 `expected_version` 落后于当前 ISBN 锁版本 |
| `INVALID_WINDOW_RANGE` | M4 | `effective_until <= effective_from` 非法空区间 |
| `UPSTREAM_CONFIG_OR_WATERMARK_CHANGED` | M5 | 上游超参或下架水位变更，旧缓存失效 |
| `EPOCH_REVERTED` | M5 | 激活世代指针已原子回退至目标历史世代 |
| `ROLLBACK_PREVIEW` | M5/M7 | 回滚预演完成，仅生成清单计划，未切换指针、未变更栅栏 |
| `OUTSIDE_ORDER_RETAINED_AS_GUARD` | M4/M7 | 馆外下架令按默认策略保留为错版防重现护栏并登记去重 |
| `MISPRINT_GUARD_RETAINED` | M4/M7 | 错版前缀原因命中按原因裁定，安全下限强制保留护栏 |
| `OUTSIDE_ORDER_ARCHIVED_ON_ROLLBACK` / `REASON_POLICY_ARCHIVED` | M4/M7 | 馆外下架令按显式归档策略/原因覆盖随回滚归档并撤单 |
| `WITHDRAWAL_STAYS_ENFORCED` | M4/M7 | 下架令指向的 ISBN 仍在恢复后馆藏，继续屏蔽并计入在馆下架 |
| `OUTSIDE_ORDER_ARCHIVED` | M4 | 回滚归档事务内以当前锁版本撤销馆外订单并推进水位 |
| `GUARD_NOT_FOUND` / `GUARD_NOT_ACTIVE` | M4 | 护栏释放目标不存在或已处于 `ARCHIVED`/`RELEASED` 终态 |
| `ARCHIVE_POLICY_REQUIRES_ACKNOWLEDGEMENT` | M5/M7 | 选择 `archive_orders` 但未显式确认错版再现风险，回滚被拒绝 |
| `EMPTY_HIT_SET` / `NO_RELEVANT_GROUND_TRUTH` | M6 | 无命中或缺少正例真值，安全返回零分且不抛出除零异常 |
| `RECONCILED_OK` / `INVARIANT_MISMATCH` | M7 | 跨模块数量守恒与世代对齐核验结论 |

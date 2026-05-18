# 数据清洗规则（通用技术版）

版本：v1.0
状态：正式版
适用范围：所有后续批次（与品牌无关）

## 1. 文件分组
- 万机塘成交数据：wjt*.csv
- ERP插件同步数据：erp_plugin*.csv
- ERP其他入库数据：erp_other*.csv

训练选数口径：
- 主数据：wjt*.csv + erp_plugin*.csv
- 补充数据：erp_other*.csv

## 2. 字段标准化（先执行）
仅保留9个字段：
- purchase_day
- brand_name
- product_name
- memory
- color
- fineness
- version
- purchase_amount
- purchase_channel

标准化规则：
1) erp_other 的 purchase_channel 统一映射为“其他”
2) purchase_amount 无法转数值 -> 视为缺失
3) purchase_day 支持两种格式：YYYY/MM/DD、YYYY-MM-DD
4) color 字段先做格式化（符号/空白/常见同义写法归一），并将“非颜色描述”统一识别为“未知”；最后再将缺失与NA统一填充为“未知”
5) version 字段：缺失、NA、异常值统一处理为“国行”

## 3. 必填字段校验（缺失即剔除）
以下字段任一缺失，直接剔除该行：
- purchase_day
- brand_name
- product_name
- memory
- fineness
- purchase_amount

## 4. 清洗流程顺序
1) 分组读取原始文件（wjt / erp_plugin / erp_other）
2) 保留9字段并做标准化
3) 按来源文件单独清洗（不先合并）
4) 每个来源文件按品牌拆分产出
5) 执行分层规则（L1/L2/L3/NORMAL）
6) 输出报告（技术版 + 可读版）
7) 讨论确认后，再做按品牌合并策略

## 5. 分层处置规则（具体判定）
- L1：直接剔除（不进训练）
- L2：风险隔离（先不进训练）
- L3：降权保留（进训练但降权）
- NORMAL：正常保留

### 5.1 L1 规则（硬异常，直接剔除）
- R001：价格缺失/无效（`purchase_amount` 为空或 `<=1`）
- R002：超高价且非合理高端机（`purchase_amount > 20000` 且不在高端白名单）
- R003：老机型不合理高价（老机型关键词如 iPhone4/5/6/7/8/X 且 `purchase_amount > 10000`）
- R004：日期无效（`purchase_day` 无法解析为 `YYYY/MM/DD` 或 `YYYY-MM-DD`）

### 5.2 L2 规则（可疑异常，隔离复核）
- R101：同SKU高价离群（同 `sku4` 样本数 `>=5`，且 `price > max(中位数*2.5, 中位数+2000)`）
- R102：同SKU低价离群（同 `sku4` 样本数 `>=5` 且 SKU中位数 `>=300`，且 `price < 中位数*0.4`）
- R103：渠道异常集中（渠道异常率 > 全渠道均值+3σ，且渠道样本数 `>=20`）
- R104：月末/季末异常峰值（来源内按天统计，月末最后3天异常率 > 当月日异常率中位数*2，且当日样本 `>=30`）

### 5.3 L3 规则（可用但不稳，降权）
- R201：极低可疑价（`1 < purchase_amount < 100`）
- R202：同SKU价格波动高（同 `sku4` 样本数 `>=10` 且 `CV > 0.30`）
- R203：成色为 `7新以下`（波动高，保留但降权）

### 5.4 训练保留口径
- 训练保留：`NORMAL + L3`
- 训练剔除：`L1 + L2`

### 5.5 L3 默认降权系数（sample_weight）
- R201 命中：权重上限 0.3
- R202 命中：权重上限 0.5
- R203 命中：权重上限 0.7
- 多规则命中时取更小权重（最保守）

说明：v1.0 仅通用规则，不做品牌特例。后续如需特殊规则，单独升级版本。

## 6. 输出规范（每次严格一致）
每批次必须输出以下目录与文件：

A. 数据文件
1) cleaned_by_file/（主产物，按来源文件单独清洗结果）
   - 示例：
     - cleaned_by_file/wjt_*.parquet
     - cleaned_by_file/erp_plugin_*.parquet
     - cleaned_by_file/erp_other_*.parquet
2) cleaned_data_merged_for_review.parquet（仅用于全局复核，不作为训练主输入）
3) output/training_data/（最终训练数据目录，CSV）
   - 文件名强制规范：`{brand_en}_{timestamp}.csv`
   - brand_en 必须使用英文小写（例如：apple、huawei）
   - timestamp 格式：`YYYYMMDD_HHMMSS`
   - 示例：`apple_20260513_152306.csv`、`huawei_20260513_152306.csv`
   - 最终训练CSV仅保留9字段：
     `purchase_day, brand_name, product_name, memory, color, fineness, version, purchase_amount, purchase_channel`

B. 审计文件
4) cleaning_audit_summary.csv（规则命中汇总）
5) cleaning_audit_rows.csv（异常明细）
6) cleaning_config_snapshot.json（本次规则与阈值快照）

C. 报告文件
7) processing_report_technical.md（技术报告）
8) processing_report_readable.md（可读报告）

---

## 7. 报告结构（每次严格一致）

### 7.1 技术报告：processing_report_technical.md
必须包含：
1) 执行信息（规则版本、执行时间、输入文件数、总记录数、输出目录）
2) 全量风险等级分布（L1/L2/L3/NORMAL）
3) 全量规则命中统计（R001...）
4) 分文件KPI（L1/L2/L3阈值是否通过、清洗前后P99/P50）
5) 全量KPI验收
6) L1/L2处置分布

### 7.2 可读报告：processing_report_readable.md
必须按“先文件 -> 再品牌 -> 再细分”输出：
1) 总览：
   - 总样本
   - 可用于训练
   - 清洗出去
2) 文件层（每个来源文件）：
   - 总样本
   - 可训练数量与占比
   - 清洗出去数量与占比
3) 品牌层（文件内逐品牌）：
   - 总样本
   - 可训练数量与占比
   - 清洗出去数量与占比
4) 细分层（品牌内）：
   - 可训练成色分布（Top）
   - 可训练价格分布（中位数、P25/P75/P95/P99）
   - 清洗原因Top5（人话描述，不允许出现R001|R102这类代码）
5) 末尾固定附“清洗规则（人话版）”简述

---

## 8. 固定口径（报告必须回答）
1) 可用于训练的数据有多少
2) 可用数据分布是什么（先文件 -> 再品牌 -> 再细分）
3) 清洗出去多少、主要原因是什么（人话）

## 9. 执行纪律
- 每次必须同时产出技术报告+可读报告
- 可读报告中的“清洗原因”必须是人话，不得使用规则代码串
- 不得跳过“先文件后品牌”的分层顺序
- 未经确认不得改变输出结构与命名

## 10. 变更管理
- 任何阈值或口径改动，必须升级版本号
- 禁止临时改规则后不留痕
- 每次变更需记录原因与影响
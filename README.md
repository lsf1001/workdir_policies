# workdir_policies

B2B 二手手机估价训练数据清洗项目（Apple/Huawei）。

## 1. 项目目标

- 对 ERP 原始数据执行标准化清洗
- 产出可用于 LightGBM 定价模型训练的 9 字段数据
- 生成技术版与可读版清洗报告

## 2. 固定输出字段（9列）

- purchase_day
- brand_name
- product_name
- memory
- color
- fineness
- version
- purchase_amount
- purchase_channel

## 3. 当前核心清洗口径

- fineness：空值/NA样式/非法枚举剔除（前置强校验）
- product_name：空值/NA样式剔除（前置强校验）
- color：提取颜色词，提取不到填"未知"
- version：空值/NA/异常统一"国行"
- memory：Apple 仅 ROM；Huawei 使用 RAM+ROM
- 输出仅保留 9 字段，不新增 source

## 4. 主要脚本

- `run_cleaning_new_files_v1_1.py`：最新主清洗流程（v1.1）
- `run_cleaning_v1.py`：历史主清洗流程（v1.0）
- `analyze_new_raw_files.py`：清洗前数据摸底分析
- `filter_new_files_drop_7below.py`：7新以下专项剔除

## 5. 目录结构

```
workdir_policies/
├── config/                  # Apple/Huawei 产品配置（白名单、别名映射）
├── cleaning_rules/          # 清洗规则文档
├── data_raw/                # 原始 ERP 数据（CSV）
├── output/                  # 清洗结果、报告、训练数据
│   ├── cleaning_v1.0_*/     # v1.0 清洗结果
│   ├── cleaning_v1.1_*/     # v1.1 清洗结果
│   ├── new_files_drop_*/    # 7新以下剔除结果
│   └── training_data/       # 训练数据（主+备用）
├── run_cleaning_v1.py
├── run_cleaning_new_files_v1_1.py
├── analyze_new_raw_files.py
└── filter_new_files_drop_7below.py
```

## 6. 运行方式

```bash
cd workdir_policies
python3 run_cleaning_new_files_v1_1.py
```

可按需执行：

```bash
python3 analyze_new_raw_files.py
python3 filter_new_files_drop_7below.py
```

## 7. 产物位置

- 清洗结果：`output/cleaning_v1*/`
- 训练数据：`output/training_data/`

## 8. 说明

- 详细口径与批次报告请见 `output/*/processing_report_technical.md` 与 `processing_report_readable.md`
- `data_raw/` 的原始 CSV 不纳入版本控制（体积大、来源敏感）

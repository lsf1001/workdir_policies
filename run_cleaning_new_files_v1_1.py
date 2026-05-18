from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import polars as pl


POLICY_VERSION = "v1.1_new_files"
HIGH_END_PATTERNS = ["Mate XTs", "Mate XT", "Mate X7", "iPhone 17 Pro Max 2T"]
LEGACY_IPHONE_PATTERNS = ["iPhone 4", "iPhone 5", "iPhone 6", "iPhone 7", "iPhone 8", "iPhone X"]
VALID_FINENESS = ['7新以下', '7新', '8新', '9新', '95新', '99新', '充新', '新机']
NA_TOKENS = ['', '<NA>', 'NA', 'N/A', 'null', 'NULL', 'None', 'none', 'NaN', 'nan']


def _contains_any(col: str, patterns: list[str]) -> pl.Expr:
    return pl.any_horizontal([pl.col(col).str.contains(p, literal=True) for p in patterns])


def main() -> None:
    raw_dir = Path('/Users/yxb/Hermes/workdir_policies/data_raw')
    out_root = Path('/Users/yxb/Hermes/workdir_policies/output')
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    out_dir = out_root / f'cleaning_{POLICY_VERSION}_{ts}'
    out_dir.mkdir(parents=True, exist_ok=True)

    files = [
        raw_dir / '插件同步_截止0514.csv',
        raw_dir / '万机塘_截止0514.csv',
    ]
    missing_files = [str(f) for f in files if not f.exists()]
    if missing_files:
        raise RuntimeError(f'Missing input files: {missing_files}')

    frames: list[pl.DataFrame] = []
    for f in files:
        source = f.stem
        df = pl.read_csv(f, infer_schema_length=10000, try_parse_dates=False)
        required = [
            'purchase_day', 'brand_name', 'product_name', 'memory', 'color',
            'fineness', 'version', 'purchase_amount', 'purchase_channel',
        ]
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise RuntimeError(f'{f} missing required columns: {missing}')

        clean_cols: list[pl.Expr] = [pl.lit(source).alias('source')]
        for c in required:
            if c == 'purchase_amount':
                clean_cols.append(pl.col(c).cast(pl.Float64, strict=False).alias(c))
            else:
                clean_cols.append(
                    pl.col(c)
                    .cast(pl.Utf8, strict=False)
                    .str.strip_chars()
                    .replace('', None)
                    .alias(c)
                )

        std = df.select(clean_cols)
        frames.append(std)

    all_df = pl.concat(frames, how='vertical')

    # 前置强校验：先清洗并强制过滤关键字段，避免脏值进入后续规则链路
    all_df = all_df.with_columns([
        pl.when(pl.col('fineness').is_null()).then(pl.lit(None)).otherwise(pl.col('fineness').str.strip_chars()).alias('fineness'),
        pl.when(pl.col('product_name').is_null()).then(pl.lit(None)).otherwise(pl.col('product_name').str.strip_chars()).alias('product_name'),
    ])
    all_df = all_df.with_columns([
        pl.when(pl.col('fineness').is_in(NA_TOKENS)).then(pl.lit(None)).otherwise(pl.col('fineness')).alias('fineness'),
        pl.when(pl.col('product_name').is_in(NA_TOKENS)).then(pl.lit(None)).otherwise(pl.col('product_name')).alias('product_name'),
    ])
    all_df = all_df.filter(pl.col('fineness').is_in(VALID_FINENESS))
    all_df = all_df.filter(pl.col('product_name').is_not_null())

    all_df = all_df.with_columns([
        pl.coalesce([
            pl.col('purchase_day').str.strptime(pl.Date, format='%Y/%m/%d', strict=False),
            pl.col('purchase_day').str.strptime(pl.Date, format='%Y-%m-%d', strict=False),
        ]).alias('purchase_day_dt'),
        (
            pl.col('product_name').fill_null('<NA>') + '|' +
            pl.col('memory').fill_null('<NA>') + '|' +
            pl.col('fineness').fill_null('<NA>') + '|' +
            pl.col('version').fill_null('<NA>')
        ).alias('sku4'),
        _contains_any('product_name', HIGH_END_PATTERNS).alias('is_known_high_end'),
        _contains_any('product_name', LEGACY_IPHONE_PATTERNS).alias('is_legacy_iphone'),
    ])

    sku_stats = all_df.group_by(['source', 'sku4']).agg([
        pl.len().alias('sku_n'),
        pl.col('purchase_amount').median().alias('sku_median'),
        pl.col('purchase_amount').mean().alias('sku_mean'),
        pl.col('purchase_amount').std().alias('sku_std'),
    ]).with_columns([
        (pl.col('sku_std') / pl.col('sku_mean')).alias('sku_cv')
    ])

    df = all_df.join(sku_stats, on=['source', 'sku4'], how='left')

    r001 = pl.col('purchase_amount').is_null() | (pl.col('purchase_amount') <= 1)
    r002 = (pl.col('purchase_amount') > 20000) & (~pl.col('is_known_high_end'))
    r003 = pl.col('is_legacy_iphone') & (pl.col('purchase_amount') > 10000)
    r004 = pl.col('purchase_day_dt').is_null()

    r101 = (pl.col('sku_n') >= 5) & (
        pl.col('purchase_amount') > pl.max_horizontal(pl.col('sku_median') * 2.5, pl.col('sku_median') + 2000)
    )
    r102 = (pl.col('sku_n') >= 5) & (pl.col('sku_median') >= 300) & (pl.col('purchase_amount') < pl.col('sku_median') * 0.4)

    r201 = (pl.col('purchase_amount') > 1) & (pl.col('purchase_amount') < 100)
    r202 = (pl.col('sku_n') >= 10) & (pl.col('sku_cv') > 0.30)
    r203 = pl.col('fineness') == '7新以下'

    df = df.with_columns([
        r001.alias('R001'), r002.alias('R002'), r003.alias('R003'), r004.alias('R004'),
        r101.alias('R101'), r102.alias('R102'),
        r201.alias('R201'), r202.alias('R202'), r203.alias('R203'),
    ])

    # Batch-level rules based on preliminary abnormal flag
    prelim_abnormal = pl.any_horizontal([
        pl.col('R001'), pl.col('R002'), pl.col('R003'), pl.col('R004'), pl.col('R101'), pl.col('R102'), pl.col('R201')
    ])
    df = df.with_columns(prelim_abnormal.alias('prelim_abnormal'))

    channel_stats = df.group_by('purchase_channel').agg([
        pl.len().alias('channel_n'),
        pl.col('prelim_abnormal').mean().alias('channel_abnormal_rate'),
    ])
    rates = channel_stats['channel_abnormal_rate'].to_list()
    if rates:
        import math
        mean_rate = float(sum(rates) / len(rates))
        var = float(sum((x - mean_rate) ** 2 for x in rates) / len(rates))
        std_rate = math.sqrt(var)
    else:
        mean_rate = 0.0
        std_rate = 0.0
    threshold = mean_rate + 3 * std_rate

    channel_r103 = channel_stats.with_columns(
        ((pl.col('channel_abnormal_rate') > threshold) & (pl.col('channel_n') >= 20)).alias('R103_channel')
    ).select(['purchase_channel', 'R103_channel'])

    df = df.join(channel_r103, on='purchase_channel', how='left').with_columns(
        pl.col('R103_channel').fill_null(False).alias('R103')
    )

    # R104 month-end spike
    df = df.with_columns([
        pl.col('purchase_day_dt').dt.month_end().alias('month_end_dt'),
        (pl.col('purchase_day_dt').dt.day() >= (pl.col('purchase_day_dt').dt.month_end().dt.day() - 2)).alias('is_last_3days'),
    ])

    day_stats = df.group_by(['source', 'purchase_day_dt']).agg([
        pl.len().alias('day_n'),
        pl.col('prelim_abnormal').mean().alias('day_abnormal_rate'),
        pl.col('is_last_3days').max().alias('is_last_3days'),
        pl.col('purchase_day_dt').dt.month().first().alias('month_no'),
    ])

    month_median = day_stats.group_by(['source', 'month_no']).agg(
        pl.col('day_abnormal_rate').median().alias('month_day_abnormal_median')
    )

    r104_days = day_stats.join(month_median, on=['source', 'month_no'], how='left').with_columns(
        (
            pl.col('is_last_3days')
            & (pl.col('day_abnormal_rate') > pl.col('month_day_abnormal_median') * 2)
            & (pl.col('day_n') >= 30)
        ).alias('R104_day')
    ).select(['source', 'purchase_day_dt', 'R104_day'])

    df = df.join(r104_days, on=['source', 'purchase_day_dt'], how='left').with_columns(
        pl.col('R104_day').fill_null(False).alias('R104')
    )

    # Compose rule hits
    rule_cols = ['R001', 'R002', 'R003', 'R004', 'R101', 'R102', 'R103', 'R104', 'R201', 'R202', 'R203']
    df = df.with_columns([
        pl.concat_str([
            pl.when(pl.col(c)).then(pl.lit(c)).otherwise(pl.lit('')) for c in rule_cols
        ], separator='|').str.replace_all(r'\|+', '|').str.strip_chars('|').alias('rule_hits')
    ])

    # 新口径：7新以下不再降权保留，改为硬剔除（L1）
    l1 = pl.any_horizontal([pl.col('R001'), pl.col('R002'), pl.col('R003'), pl.col('R004'), pl.col('R203')])
    l2 = pl.any_horizontal([pl.col('R101'), pl.col('R102'), pl.col('R103'), pl.col('R104')])
    l3 = pl.any_horizontal([pl.col('R201'), pl.col('R202')])

    df = df.with_columns([
        pl.when(l1).then(pl.lit('L1'))
        .when(l2).then(pl.lit('L2'))
        .when(l3).then(pl.lit('L3'))
        .otherwise(pl.lit('NORMAL')).alias('risk_level')
    ])

    df = df.with_columns([
        pl.when(pl.col('risk_level') == 'L1').then(pl.lit('DROP_TRAIN'))
        .when((pl.col('risk_level') == 'L2') & pl.col('R103')).then(pl.lit('RISK_REVIEW_CHANNEL'))
        .when((pl.col('risk_level') == 'L2') & pl.col('R104')).then(pl.lit('RISK_REVIEW_TIME'))
        .when(pl.col('risk_level') == 'L2').then(pl.lit('RISK_REVIEW'))
        .when((pl.col('risk_level') == 'L3') & pl.col('R202')).then(pl.lit('KEEP_LOW_WEIGHT_CV'))
        .when(pl.col('risk_level') == 'L3').then(pl.lit('KEEP_LOW_WEIGHT'))
        .otherwise(pl.lit('KEEP')).alias('disposition'),
        pl.when(pl.col('risk_level').is_in(['L1', 'L2'])).then(pl.lit(0)).otherwise(pl.lit(1)).alias('keep_for_training'),
    ])

    # sample weight
    df = df.with_columns(pl.lit(1.0).alias('sample_weight'))
    df = df.with_columns([
        pl.when(pl.col('R201')).then(pl.min_horizontal(pl.col('sample_weight'), pl.lit(0.3))).otherwise(pl.col('sample_weight')).alias('sample_weight'),
    ])
    df = df.with_columns([
        pl.when(pl.col('R202')).then(pl.min_horizontal(pl.col('sample_weight'), pl.lit(0.5))).otherwise(pl.col('sample_weight')).alias('sample_weight'),
    ])

    df = df.with_columns([
        pl.when(pl.col('keep_for_training') == 1).then(pl.col('purchase_amount')).otherwise(pl.lit(None)).alias('clean_price')
    ])

    # Outputs
    out_cols = [
        'source', 'purchase_day', 'brand_name', 'product_name', 'memory', 'color', 'fineness', 'version',
        'purchase_amount', 'purchase_channel', 'sku4', 'sku_n', 'sku_median', 'sku_cv',
        'rule_hits', 'risk_level', 'disposition', 'keep_for_training', 'sample_weight', 'clean_price'
    ]
    cleaned = df.select(out_cols)

    # 按文件单独输出（主产物）
    per_file_dir = out_dir / 'cleaned_by_file'
    per_file_dir.mkdir(parents=True, exist_ok=True)
    for src_df in cleaned.partition_by('source', as_dict=False):
        src_name = str(src_df['source'][0])
        safe_name = src_name.replace('/', '_')
        src_df.write_parquet(per_file_dir / f'{safe_name}.parquet')

    # 合并文件仅用于全局复核（非主训练输入）
    cleaned.write_parquet(out_dir / 'cleaned_data_merged_for_review.parquet')

    # audit summary
    summary_rows = []
    total_n = cleaned.height
    for rc in rule_cols:
        cnt = int(df.select(pl.col(rc).sum()).item())
        summary_rows.append({'metric': rc, 'count': cnt, 'ratio': cnt / total_n if total_n else 0.0})

    risk_summary = (
        cleaned.group_by('risk_level')
        .agg(pl.len().alias('count'))
        .with_columns((pl.col('count') / total_n).alias('ratio'))
        .sort('risk_level')
    )

    pl.DataFrame(summary_rows).write_csv(out_dir / 'cleaning_audit_summary.csv')
    cleaned.filter(pl.col('risk_level') != 'NORMAL').write_csv(out_dir / 'cleaning_audit_rows.csv')

    config_snapshot = {
        'policy_version': POLICY_VERSION,
        'timestamp': ts,
        'input_files': [str(p) for p in files],
        'thresholds': {
            'R002_price_gt': 20000,
            'R003_legacy_price_gt': 10000,
            'R101_multiplier': 2.5,
            'R101_abs_delta': 2000,
            'R102_multiplier': 0.4,
            'R102_min_sku_median': 300,
            'R201_low_price_range': '(1,100)',
            'R202_sku_cv_gt': 0.30,
            'R202_min_sku_n': 10,
            'R103_sigma': 3,
            'R103_min_channel_n': 20,
            'R104_month_end_days': 3,
            'R104_rate_factor': 2,
            'R104_min_day_n': 30,
        },
        'high_end_whitelist_patterns': HIGH_END_PATTERNS,
        'legacy_iphone_patterns': LEGACY_IPHONE_PATTERNS,
        'channel_r103_threshold': threshold,
    }
    (out_dir / 'cleaning_config_snapshot.json').write_text(
        json.dumps(config_snapshot, ensure_ascii=False, indent=2), encoding='utf-8'
    )

    # report
    report_lines = [
        '# 数据清洗处理报告',
        '',
        f'- 规则版本: {POLICY_VERSION}',
        f'- 执行时间: {ts}',
        f'- 输入文件数: {len(files)}',
        f'- 总记录数: {total_n}',
        f'- 输出目录: {out_dir}',
        '',
        '## 全量风险等级分布',
    ]

    for row in risk_summary.to_dicts():
        report_lines.append(f"- {row['risk_level']}: {row['count']} ({row['ratio']:.2%})")

    report_lines += ['', '## 全量规则命中统计']
    for row in summary_rows:
        report_lines.append(f"- {row['metric']}: {row['count']} ({row['ratio']:.2%})")

    # per-source KPI
    by_source_lines = ['', '## 分文件KPI（主口径）']
    for src_df in cleaned.partition_by('source', as_dict=False):
        src = str(src_df['source'][0])
        src_n = src_df.height
        src_l1 = int((src_df['risk_level'] == 'L1').sum())
        src_l2 = int((src_df['risk_level'] == 'L2').sum())
        src_l3 = int((src_df['risk_level'] == 'L3').sum())

        src_pre = src_df.select([
            pl.col('purchase_amount').quantile(0.99).alias('p99'),
            pl.col('purchase_amount').median().alias('p50'),
        ])
        src_post = src_df.filter(pl.col('keep_for_training') == 1).select([
            pl.col('clean_price').quantile(0.99).alias('p99'),
            pl.col('clean_price').median().alias('p50'),
        ])

        src_pre_ratio = float(src_pre['p99'][0] / src_pre['p50'][0]) if src_pre['p50'][0] else 0.0
        src_post_ratio = float(src_post['p99'][0] / src_post['p50'][0]) if src_post['p50'][0] else 0.0

        src_l1_ratio = src_l1 / src_n if src_n else 0.0
        src_l2_ratio = src_l2 / src_n if src_n else 0.0
        src_l3_ratio = src_l3 / src_n if src_n else 0.0

        by_source_lines += [
            f"### {src}",
            f"- 样本数: {src_n}",
            f"- L1占比<=0.5%: {src_l1_ratio:.2%} -> {'通过' if src_l1_ratio <= 0.005 else '不通过'}",
            f"- L2占比<=3%: {src_l2_ratio:.2%} -> {'通过' if src_l2_ratio <= 0.03 else '不通过'}",
            f"- L3占比<=15%: {src_l3_ratio:.2%} -> {'通过' if src_l3_ratio <= 0.15 else '不通过'}",
            f"- P99/P50清洗后不高于清洗前: 前={src_pre_ratio:.3f}, 后={src_post_ratio:.3f} -> {'通过' if src_post_ratio <= src_pre_ratio else '不通过'}",
            '',
        ]
    report_lines += by_source_lines

    # KPI checks
    risk_map = {r['risk_level']: r['ratio'] for r in risk_summary.to_dicts()}
    l1_ratio = risk_map.get('L1', 0.0)
    l2_ratio = risk_map.get('L2', 0.0)
    l3_ratio = risk_map.get('L3', 0.0)

    pre = cleaned.select([
        pl.col('purchase_amount').quantile(0.99).alias('p99'),
        pl.col('purchase_amount').median().alias('p50'),
    ])
    post = cleaned.filter(pl.col('keep_for_training') == 1).select([
        pl.col('clean_price').quantile(0.99).alias('p99'),
        pl.col('clean_price').median().alias('p50'),
    ])

    pre_p99 = float(pre['p99'][0]) if pre['p99'][0] is not None else 0.0
    pre_p50 = float(pre['p50'][0]) if pre['p50'][0] is not None else 1.0
    post_p99 = float(post['p99'][0]) if post['p99'][0] is not None else 0.0
    post_p50 = float(post['p50'][0]) if post['p50'][0] is not None else 1.0
    pre_ratio = pre_p99 / pre_p50 if pre_p50 else 0.0
    post_ratio = post_p99 / post_p50 if post_p50 else 0.0

    report_lines += [
        '',
        '## KPI验收',
        f"- L1占比<=0.5%: {l1_ratio:.2%} -> {'通过' if l1_ratio <= 0.005 else '不通过'}",
        f"- L2占比<=3%: {l2_ratio:.2%} -> {'通过' if l2_ratio <= 0.03 else '不通过'}",
        f"- L3占比<=15%: {l3_ratio:.2%} -> {'通过' if l3_ratio <= 0.15 else '不通过'}",
        f"- 清洗后P99/P50不高于清洗前: 清洗前={pre_ratio:.3f}, 清洗后={post_ratio:.3f} -> {'通过' if post_ratio <= pre_ratio else '不通过'}",
    ]

    # top anomalies
    top_anom = (
        cleaned.filter(pl.col('risk_level').is_in(['L1', 'L2']))
        .group_by(['risk_level', 'disposition'])
        .agg(pl.len().alias('count'))
        .sort('count', descending=True)
    )
    report_lines += ['', '## L1/L2处置分布']
    for row in top_anom.to_dicts():
        report_lines.append(f"- {row['risk_level']} / {row['disposition']}: {row['count']}")

    # 技术报告（给数据/算法）
    (out_dir / 'processing_report_technical.md').write_text('\n'.join(report_lines), encoding='utf-8')

    # 可读报告（给业务）
    human_lines = [
        '# 数据清洗处理报告（可读版）',
        '',
        '口径：先文件，再品牌，再细分。',
        '',
        f'- 规则版本：{POLICY_VERSION}',
        f'- 执行时间：{ts}',
        f'- 总样本：{total_n:,}',
        f"- 可用于训练：{int((cleaned['keep_for_training'] == 1).sum()):,}",
        f"- 清洗出去：{int((cleaned['keep_for_training'] == 0).sum()):,}",
        '',
    ]

    for file_df in cleaned.partition_by('source', as_dict=False):
        source = str(file_df['source'][0])
        total = file_df.height
        keep_n = int((file_df['keep_for_training'] == 1).sum())
        drop_n = total - keep_n

        human_lines += [
            f'## 文件：{source}',
            f'- 总样本：{total:,}',
            f'- 可训练：{keep_n:,}（{keep_n / total:.2%}）',
            f'- 清洗出去：{drop_n:,}（{drop_n / total:.2%}）',
            '',
        ]

        for brand_df in file_df.partition_by('brand_name', as_dict=False):
            brand = str(brand_df['brand_name'][0])
            b_total = brand_df.height
            b_keep = brand_df.filter(pl.col('keep_for_training') == 1)
            b_drop = b_total - b_keep.height

            human_lines += [
                f'### 品牌：{brand}',
                f'- 总样本：{b_total:,}',
                f'- 可训练：{b_keep.height:,}（{b_keep.height / b_total:.2%}）',
                f'- 清洗出去：{b_drop:,}（{b_drop / b_total:.2%}）',
            ]

            if b_keep.height > 0:
                fineness_df = (
                    b_keep.group_by('fineness')
                    .agg(pl.len().alias('count'))
                    .with_columns((pl.col('count') / b_keep.height).alias('ratio'))
                    .sort('count', descending=True)
                )
                human_lines.append('- 成色分布（可训练）：')
                for row in fineness_df.head(8).to_dicts():
                    human_lines.append(f"  - {row['fineness']}: {row['count']:,}（{row['ratio']:.2%}）")

                price_stats = b_keep.select([
                    pl.col('clean_price').median().alias('median'),
                    pl.col('clean_price').quantile(0.25).alias('p25'),
                    pl.col('clean_price').quantile(0.75).alias('p75'),
                    pl.col('clean_price').quantile(0.95).alias('p95'),
                    pl.col('clean_price').quantile(0.99).alias('p99'),
                ]).to_dicts()[0]
                human_lines.append(
                    f"- 价格分布（可训练）：中位数 {price_stats['median']:.2f}，P25 {price_stats['p25']:.2f}，"
                    f"P75 {price_stats['p75']:.2f}，P95 {price_stats['p95']:.2f}，P99 {price_stats['p99']:.2f}"
                )

            if b_drop > 0:
                reason_df = (
                    brand_df.filter(pl.col('keep_for_training') == 0)
                    .group_by('rule_hits')
                    .agg(pl.len().alias('count'))
                    .with_columns((pl.col('count') / b_drop).alias('ratio'))
                    .sort('count', descending=True)
                )

                def _reason_to_text(rule_hits: str) -> str:
                    parts = set((rule_hits or '').split('|'))
                    texts = []
                    if 'R001' in parts:
                        texts.append('价格缺失/无效')
                    if 'R002' in parts:
                        texts.append('超高价且非合理高端机')
                    if 'R003' in parts:
                        texts.append('老机型出现明显不合理高价')
                    if 'R004' in parts:
                        texts.append('日期无效')
                    if 'R101' in parts:
                        texts.append('同机型价格明显偏高离群')
                    if 'R102' in parts:
                        texts.append('同机型价格明显偏低离群')
                    if 'R103' in parts:
                        texts.append('渠道异常集中')
                    if 'R104' in parts:
                        texts.append('月末/季末异常峰值')
                    if 'R201' in parts:
                        texts.append('极低可疑价')
                    if 'R202' in parts:
                        texts.append('该机型价格波动大')
                    if 'R203' in parts:
                        texts.append('成色为7新以下（按本轮口径直接剔除）')
                    return ' + '.join(texts) if texts else '未归类异常'

                human_lines.append('- 清洗原因（Top5，人话）：')
                for row in reason_df.head(5).to_dicts():
                    reason_text = _reason_to_text(str(row['rule_hits']))
                    human_lines.append(
                        f"  - {reason_text}: {row['count']:,}（{row['ratio']:.2%}）"
                    )

            human_lines.append('')

    human_lines += [
        '---',
        '',
        '## 清洗规则（人话版）',
        '- 明显错单：直接剔除',
        '- 可疑异常：先隔离复核',
        '- 可用但不稳：降权保留',
        '- 7新以下：本轮按业务要求直接剔除，不进训练',
        '- 正常数据：直接保留',
    ]

    (out_dir / 'processing_report_readable.md').write_text('\n'.join(human_lines), encoding='utf-8')

    # 导出训练CSV（固化双产物）
    # 主训练文件：wjt + erp_plugin 取 NORMAL+L3
    # 备用训练文件：erp_other 仅取 NORMAL
    training_dir = out_root / 'training_data'
    training_dir.mkdir(parents=True, exist_ok=True)

    # 来源集合（按当前命名约定）
    src_main = [
        s for s in cleaned['source'].unique().to_list()
        if s.startswith('wjt_') or s.startswith('erp_plugin_') or s.startswith('万机塘') or s.startswith('插件同步')
    ]
    src_backup = [s for s in cleaned['source'].unique().to_list() if s.startswith('erp_other_')]

    main_df = cleaned.filter(
        pl.col('source').is_in(src_main)
        & pl.col('risk_level').is_in(['NORMAL', 'L3'])
    ).select([
        'purchase_day', 'brand_name', 'product_name', 'memory', 'color',
        'fineness', 'version', 'purchase_amount', 'purchase_channel'
    ])

    backup_df = cleaned.filter(
        pl.col('source').is_in(src_backup)
        & (pl.col('risk_level') == 'NORMAL')
    ).select([
        'purchase_day', 'brand_name', 'product_name', 'memory', 'color',
        'fineness', 'version', 'purchase_amount', 'purchase_channel'
    ])

    def _post_clean(df_in: pl.DataFrame) -> pl.DataFrame:
        # 颜色：先提取颜色词；提取不到则未知（数字/机型码/版本/功能描述等都归未知）
        na_tokens = NA_TOKENS

        color_norm = pl.col('color').fill_null('').str.strip_chars()

        # 优先按常见中文颜色词提取；匹配顺序按“更具体优先”
        color_extracted = (
            pl.when(color_norm.str.contains('深空灰', literal=True)).then(pl.lit('深空灰色'))
            .when(color_norm.str.contains('海蓝', literal=True)).then(pl.lit('海蓝色'))
            .when(color_norm.str.contains('远峰蓝', literal=True)).then(pl.lit('远峰蓝色'))
            .when(color_norm.str.contains('远峰', literal=True)).then(pl.lit('远峰色'))
            .when(color_norm.str.contains('石墨', literal=True)).then(pl.lit('石墨色'))
            .when(color_norm.str.contains('午夜', literal=True)).then(pl.lit('午夜色'))
            .when(color_norm.str.contains('星光', literal=True)).then(pl.lit('星光色'))
            .when(color_norm.str.contains('原色钛', literal=True)).then(pl.lit('原色钛金属'))
            .when(color_norm.str.contains('黑钛', literal=True)).then(pl.lit('黑色钛金属'))
            .when(color_norm.str.contains('白钛', literal=True)).then(pl.lit('白色钛金属'))
            .when(color_norm.str.contains('蓝钛', literal=True)).then(pl.lit('蓝色钛金属'))
            .when(color_norm.str.contains('灰', literal=True)).then(pl.lit('灰色'))
            .when(color_norm.str.contains('黑', literal=True)).then(pl.lit('黑色'))
            .when(color_norm.str.contains('白', literal=True)).then(pl.lit('白色'))
            .when(color_norm.str.contains('金', literal=True)).then(pl.lit('金色'))
            .when(color_norm.str.contains('银', literal=True)).then(pl.lit('银色'))
            .when(color_norm.str.contains('蓝', literal=True)).then(pl.lit('蓝色'))
            .when(color_norm.str.contains('绿', literal=True)).then(pl.lit('绿色'))
            .when(color_norm.str.contains('红', literal=True)).then(pl.lit('红色'))
            .when(color_norm.str.contains('紫', literal=True)).then(pl.lit('紫色'))
            .when(color_norm.str.contains('粉', literal=True)).then(pl.lit('粉色'))
            .when(color_norm.str.contains('黄', literal=True)).then(pl.lit('黄色'))
            .when(color_norm.str.contains('橙', literal=True)).then(pl.lit('橙色'))
            .when(color_norm.str.contains('棕', literal=True)).then(pl.lit('棕色'))
            .when(color_norm.str.contains('青', literal=True)).then(pl.lit('青色'))
            .when(color_norm.str.contains('钛', literal=True)).then(pl.lit('钛色'))
            .otherwise(pl.lit(''))
        )

        out = df_in.with_columns(
            pl.when(
                pl.col('color').is_null()
                | color_norm.is_in(na_tokens)
                | (color_extracted == '')
            ).then(pl.lit('未知')).otherwise(color_extracted).alias('color')
        )

        # 版本：空值/NA/异常值 -> 国行（异常值定义为不在白名单）
        valid_version_patterns = ['国行', '港版', '美版', '日版', '韩版', '欧版', '台版', '亚太', '其他']
        version_is_valid = pl.any_horizontal([
            pl.col('version').fill_null('').str.contains(p, literal=True) for p in valid_version_patterns
        ])
        out = out.with_columns(
            pl.when(
                pl.col('version').is_null()
                | pl.col('version').str.strip_chars().is_in(['', '<NA>', 'NA', 'N/A', 'null', 'NULL', 'None', 'none', 'NaN', 'nan'])
                | (~version_is_valid)
            ).then(pl.lit('国行')).otherwise(pl.col('version')).alias('version')
        )

        # memory：按品牌强制口径
        mem_norm = (
            pl.col('memory').fill_null('').str.strip_chars().str.to_uppercase()
            .str.replace_all(r'\s+', '')
            .str.replace_all('＋', '+')
            .str.replace_all('GB', 'G')
            .str.replace_all('TB', 'T')
        )

        apple_rom = (
            pl.when(mem_norm.str.contains(r'\d+(?:\.\d+)?T')).then(mem_norm.str.extract(r'(\d+(?:\.\d+)?T)', 1) + pl.lit('B'))
            .when(mem_norm.str.contains(r'\d+G')).then(mem_norm.str.extract(r'(\d+G)', 1) + pl.lit('B'))
            .otherwise(pl.lit(None))
        )

        h_ram = mem_norm.str.extract(r'(\d+)G\+', 1)
        h_rom_t = mem_norm.str.extract(r'\+(\d+(?:\.\d+)?)T', 1)
        h_rom_g = mem_norm.str.extract(r'\+(\d+)G', 1)
        huawei_mem = (
            pl.when(h_ram.is_not_null() & h_rom_t.is_not_null()).then(h_ram + pl.lit('G+') + h_rom_t + pl.lit('TB'))
            .when(h_ram.is_not_null() & h_rom_g.is_not_null()).then(h_ram + pl.lit('G+') + h_rom_g + pl.lit('GB'))
            .otherwise(pl.lit(None))
        )

        out = out.with_columns([
            pl.when(pl.col('brand_name') == '苹果').then(apple_rom)
            .when(pl.col('brand_name') == '华为').then(huawei_mem)
            .otherwise(pl.col('memory')).alias('memory')
        ])

        out = out.filter(
            ((pl.col('brand_name') == '苹果') & pl.col('memory').is_not_null() & pl.col('memory').str.contains(r'^(?:\d+GB|\d+(?:\.\d+)?TB)$'))
            | ((pl.col('brand_name') == '华为') & pl.col('memory').is_not_null() & pl.col('memory').str.contains(r'^\d+G\+(?:\d+GB|\d+(?:\.\d+)?TB)$'))
        )

        out = out.filter(
            pl.col('fineness').is_not_null()
            & (~pl.col('fineness').str.strip_chars().is_in(na_tokens))
            & pl.col('fineness').is_in(VALID_FINENESS)
        )
        return out

    main_df = _post_clean(main_df)
    backup_df = _post_clean(backup_df)

    # 品牌映射（文件名）
    brand_to_en = {'苹果': 'apple', '华为': 'huawei'}
    for brand_cn, brand_en in brand_to_en.items():
        main_brand_df = main_df.filter(pl.col('brand_name') == brand_cn)
        backup_brand_df = backup_df.filter(pl.col('brand_name') == brand_cn)
        if main_brand_df.height > 0:
            main_brand_df.write_csv(training_dir / f'{brand_en}_main_{ts}.csv')
        if backup_brand_df.height > 0:
            backup_brand_df.write_csv(training_dir / f'{brand_en}_backup_{ts}.csv')

    print(str(out_dir))


if __name__ == '__main__':
    main()

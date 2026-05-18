from __future__ import annotations

from datetime import datetime
from pathlib import Path
import json
import polars as pl

RAW_DIR = Path('/Users/yxb/Hermes/workdir_policies/data_raw')
OUT_ROOT = Path('/Users/yxb/Hermes/workdir_policies/output')
FILES = [
    RAW_DIR / '插件同步_截止0514.csv',
    RAW_DIR / '万机塘_截止0514.csv',
]


def read_csv(path: Path) -> pl.DataFrame:
    return pl.read_csv(path, infer_schema_length=10000, try_parse_dates=False, ignore_errors=False)


def main() -> None:
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    out_dir = OUT_ROOT / f'new_files_drop_7below_{ts}'
    filtered_dir = out_dir / 'filtered_by_file'
    filtered_dir.mkdir(parents=True, exist_ok=False)

    summary = []
    for path in FILES:
        if not path.exists():
            raise FileNotFoundError(path)
        df = read_csv(path)
        if 'fineness' not in df.columns:
            raise RuntimeError(f'{path.name} 缺少 fineness 字段')

        raw_rows = df.height
        drop_rows = df.filter(pl.col('fineness').cast(pl.Utf8, strict=False).str.strip_chars() == '7新以下').height
        kept = df.filter(pl.col('fineness').cast(pl.Utf8, strict=False).str.strip_chars() != '7新以下')
        keep_rows = kept.height

        out_csv = filtered_dir / f'{path.stem}_drop_7below.csv'
        out_parquet = filtered_dir / f'{path.stem}_drop_7below.parquet'
        kept.write_csv(out_csv)
        kept.write_parquet(out_parquet)

        brand_counts = (
            kept.group_by('brand_name')
            .agg(pl.len().alias('kept_rows'))
            .sort('kept_rows', descending=True)
            .to_dicts()
            if 'brand_name' in kept.columns else []
        )
        fineness_counts = (
            kept.group_by('fineness')
            .agg(pl.len().alias('kept_rows'))
            .sort('kept_rows', descending=True)
            .to_dicts()
        )
        summary.append({
            'file': path.name,
            'raw_rows': raw_rows,
            'dropped_7below_rows': drop_rows,
            'kept_rows': keep_rows,
            'drop_ratio': drop_rows / raw_rows if raw_rows else 0,
            'output_csv': str(out_csv),
            'output_parquet': str(out_parquet),
            'brand_counts_after_filter': brand_counts,
            'fineness_counts_after_filter': fineness_counts,
        })

    total_raw = sum(x['raw_rows'] for x in summary)
    total_drop = sum(x['dropped_7below_rows'] for x in summary)
    total_keep = sum(x['kept_rows'] for x in summary)

    report_lines = []
    report_lines.append('# 新文件剔除 7新以下 处理报告')
    report_lines.append('')
    report_lines.append('处理范围：只处理本次两个新文件；未修改 data_raw 原始文件；未处理其他旧文件。')
    report_lines.append('')
    report_lines.append(f'- 原始合计：{total_raw:,} 行')
    report_lines.append(f'- 剔除 7新以下：{total_drop:,} 行')
    report_lines.append(f'- 保留：{total_keep:,} 行')
    report_lines.append(f'- 剔除占比：{total_drop / total_raw:.2%}' if total_raw else '- 剔除占比：0.00%')
    report_lines.append('')

    for item in summary:
        report_lines.append(f"## {item['file']}")
        report_lines.append('')
        report_lines.append(f"- 原始：{item['raw_rows']:,} 行")
        report_lines.append(f"- 剔除 7新以下：{item['dropped_7below_rows']:,} 行")
        report_lines.append(f"- 保留：{item['kept_rows']:,} 行")
        report_lines.append(f"- 剔除占比：{item['drop_ratio']:.2%}")
        report_lines.append(f"- 输出CSV：{item['output_csv']}")
        report_lines.append(f"- 输出Parquet：{item['output_parquet']}")
        report_lines.append('')
        report_lines.append('品牌分布（剔除后）：')
        for row in item['brand_counts_after_filter']:
            report_lines.append(f"- {row['brand_name']}：{row['kept_rows']:,}")
        report_lines.append('')
        report_lines.append('成色分布（剔除后）：')
        for row in item['fineness_counts_after_filter']:
            report_lines.append(f"- {row['fineness']}：{row['kept_rows']:,}")
        report_lines.append('')

    (out_dir / 'drop_7below_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    (out_dir / 'drop_7below_report.md').write_text('\n'.join(report_lines), encoding='utf-8')

    print(f'OUT_DIR={out_dir}')
    print(f'TOTAL_RAW={total_raw}')
    print(f'TOTAL_DROP_7BELOW={total_drop}')
    print(f'TOTAL_KEEP={total_keep}')
    for item in summary:
        print(f"{item['file']} raw={item['raw_rows']} drop={item['dropped_7below_rows']} keep={item['kept_rows']}")


if __name__ == '__main__':
    main()

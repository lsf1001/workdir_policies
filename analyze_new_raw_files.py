import polars as pl
from pathlib import Path

DATA_DIR = Path('/Users/yxb/Hermes/workdir_policies/data_raw')
FILES = [DATA_DIR/'插件同步_截止0514.csv', DATA_DIR/'万机塘_截止0514.csv']
CORE9 = ['purchase_day','brand_name','product_name','memory','color','fineness','version','purchase_amount','purchase_channel']
VALID_FINENESS = ['新机','充新','99新','95新','9新','8新','7新','7新以下']
NULL_STRINGS = ['', ' ', 'NA', 'N/A', 'null', 'NULL', 'None', '<NA>', '未知']

for fp in FILES:
    print('\n' + '='*100)
    print(fp.name)
    df = pl.read_csv(fp, infer_schema_length=10000, ignore_errors=True)
    print(f'rows={df.height:,}, cols={df.width}, columns={df.columns}')
    extra = [c for c in df.columns if c not in CORE9]
    missing = [c for c in CORE9 if c not in df.columns]
    print('extra_cols=', extra, 'missing_core=', missing)
    # normalize string spaces
    str_cols = [c for c,t in zip(df.columns, df.dtypes) if t == pl.String]
    df = df.with_columns([pl.col(c).str.strip_chars().alias(c) for c in str_cols])

    # date parse supports slash and dash
    date_expr = pl.coalesce([
        pl.col('purchase_day').str.strptime(pl.Date, '%Y/%m/%d', strict=False),
        pl.col('purchase_day').str.strptime(pl.Date, '%Y-%m-%d', strict=False),
    ]).alias('_date')
    df = df.with_columns(date_expr)
    print('date_range=', df.select(pl.col('_date').min().alias('date_min'), pl.col('_date').max().alias('date_max')).row(0))
    print('invalid_date=', df.filter(pl.col('_date').is_null()).height)

    # null-ish counts core
    print('\n-- null/blank-ish counts core --')
    for c in CORE9:
        if c not in df.columns: continue
        if df[c].dtype == pl.String:
            n = df.filter(pl.col(c).is_null() | pl.col(c).is_in(NULL_STRINGS)).height
        else:
            n = df.filter(pl.col(c).is_null()).height
        print(f'{c}: {n:,} ({n/df.height:.2%})')

    # distributions
    def show_group(col, n=20):
        if col not in df.columns: return
        print(f'\n-- {col} top {n} --')
        print(df.group_by(col).agg(pl.len().alias('cnt')).sort('cnt', descending=True).head(n))
    for col in ['category_name','brand_name','purchase_channel','fineness','version']:
        show_group(col, 20)

    # fineness invalid
    if 'fineness' in df.columns:
        inv = df.filter(~pl.col('fineness').is_in(VALID_FINENESS) | pl.col('fineness').is_null())
        print('\ninvalid_fineness_rows=', inv.height)
        if inv.height:
            print(inv.group_by('fineness').agg(pl.len().alias('cnt')).sort('cnt', descending=True).head(20))

    # price stats
    if 'purchase_amount' in df.columns:
        print('\n-- price stats --')
        stats = df.select([
            pl.len().alias('rows'),
            pl.col('purchase_amount').null_count().alias('null_price'),
            (pl.col('purchase_amount') <= 0).sum().alias('price_le_0'),
            (pl.col('purchase_amount') <= 1).sum().alias('price_le_1'),
            ((pl.col('purchase_amount') > 1) & (pl.col('purchase_amount') < 100)).sum().alias('price_1_100'),
            (pl.col('purchase_amount') > 20000).sum().alias('price_gt_20000'),
            pl.col('purchase_amount').min().alias('min'),
            pl.col('purchase_amount').quantile(0.01).alias('p01'),
            pl.col('purchase_amount').quantile(0.05).alias('p05'),
            pl.col('purchase_amount').median().alias('median'),
            pl.col('purchase_amount').quantile(0.95).alias('p95'),
            pl.col('purchase_amount').quantile(0.99).alias('p99'),
            pl.col('purchase_amount').max().alias('max'),
            pl.col('purchase_amount').mean().alias('mean'),
        ])
        print(stats)
        print('\n-- high price top 30 --')
        cols = [c for c in ['purchase_day','brand_name','product_name','memory','fineness','version','purchase_amount','purchase_channel'] if c in df.columns]
        print(df.sort('purchase_amount', descending=True).select(cols).head(30))

    # duplicates core9
    present_core = [c for c in CORE9 if c in df.columns]
    dup = df.height - df.unique(subset=present_core).height
    print('\nduplicate_core9_rows=', f'{dup:,}', f'({dup/df.height:.2%})')

    # category issues
    if 'category_name' in df.columns:
        non_phone = df.filter(pl.col('category_name')!='手机').height
        print('non_phone_rows=', non_phone)

    # sample suspicious color/version strings
    if 'color' in df.columns:
        print('\n-- suspicious color samples --')
        sus = df.filter(
            pl.col('color').is_null() | pl.col('color').is_in(NULL_STRINGS) |
            pl.col('color').str.contains(r'\d|\||保修|国行|版|A\d|<|>|无锁|三网')
        )
        print('suspicious_color_rows=', sus.height)
        if sus.height:
            print(sus.select([c for c in ['product_name','memory','color','version','fineness','purchase_amount'] if c in df.columns]).head(20))

    # by brand price summary
    print('\n-- brand summary --')
    print(df.group_by('brand_name').agg([
        pl.len().alias('rows'),
        pl.col('purchase_amount').median().alias('median_price'),
        pl.col('purchase_amount').quantile(0.99).alias('p99_price'),
        pl.col('product_name').n_unique().alias('n_product'),
    ]).sort('rows', descending=True))

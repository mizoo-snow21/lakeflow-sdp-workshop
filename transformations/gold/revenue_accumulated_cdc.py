# このファイルはワークショップの応用演習で使用します
# 蓄積型テーブルをAUTO CDC（APPLY CHANGES INTO）でSDP化するパターンの実装例
#
# AUTO CDCは「行レベルの変更イベント」をマージする仕組みです。
# ソースは集計結果ではなく、変更イベント（CDFライクなレコード）を
# ストリーミングで供給する必要があります。

from pyspark import pipelines as dp

# パイプラインのconfigurationから取得
project_name = spark.conf.get("project_name", "default")
catalog_name = spark.conf.get("catalog_name")
schema_name = spark.conf.get("schema_name")
volume_name = spark.conf.get("volume_name", "raw_data")

# Volumeパス: /Volumes/<catalog>/<schema>/<volume>/サブディレクトリ
revenue_events_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/revenue_events/"

# ソースビュー: Volumeに配置されたCSV（変更イベント）をストリーミングで読み込む
# CSVには project_name, subcategory, sum_revenue, updated_at が含まれる想定
# schemaHintsでupdated_atをTIMESTAMP型に明示し、sequence_byの順序比較を正しく行う
@dp.view(name="revenue_change_events")
def revenue_change_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", "updated_at TIMESTAMP")
        .load(revenue_events_path)
    )


# 蓄積型テーブル: AUTO CDCで案件単位のマージを実現
# project_name + subcategory の複合キーで、同じキーのレコードは最新値で上書き（SCD Type 1）
dp.create_streaming_table(name="revenue_accumulated")

dp.create_auto_cdc_flow(
    name="revenue_accumulated_cdc",
    target="revenue_accumulated",
    source="revenue_change_events",
    keys=["project_name", "subcategory"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
)

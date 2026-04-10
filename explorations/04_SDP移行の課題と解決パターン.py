# Databricks notebook source
# MAGIC %md
# MAGIC # SDP移行の課題と解決パターン（応用）
# MAGIC
# MAGIC 本ノートでは、命令型PySparkノートを **Spark Declarative Pipelines (SDP)** に移行する際に実務で出やすい論点を3つ取り上げます。前提として、bronze / silver / gold のメダリオンと SDP の基本は既に学習済みとします。
# MAGIC
# MAGIC | # | 課題 | 一言でいうと |
# MAGIC |---|------|--------------|
# MAGIC | 1 | **蓄積型テーブル**と SDP の相性 | ノートでやっていた `DELETE` + `INSERT` の「都度フル差し替え」が、SDP の宣言的モデルと噛み合わない |
# MAGIC | 2 | **パラメータ渡し** | JSON / CSV から動的に読む値を、パイプラインの `${}` 置換だけで表現しきれない |
# MAGIC | 3 | **権限の分離** | 本番カタログは参照のみ、書き込みは別カタログ／別プリンシパルにしたい |
# MAGIC
# MAGIC 各課題に対し、パターン別の解決策と、この後のハンズオン演習へつながるポイントを整理します。

# COMMAND ----------

# MAGIC %md
# MAGIC ## 課題1: 蓄積型テーブルと SDP の相性問題
# MAGIC
# MAGIC 銀・金レイヤーでよくある **「案件（プロジェクト）ごとに履歴を積み上げる」** テーブルは、ノートブックでは次のような手続きで実装されがちです。
# MAGIC
# MAGIC 1. あるキー（例: `project_id`）について既存行を `DELETE`
# MAGIC 2. 同じキーで新しい内容を `INSERT`
# MAGIC
# MAGIC これは **ジョブを再実行したときに同じ結果になる** ようにするための定番パターンですが、SDP は **宣言的な変換定義** を前提とします。パイプライン定義の中で「このテーブルだけ都度 `DELETE` してから `INSERT`」と手続き的に書くことは、モデルの外に出やすく、チェックポイントや増分処理の前提とも衝突しやすいです。
# MAGIC
# MAGIC SDP 側で検討する **書き込みの単位** を、次のように整理すると議論がしやすくなります。
# MAGIC
# MAGIC | 仕組み | 主な用途 | 蓄積型（案件単位で積む）との向き不向き |
# MAGIC |--------|----------|--------------------------------------|
# MAGIC | **MATERIALIZED VIEW** | 宣言的な変換・集計結果の物化 | 定義に従って再計算される。**手続き的な DELETE/INSERT 置き換え** は表現しにくい |
# MAGIC | **STREAMING TABLE** | ストリーミングのシンク（増分の受け皿） | ストリームとしての追記・更新には強い。蓄積の **ビジネスルールが手続き的** だと別パターンと組み合わせたくなる |
# MAGIC | **APPLY CHANGES INTO**（Auto CDC 等） | 行レベル変更をキーでマージ（SCD） | **変更イベントがストリーミングで来る** のが前提。集計結果だけ流すのとは相性を要検討 |
# MAGIC | **SET**（`spark.conf` / パイプライン `configuration`） | 実行時パラメータ・接続先の切り替え | **データそのものの蓄積** ではなく、挙動の切り替え用 |
# MAGIC
# MAGIC つまり「ノートの DELETE + INSERT でなんとかしていた蓄積」をそのまま SDP に持ち込むと摩擦が出やすく、**データの持ち方**（イベント化・パイプライン分割・ハイブリッド）を検討する必要があります。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決パターン A: AUTO CDC（行レベルイベント + ストリーミングソース）
# MAGIC
# MAGIC **要点:** `create_auto_cdc_flow` のソースは **バッチの `spark.read.table()` ではなく、ストリーミング**（例: Auto Loader の `cloudFiles`）である必要があります。ソースは **行レベルの変更イベント**（挿入・更新・削除の意味を持つ列を含む）であり、**`groupBy` / `agg` で集めた結果だけ** を流すと、ストリーミングの制約や CDC の前提と合わない場合があります。
# MAGIC
# MAGIC Volume 上の CSV を **4階層パス**（`/Volumes/<catalog>/<schema>/<volume>/サブディレクトリ/`）に置き、`updated_at` を **`schemaHints` で TIMESTAMP** と明示します。
# MAGIC
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC catalog_name = spark.conf.get("catalog_name")
# MAGIC schema_name = spark.conf.get("schema_name")
# MAGIC volume_name = spark.conf.get("volume_name", "raw_data")
# MAGIC events_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/revenue_events/"
# MAGIC
# MAGIC @dp.view(name="revenue_change_events")
# MAGIC def revenue_change_events():
# MAGIC     return (
# MAGIC         spark.readStream.format("cloudFiles")
# MAGIC         .option("cloudFiles.format", "csv")
# MAGIC         .option("cloudFiles.inferColumnTypes", "true")
# MAGIC         .option("cloudFiles.schemaHints", "updated_at TIMESTAMP")
# MAGIC         .load(events_path)
# MAGIC     )
# MAGIC
# MAGIC dp.create_streaming_table(name="revenue_accumulated")
# MAGIC
# MAGIC dp.create_auto_cdc_flow(
# MAGIC     name="revenue_accumulated_cdc",
# MAGIC     target="revenue_accumulated",
# MAGIC     source="revenue_change_events",
# MAGIC     keys=["project_name", "subcategory"],
# MAGIC     sequence_by="updated_at",
# MAGIC     stored_as_scd_type=1,
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC - **`catalog_name` / `schema_name` / `volume_name`** はいずれも **Volume パス文字列の生成に使用** しています（未使用の `spark.conf.get` を置かない）。
# MAGIC - 参照実装: `transformations/bronze/ingest_users.py`（`cloudFiles` + `create_auto_cdc_flow`）。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決パターン B: パイプライン分離 + 下流で UNION
# MAGIC
# MAGIC 案件（プロジェクト）ごとに **SDP パイプラインを分ける** ことで、宣言的な変換の境界を揃えます。横断集計が必要なら、下流に **単一の `MATERIALIZED VIEW`** を置き、そこで `UNION ALL` して集約します。
# MAGIC
# MAGIC ```python
# MAGIC # 各プロジェクトのパイプラインがそれぞれ
# MAGIC #   catalog.schema.proj_a_revenue_staging などを出力したうえで、
# MAGIC # 集約用パイプラインだけが参照する例（イメージ）
# MAGIC
# MAGIC @dp.materialized_view(name="revenue_all_projects")
# MAGIC def revenue_all_projects():
# MAGIC     a = spark.read.table("catalog.schema.proj_a_revenue_staging")
# MAGIC     b = spark.read.table("catalog.schema.proj_b_revenue_staging")
# MAGIC     return a.unionByName(b)
# MAGIC ```
# MAGIC
# MAGIC プロジェクト数が増えるほど **パイプラインとテーブル管理のオーバーヘッド** が増える点はトレードオフです。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決パターン C: ハイブリッド（推奨シーンあり）— SDP で変換、蓄積は命令型ジョブ
# MAGIC
# MAGIC - **SDP** で銀〜金までの **宣言的変換**（例: サブカテゴリ別売上 MV）を作る。
# MAGIC - **ワークフロー上の別タスク**（またはジョブ）で、その結果を **プロジェクト単位に `DELETE` + `INSERT`** して蓄積テーブルを更新する。
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart LR
# MAGIC   subgraph sdp[SdpPipeline]
# MAGIC     B[Bronze/Silver] --> G[Gold MV 例: revenue_by_subcategory]
# MAGIC   end
# MAGIC   G --> J[Imperative Job]
# MAGIC   J --> A[(Accumulated Table)]
# MAGIC ```
# MAGIC
# MAGIC **ワークフロー上の順序:** 先に SDP パイプライン実行（金レイヤーまで完了）→ 続けて蓄積用ジョブ。これにより **参照する MV が最新** になってから `DELETE`/`INSERT` します。

# COMMAND ----------

# MAGIC %md
# MAGIC ### パターン A / B / C の比較
# MAGIC
# MAGIC | 観点 | A: AUTO CDC | B: パイプライン分離 + UNION | C: ハイブリッド |
# MAGIC |------|-------------|-----------------------------|----------------|
# MAGIC | **SDP への寄せ方** | 高（蓄積も宣言的フローに載せる） | 高（境界をプロジェクト単位で分ける） | 中（蓄積はジョブ側） |
# MAGIC | **既存ノートの手続きとの差分** | ソースを **イベントストリーム** に作り替える必要 | テーブル分割・パイプライン数増 | **DELETE/INSERT はそのまま** 使いやすい |
# MAGIC | **運用の複雑さ** | ストリーム・ファイル配置・シーケンス列の管理 | マルチパイプライン運用 | ワークフローで **順序制御** が必要 |
# MAGIC | **向いている場面** | 行レベル変更が既に or これから取れる | プロジェクト境界が明確でチームも分かれる | 既存の蓄積ロジックを短期で残したい |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 課題2: パラメータの受け渡し
# MAGIC
# MAGIC ノートブックでは JSON や CSV を読み、実行時に辞書のようにパラメータを組み立てることがよくあります。一方 SDP の **パラメータ置換 `${...}`** は、主に **ジョブ／パイプライン起動時のスカラー値** に向いており、**複雑な JSON や可変長リストだけ** を置換で表現しようとすると窮屈になります。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決: パラメータテーブル（Delta に格納し、SDP から参照）
# MAGIC
# MAGIC 設定本体を **Delta テーブル** に載せ、SDP の Python 定義内で `spark.read.table(...)` または `spark.sql("SELECT ...")` して **DataFrame として結合** します。ワークショップでは後の演習で **冪等な `MERGE INTO`** による投入例を扱います。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決: CSV のコードリストを Delta テーブル化して JOIN
# MAGIC
# MAGIC JAN コードや店舗リストなど、**マスタ性のリスト** は CSV のままではなく **テーブル化** し、SDP 上の変換では **`JOIN`** で解決するのが扱いやすいです（権限と更新頻度のポリシーに合わせてスキーマを分ける）。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 解決: パイプライン `configuration` と `spark.conf.get`
# MAGIC
# MAGIC 単純なスカラー（カタログ名、スキーマ名、しきい値など）は **`spark.conf.get`** で読み、パス生成や `LIMIT` に使います。`get` した値は **必ずコード内で使用** し、未使用変数を置かないようにします。
# MAGIC
# MAGIC | 渡したいもの | おすすめ | 補足 |
# MAGIC |--------------|----------|------|
# MAGIC | カタログ／スキーマ／Volume 名 | `configuration` + `spark.conf.get` | パス・テーブル名の組み立てに使う |
# MAGIC | 複雑な JSON・可変長パラメータ | **パラメータテーブル** | `MERGE` / `UPSERT` で更新 |
# MAGIC | コードリスト | **Delta テーブル** | `JOIN` で正規化 |
# MAGIC
# MAGIC ```python
# MAGIC catalog_name = spark.conf.get("catalog_name")
# MAGIC schema_name = spark.conf.get("schema_name")
# MAGIC row_limit = int(spark.conf.get("workshop.preview_row_limit", "100"))
# MAGIC preview_df = spark.sql(
# MAGIC     f"SELECT * FROM {catalog_name}.{schema_name}.revenue_by_subcategory LIMIT {row_limit}"
# MAGIC )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 課題3: 書き込み権限の分離（本番カタログは読み取り専用）
# MAGIC
# MAGIC 本番の **プロダクションカタログ** を広く共有しつつ、**書き込みは開発／ステージング側カタログ** に限定したい、という要件はよくあります。SDP では **参照するソースと書き込み先のカタログを分ける** 設計と、**プリンシパルに応じた GRANT** の組み合わせが鍵になります。

# COMMAND ----------

# MAGIC %md
# MAGIC ### 実装のヒント: パイプライン YAML・GRANT・Asset Bundle の環境分離
# MAGIC
# MAGIC - **パイプライン定義（YAML）** で、入力が参照する **ソース・カタログ** と、SDP の出力先 **ターゲット・カタログ／スキーマ** を明確に分ける。
# MAGIC - **Unity Catalog** では、パイプライン実行ロールに対して `SELECT` のみ本番に付与し、書き込み先の開発カタログに `CREATE` / `MODIFY` を付与する、といった **最小権限** を検討する。
# MAGIC - **Databricks Asset Bundles** では **ターゲット環境（dev / staging / prod）ごとに** 変数ファイルを分け、同じリポジトリでも **接続先カタログ** が切り替わるようにする。
# MAGIC
# MAGIC 具体的な GRANT 文は組織のセキュリティポリシーに従ってください。ここでは **「読み取りと書き込みでカタログを分離する」** という設計方針が、SDP 移行の権限議論の出発点になります。

# COMMAND ----------

# MAGIC %md
# MAGIC ## まとめ: 判断の流れとディスカッションの観点
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart TD
# MAGIC   Q[蓄積やパラメータで悩む] --> P{行レベル変更をストリームで渡せる?}
# MAGIC   P -->|yes| A[AUTO CDC や APPLY CHANGES を検討]
# MAGIC   P -->|no| H[ハイブリッド: SDP + 命令型ジョブ]
# MAGIC   Q --> R{パラメータはスカラーだけ?}
# MAGIC   R -->|yes| C[spark.conf / configuration]
# MAGIC   R -->|no| T[パラメータテーブルやマスタ JOIN]
# MAGIC   Q --> W{本番は読み取りのみ?}
# MAGIC   W -->|yes| U[ソース/ターゲットカタログ分離 + GRANT]
# MAGIC ```
# MAGIC
# MAGIC **ワークショップで議論しやすい論点:**
# MAGIC - 蓄積を **イベント化** できない場合、AUTO CDC は現実的か。
# MAGIC - パイプラインを分けたときの **運用コスト**（デプロイ、監視、障害時の切り分け）。
# MAGIC - ハイブリッドにしたとき **ワークフローの SLO**（SDP 完了から蓄積ジョブまでの遅延）。
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## ハンズオン演習の前提
# MAGIC
# MAGIC 以下の演習は **基本編（00〜03 + パイプライン構築）を完了済み** であることが前提です。
# MAGIC
# MAGIC **確認チェックリスト:**
# MAGIC - [ ] `00_環境設定` でカタログ名・スキーマ名を設定済み
# MAGIC - [ ] `01_初期データ生成` でサンプルデータを Volume に配置済み
# MAGIC - [ ] SDP パイプラインをデプロイ・実行し、以下のテーブルが作成済み:
# MAGIC   - `transactions`（bronze: 販売履歴）
# MAGIC   - `users`（bronze: 顧客マスター）
# MAGIC   - `products`（bronze: 商品マスター）
# MAGIC   - `transactions_enriched`（silver: マスター結合済み販売履歴）
# MAGIC   - **`revenue_by_subcategory`**（gold: サブカテゴリ別売上 ← 演習2で使用）
# MAGIC   - `revenue_by_user_segment`（gold: セグメント別売上）
# MAGIC
# MAGIC テーブルの存在は以下で確認できます:
# MAGIC ```sql
# MAGIC SELECT table_name FROM information_schema.tables
# MAGIC WHERE table_catalog = '<CATALOG_NAME>' AND table_schema = '<SCHEMA_NAME>'
# MAGIC ```

# COMMAND ----------

# MAGIC %run ./00_環境設定

# COMMAND ----------

# MAGIC %md
# MAGIC ## 演習1: パラメータテーブル
# MAGIC
# MAGIC `workshop_pipeline_params` テーブルを作成し、**`MERGE INTO`** でキー単位に冪等に upsert します（ワークショップで何度実行しても同じ内容に収束させる）。`INSERT INTO` だけだと再実行で重複しやすいため、`MERGE` を使います。

# COMMAND ----------

param_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.workshop_pipeline_params"

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {param_table} (
  param_key STRING,
  param_value STRING
)
USING DELTA
"""
)

spark.sql(
    f"""
MERGE INTO {param_table} AS t
USING (
  SELECT 'discount_campaign' AS param_key, 'spring_2026' AS param_value
  UNION ALL
  SELECT 'report_timezone' AS param_key, 'Asia/Tokyo' AS param_value
) AS s
ON t.param_key = s.param_key
WHEN MATCHED THEN UPDATE SET param_value = s.param_value
WHEN NOT MATCHED THEN INSERT (param_key, param_value) VALUES (s.param_key, s.param_value)
"""
)

display(spark.table(param_table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 演習2: ハイブリッド構成のデモ（ステージング読み取り → 蓄積）
# MAGIC
# MAGIC パターン **C（ハイブリッド）** を体験します。SDP が出力した **`revenue_by_subcategory`** を読み、プロジェクト名を付与したうえで **蓄積テーブル** に反映します。
# MAGIC
# MAGIC **冪等性:** 同じ `project_name` について先に `DELETE` してから `INSERT` するため、**ノートを再実行してもそのプロジェクト分の行が二重に積まれません**（DELETE で既存分を消してから挿入する）。

# COMMAND ----------

# DBTITLE 1,演習2-1: ステージング（revenue_by_subcategory）を読み、project_name を付与
from pyspark.sql.functions import lit

project_name = "sdp_migration_workshop"

staging_df = spark.table(f"{CATALOG_NAME}.{SCHEMA_NAME}.revenue_by_subcategory").withColumn(
    "project_name", lit(project_name)
)

display(staging_df.limit(10))

# COMMAND ----------

# DBTITLE 1,演習2-2: 蓄積テーブルへ DELETE + INSERT
accumulated_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.revenue_accumulated_hybrid_demo"

spark.sql(
    f"""
CREATE TABLE IF NOT EXISTS {accumulated_table} (
  project_name STRING,
  subcategory STRING,
  sum_revenue DOUBLE
)
USING DELTA
"""
)

spark.sql(
    f"DELETE FROM {accumulated_table} WHERE project_name = '{project_name}'"
)

(
    staging_df.select("project_name", "subcategory", "sum_revenue")
    .write.mode("append")
    .insertInto(accumulated_table)
)

display(spark.table(accumulated_table).filter(f"project_name = '{project_name}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 演習3: AUTO CDC を自分の手で追う（参照ファイル）
# MAGIC
# MAGIC 実際の SDP コードでは、次のファイルを **読み比べ** してください。
# MAGIC
# MAGIC - `transformations/gold/revenue_accumulated_cdc.py` — **Auto Loader（`spark.readStream.format("cloudFiles")`）** をソースにした AUTO CDC の構成例（`updated_at` の `schemaHints` あり）。
# MAGIC - `transformations/bronze/ingest_users.py` — 既存の **`create_auto_cdc_flow`** と Volume パスのつながり。
# MAGIC
# MAGIC 演習3に追加のコードセルはありません。リポジトリ上のパイプライン定義を開き、本ノートの **パターン A** の説明と対応関係を確認してください。

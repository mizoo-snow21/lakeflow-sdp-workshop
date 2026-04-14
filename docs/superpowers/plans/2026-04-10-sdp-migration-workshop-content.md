# SDP移行の課題と解決パターン ワークショップ教材 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** lakeflow-sdp-workshop リポジトリに、命令型PySpark→SDP移行で直面する3つの課題（蓄積型テーブル、パラメータ渡し、権限分離）とその解決パターンを学ぶ応用演習教材を追加する。

**Architecture:** 既存ワークショップの `explorations/` に教材ノートブック（Databricks notebook source形式の.py）を1ファイル、`transformations/gold/` にAUTO CDC実装例を1ファイル追加し、README.mdを更新する。教材ノートブックは解説（`# MAGIC %md`）と実行可能な演習セル（`# COMMAND ----------`区切り）で構成する。

**Tech Stack:** PySpark, Spark Declarative Pipelines (`pyspark.pipelines`), Databricks notebook source format, Unity Catalog, Auto Loader (cloudFiles)

---

## Background: 前回の試行で見つかった実装上の問題

前回このタスクを直接実装した際に以下の問題が見つかっている。Cursorへの指示にこれらを反映すること。

1. **AUTO CDCのソースはストリーミング必須** — `spark.read.table()`（バッチ）はAUTO CDCのソースにできない。`cloudFiles`等のストリーミング読み込みが必要。
2. **集計済みデータにAUTO CDCは不適合** — `.groupBy().agg()`はストリーミングDataFrameでは使えない。AUTO CDCは行レベルの変更イベントをマージする仕組み。ソースは個別レコード。
3. **`lit`のimport漏れ** — 演習セルで`pyspark.sql.functions.lit`を使う場合、そのセル内でimportが必要。
4. **INSERTの冪等性** — ワークショップは何度も実行されるため、INSERT文はMERGEに置き換えて重複を防ぐ。
5. **未使用変数** — `spark.conf.get()`で取得した変数は実際に使用すること。

## File Structure

| Action | Path | Responsibility |
|--------|------|---------------|
| Create | `explorations/04_SDP移行の課題と解決パターン.py` | 課題解説 + 3つの演習（パラメータテーブル、ハイブリッド構成、AUTO CDC誘導） |
| Create | `transformations/gold/revenue_accumulated_cdc.py` | AUTO CDCによる蓄積型テーブルのSDP実装例（cloudFilesストリーミングソース） |
| Modify | `README.md` | 応用演習セクションの追加 |

---

### Task 1: 教材ノートブック `explorations/04_SDP移行の課題と解決パターン.py`

**Files:**
- Create: `explorations/04_SDP移行の課題と解決パターン.py`

このファイルはDatabricksノートブックソース形式（`# Databricks notebook source`ヘッダ、`# MAGIC %md`でMarkdown、`# COMMAND ----------`でセル区切り）で作成する。

- [ ] **Step 1: ファイル作成**

以下の構成でノートブックを作成する:

**セル構成:**

1. タイトル・背景説明（%md）— 3つの課題の概要テーブル
2. 課題1: 蓄積型テーブルとSDPの相性問題（%md）— 問題説明、DELETE/INSERTが使えない理由、SDPの4つの書き込み操作の比較表
3. 解決パターンA: AUTO CDC（%md）— `cloudFiles`ストリーミング読み込み→`create_auto_cdc_flow`の実装例。**注意: ソースは必ずストリーミング（`spark.readStream.format("cloudFiles")`）、集計ではなく行レベルのレコード**
4. 解決パターンB: パイプライン分離（%md）— 案件ごとの独立パイプライン + 下流UNION集約の構成図・コード例
5. 解決パターンC: ハイブリッド構成（%md）— SDP（ステージング生成）+ 命令型ジョブ（DELETE/INSERT蓄積）のアーキテクチャ図・Workflow順序制御
6. パターン比較表（%md）— A/B/Cの移行度・既存設計変更・運用複雑さ・おすすめ場面
7. 課題2: パラメータの受け渡し（%md）— JSON/CSVからの動的パラメータ問題
8. 解決パターン1: パラメータテーブル化（%md）— DeltaテーブルにJSON内容を格納、SDPからSQLで参照
9. 解決パターン2: CSVリストのDeltaテーブル化（%md）— JANコードリスト等をテーブル化してJOIN
10. 解決パターン3: パイプラインconfiguration（%md）— `spark.conf.get()`での単純値渡し、使い分け表
11. 課題3: 書き込み権限の分離（%md）— 読み書き分離アーキテクチャ図
12. 権限の実装方法（%md）— パイプラインYAML設定、Unity Catalog GRANT文、Asset Bundle環境分離
13. まとめ: 判断フローチャート + 研修質問ポイント（%md）
14. ハンズオン演習の前提説明（%md）
15. `%run ./00_環境設定`（コードセル）
16. 演習1: パラメータテーブル作成（%md + コードセル）— `CREATE TABLE IF NOT EXISTS` + `MERGE INTO`（冪等）
17. 演習2: ハイブリッド構成体験（%md + コードセル2つ）— **`from pyspark.sql.functions import lit`をimport**、`revenue_by_subcategory`読み取り→蓄積テーブルにDELETE/INSERT。**注意: DELETE/INSERTは「ハイブリッド構成の本番運用パターンを体験する」演習であり、冪等性は蓄積ロジック自体がDELETE→INSERT の順序で担保している（DELETEで既存データを消してからINSERTするため、再実行しても重複しない）。演習のマークダウンでこの点を明記する。**
18. 演習3: AUTO CDCパターン誘導（%md）— `transformations/gold/revenue_accumulated_cdc.py`への参照と`ingest_users.py`をヒントとして提示

**コード上の注意点（必ず守る）:**
- 演習1のパラメータ投入: `INSERT INTO`ではなく`MERGE INTO`で冪等にする
- 演習2: セル先頭に`from pyspark.sql.functions import lit`を書く
- マークダウン内のAUTO CDC例: ソースは`spark.readStream.format("cloudFiles")`を使い、集計（groupBy）は入れない
- すべてのコード例で`spark.conf.get()`で取得した変数は実際に使用する

- [ ] **Step 2: 構文確認**

ファイルを開き、以下を確認する:
- 1行目が`# Databricks notebook source`であること
- すべてのMarkdownセルが`# MAGIC %md`で始まること
- セル区切りが`# COMMAND ----------`であること
- 既存ノートブック（`explorations/01_初期データ生成.py`）と同じ形式であること

- [ ] **Step 3: Commit**

```bash
git add "explorations/04_SDP移行の課題と解決パターン.py"
git commit -m "feat: SDP移行の課題と解決パターン教材ノートブック追加"
```

---

### Task 2: AUTO CDC実装例 `transformations/gold/revenue_accumulated_cdc.py`

**Files:**
- Create: `transformations/gold/revenue_accumulated_cdc.py`

このファイルはSDPパイプラインファイル（通常のPython、ノートブック形式ではない）。既存の`transformations/gold/revenue_by_subcategory.py`と同じ形式で作成する。

- [ ] **Step 1: ファイル作成**

以下の仕様で作成する:

```python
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
```

**チェックポイント:**
- `from pyspark.sql import functions as F`は使っていないのでimportしない
- `catalog_name`, `schema_name`, `volume_name`はVolumeパス構築に使用されている（未使用変数なし）
- Volumeパスは `/Volumes/<catalog>/<schema>/<volume>/サブディレクトリ` の正しい4階層
- `schemaHints`で`updated_at`を`TIMESTAMP`型に明示し、`sequence_by`の順序比較が文字列ではなくタイムスタンプで行われることを保証
- ソースは`spark.readStream.format("cloudFiles")`（ストリーミング）
- 集計（groupBy/agg）はソースビュー内に存在しない

- [ ] **Step 2: 既存パイプラインファイルとの整合性確認**

既存ファイル（`transformations/gold/revenue_by_subcategory.py`、`transformations/bronze/ingest_users.py`）と比較し、import文やAPI呼び出しパターンが一貫していることを確認する。

- [ ] **Step 3: Commit**

```bash
git add transformations/gold/revenue_accumulated_cdc.py
git commit -m "feat: AUTO CDCによる蓄積型テーブル実装例を追加"
```

---

### Task 3: README.md 更新

**Files:**
- Modify: `README.md`

- [ ] **Step 1: README更新**

既存の1行説明の後に、以下のセクションを追加する:

- 「コンテンツ構成」セクション
  - 「基本演習」テーブル: 既存の`explorations/`ファイル一覧
  - 「パイプライン」テーブル: `transformations/`の各レイヤーのファイル一覧
  - 「応用演習: 命令型コードのSDP移行」テーブル: Task 1, 2で追加したファイル
  - 応用演習で扱う3つの課題の箇条書き

既存の1行目（`# Lakeflow SDP Workshop ハンズオンコンテンツ`）と2行目の説明は変更しない。

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs: README.mdにコンテンツ構成セクション追加"
```

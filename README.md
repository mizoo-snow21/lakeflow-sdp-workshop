# Lakeflow SDP Workshop ハンズオンコンテンツ

このレポジトリはLakeflow SDP Workshopのハンズオンで使用するコードをまとめたものです。

## デモの流れ

### 基本編: SDP の基本を学ぶ

#### Step 1: 環境準備
1. `explorations/00_環境設定.ipynb` を実行してカタログ・スキーマ・Volumeを作成する

#### Step 2: 初期データ投入
2. `explorations/01_初期データ生成.py` を実行してサンプルデータを Volume に配置する
   - `raw_data/users/` — 顧客マスター（CDC形式）
   - `raw_data/transactions_east/` / `raw_data/transactions_west/` — 販売履歴CSV
   - `{catalog}.{schema}.products_source` — 商品マスターテーブル

#### Step 3: SDPパイプラインを作成する（UI操作）
3. Databricks UI で「Lakeflow Declarative Pipeline」を新規作成する
   - **ソースファイル:** `transformations/` 配下のすべてのファイルを追加
     ```
     transformations/bronze/ingest_transactions.py
     transformations/bronze/ingest_users.py
     transformations/bronze/ingest_products.py
     transformations/silver/enrich_transactions.py
     transformations/gold/revenue_by_subcategory.py
     transformations/gold/revenue_by_user_segment.py
     ```
   - **Configuration（必須）:**
     | キー | 値の例 |
     |------|--------|
     | `catalog_name` | `my_catalog` |
     | `schema_name` | `my_schema` |

#### Step 4: パイプラインを初回実行
4. パイプラインを Full Refresh で実行し、Bronze → Silver → Gold のテーブルが作成されることを確認する
   - `transactions`（Append Flow × 2ソース）
   - `users`（Auto CDC / SCD Type 1）
   - `products`（Materialized View）
   - `transactions_enriched`（マスター結合）
   - `revenue_by_subcategory` / `revenue_by_user_segment`（集計）

#### Step 5: 増分取り込みを体験
5. `explorations/02_不正データ追加.py` を実行してデータ品質NG のデータを Volume に追加する
6. パイプラインを再実行（差分のみ取り込まれる）
7. `explorations/03_正常データ追加.py` を実行して正常データを追加し、再度パイプラインを実行する

---

### 応用編: 実務での SDP 移行課題を学ぶ

> **前提:** 基本編のパイプラインが正常に動作し、`revenue_by_subcategory` テーブルが作成済みであること。

8. `explorations/04_SDP移行の課題と解決パターン.py` を実行して、命令型コードを SDP に移行する際の3つの課題と解決策を学ぶ
   1. **蓄積型テーブルとSDPの相性問題** — DELETE/INSERTパターンのSDP化（AUTO CDC / ハイブリッド構成）
   2. **パラメータの受け渡し方法** — JSON/CSVの動的パラメータをSDPに渡す設計
   3. **書き込み権限の分離** — 読み取り専用カタログとSDP出力先の権限設計

## コンテンツ構成

### 基本演習
| ファイル | 内容 |
|---------|------|
| `explorations/00_環境設定.ipynb` | カタログ・スキーマ・ボリュームの初期設定 |
| `explorations/01_初期データ生成.py` | 顧客・商品・販売履歴のサンプルデータ生成 |
| `explorations/02_不正データ追加.py` | データ品質チェック用の不正データ投入 |
| `explorations/03_正常データ追加.py` | 追加データの投入（増分取り込みの検証用） |
| `explorations/99_サンプルデータ全削除.ipynb` | 環境クリーンアップ |

### パイプライン（`transformations/`）
| レイヤー | ファイル | 内容 |
|---------|---------|------|
| bronze | `ingest_transactions.py` | 販売履歴の取り込み（東西エリアのAppend Flow） |
| bronze | `ingest_users.py` | 顧客マスターのAuto CDC取り込み（SCD Type 1） |
| bronze | `ingest_products.py` | 商品マスターのMATERIALIZED VIEW |
| silver | `enrich_transactions.py` | 販売履歴にマスターを結合 |
| gold | `revenue_by_subcategory.py` | サブカテゴリ別売上集計 |
| gold | `revenue_by_user_segment.py` | ユーザーセグメント別売上集計 |

### 応用演習: 命令型コードのSDP移行
| ファイル | 内容 |
|---------|------|
| `explorations/04_SDP移行の課題と解決パターン.py` | 命令型PySpark→SDP移行で直面する3つの課題と解決パターン |
| `transformations/gold/revenue_accumulated_cdc.py` | AUTO CDCによる蓄積型テーブルのSDP化実装例 |

**応用演習で扱う課題:**
1. **蓄積型テーブルとSDPの相性問題** — DELETE/INSERTパターンのSDP化（AUTO CDC / ハイブリッド構成）
2. **パラメータの受け渡し方法** — JSON/CSVの動的パラメータをSDPに渡す設計
3. **書き込み権限の分離** — 読み取り専用カタログとSDP出力先の権限設計

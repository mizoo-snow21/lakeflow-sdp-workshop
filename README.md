# Lakeflow SDP Workshop ハンズオンコンテンツ

このレポジトリはLakeflow SDP Workshopのハンズオンで使用するコードをまとめたものです。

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

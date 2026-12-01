# kick-summary-blog

Kick の長時間配信アーカイブ（約10時間）から、タイムスタンプ付きの日本語ブログ記事を自動で作る。

## 全体像

1. Kick アーカイブの URL を入れる（GitHub Actions の手動実行、または Space のコントロールパネルから）
2. yt-dlp で音声だけ取り出し、ffmpeg で30分ごとの MP3 に分割（無音区間の検出つき）
3. Gemini で各区間を分析し、出来事リストを作る
4. 構成作家（アウトライン）→ 編集者（記事本文）の2段階で Markdown 記事を執筆
5. `articles/YYYYMMDD_HHMMSS.md` として main ブランチにコミット

重い処理はすべて GitHub Actions で動かす。Muse は Space（コントロールパネル）の見た目だけを受け持つ。

## 使い方

GitHub の Actions タブ → 左の「Summarize Kick archive」→「Run workflow」→ `kick_url` に Kick アーカイブの URL を入れて実行する。`model` と `chunk_model` は初期値のままでよい。

## モデルと無料枠

Gemini Developer API（Google AI Studio）の無料枠で動かす。1日あたりの制限はモデルごとで、10時間配信は区間解析だけで約20回かかるため、モデルを使い分けている。

| 用途 | モデル | 1日あたりの目安 |
| --- | --- | --- |
| 区間解析（約20回） | gemini-3.5-flash-lite | 約500回 |
| 構成・記事執筆（2回） | gemini-3.8-flash | 約20回 |

`gemini-2.5-flash` は使わない（廃止され、3.5-flash-lite に振り替えられるため）。

## 構成

- `scripts/summarize.py` — 要約パイプライン本体
- `scripts/requirements.txt` — Python 依存関係（google-genai）
- `.github/workflows/summarize.yml` — Actions ワークフロー（workflow_dispatch）
- Space「Kick Summary Blog」— 実行・状態確認・記事閲覧のコントロールパネル

## 進捗（2026-12-02 時点）

- [x] GCP プロジェクト `kick-summary-blog` 作成、課金リンク、Vertex AI API 有効化
- [x] Gemini API キー作成、GitHub Secrets（`GEMINI_API_KEY`）に登録
- [x] リポジトリ作成、スクリプト・ワークフロー配置
- [x] Space コントロールパネル作成
- [x] 初回実行（#1、2026-12-02 01:09 JST 開始）→ 01:26 JST に失敗（約17分）。原因は Gemini API のプリペイドクレジット枯渇（402 RESOURCE_EXHAUSTED）。ダウンロード・変換は成功していた（配信 2時間15分、5区間）
- [x] AI Studio の課金を確認（2026-12-02）：kick-summary-blog は「前払いが必要」状態で残高 0。$300 の無料トライアルクレジットは Gemini API には使えない
- [x] bazock000 アカウントで新しい API キーを作成し、Secret「GEMINI_API_KEY」を差し替え（2026-12-02）
- [x] 再実行（アテンプト #2、2026-12-02 03:14 JST 開始）→ 03:30 JST ごろに失敗。区間解析は新しいキーで全区間成功したが、構成作家の outline 生成で gemini-3.8-flash が 503 UNAVAILABLE（一時的な過負荷）となり、3 回のリトライも失敗
- [x] 503 時に Flash-Lite へ切り替わるよう修正（2026-12-02）
- [x] 初めて記事が生成された（実行 #2、2026-12-02 04:01 JST 成功）。短い配信（約2時間）でエンドツーエンドの動作確認が完了
- [x] パネルからの起動で記事が生成された（実行 #3、2026-12-02 04:31 JST 成功）。約16時間の長時間配信も処理できた
- [ ] 記事の品質確認と、必要に応じたプロンプト・分割方法の調整
- [ ] パイプラインの堅牢化（途中で落ちたときの再開・再利用、アップロード／ダウンロードのリトライ）
- [ ] 長時間（10時間）配信での通し実行

## わかっている課題

- Space からの接続テストは、表示環境によっては `api.github.com` に届かず失敗する。その場合は Actions タブから直接実行する。
- 初回実行は Gemini API のプリペイドクレジット枯渇（402）で失敗した（2026-12-02）。環境構築（Python・ffmpeg・依存関係）と Kick からのダウンロード・変換は成功している。原因は課金設定：kick-summary-blog は無料枠ではなく「前払いが必要」状態で残高 0。GCP の $300 無料トライアルクレジットは Gemini API の料金には使えない。
- 新しいキーに差し替えた再実行（アテンプト #2）も失敗したが、原因は別：gemini-3.8-flash の一時的な過負荷（503）。区間解析（Flash-Lite）は全区間成功しており、新しいキーは有効。対策として 503 時に Flash-Lite へ切り替わるよう修正した。
- 実行 #2（短い配信）で初めて記事が生成され、エンドツーエンドの動作確認が完了した（2026-12-02）。
- 実行 #3 はパネル（エクスポートした HTML を Chrome で開く）から起動し、約16時間の配信の記事生成に成功した（2026-12-02）。パネル経由の操作も確認済み。
- Kick のダウンロードに Cookie が必要な配信には未対応（必要になれば対応する）。
- まだエンドツーエンドの動作確認が終わっていない。

## メモ

この README は作業の区切りのいいところで更新する。最終更新: 2026-12-02。

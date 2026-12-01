# What's this?
Misskey の検索を高速化するための転置インデックスサーバーです.
転置インデックスとしてRocksDB を使用するため、ストレージの容量と多少のメモリがあれば、速く動作します。
日本語、中国語、韓国語はlinderaを使用してトークナイズします。

# どう使うか
Misskey の packages/backend/src/core/SearchService.ts を改造して、クエリに対して候補ノートのidを得るようにします。
(see: https://github.com/yuriha-chan/misskey/blob/57ffa3c15f3c53c4b282d820cda87627cb9c87da/packages/backend/src/core/SearchService.ts#L230 https://github.com/yuriha-chan/misskey/blob/57ffa3c15f3c53c4b282d820cda87627cb9c87da/packages/backend/src/core/SearchPrefilterService.ts)

Dockerコンテナを起動し、index-serverを起動します。(このDockerfileでは自動的には起動しません）
index-relay を使用して、ノートをインデックスに登録します。(監視して新たに登録することと、過去の投稿をまとめて登録することができます)

## 高頻度語の補助索引

`BITMAP_MIN_TERM_COUNT` は、BitmapTrieの構築対象にするトークンの最小
投稿数である。既定値は `100000`。
`0` ではBitmapTrieを使う検索と新規構築を無効化する。検索で初めて使われた
対象トークンはバックグラウンドで構築する。構築完了の状態はトークンごとに
RocksDBに保存し、再起動後も参照する。未完了の初回構築は次の検索で再試行する。
新規投稿の追加では構築完了状態を変えない。登録が中断した場合は、同じ
投稿IDと本文を再送すると、RocksDBに登録済みの語もBitmapTrieへ再度反映する。
RocksDBの投稿索引は `data/index`、BitmapTrieの投稿索引は `data/bitmap`
に置く。

AND/OR検索では、式中のトークンがすべて閾値を満たし、補助索引が完成して
いるときに式全体をBitmapTrieで評価する。一つでも条件を満たさない場合は、
RocksDBで各節の出現数が最小のトークンから候補を取得し、同じ節の残りの
トークンをすべて持つ投稿だけを返す。候補は節をまたいで指定順に比較し、
条件を満たす重複のない投稿が指定件数に達した時点で探索を終える。
除外演算を含む式は、除外条件を外した候補をRocksDBで求める。範囲指定は両方の経路で有効である。

# 制限事項
index-relayは遅れて到着したノートを登録しそこなう可能性があるため、Misskey本体からindexするようにする必要があります。
また、lindera-unidic が microblog の文体に適応できず、トークン分割が安定しない場合があります。そのため、precision/recallに問題が生じることがあります。

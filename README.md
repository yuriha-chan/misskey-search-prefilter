# What's this?
Misskey の検索を高速化するための転置インデックスサーバーです.
転置インデックスとしてRocksDB を使用するため、ストレージの容量と多少のメモリがあれば、速く動作します。
日本語、中国語、韓国語はlinderaを使用してトークナイズします。

# どう使うか
Misskey の packages/backend/src/core/SearchService.ts を改造して、クエリに対して候補ノートのidを得るようにします。
(see: https://github.com/yuriha-chan/misskey/blob/57ffa3c15f3c53c4b282d820cda87627cb9c87da/packages/backend/src/core/SearchService.ts#L230 https://github.com/yuriha-chan/misskey/blob/57ffa3c15f3c53c4b282d820cda87627cb9c87da/packages/backend/src/core/SearchPrefilterService.ts)

Dockerコンテナを起動し、index-serverを起動します。(このDockerfileでは自動的には起動しません）
index-relay を使用して、ノートをインデックスに登録します。(監視して新たに登録することと、過去の投稿をまとめて登録することができます)

# 制限事項
このプロジェクトは書きかけです。

index-relayは遅れて到着したノートを登録しそこなう可能性があるため、Misskey本体からindexするようにする必要があります。
また、lindera-unidic が microblog の文体に適応できず、トークン分割が安定しない場合があります。そのため、precision/recallに問題が生じることがあります。

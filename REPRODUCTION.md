# 試験環境のセットアップ

このリポジトリは測定コードと設定例を提供します。クラウドリソースの作成・削除やSIMの変更は自動では行いません。管理権限のある試験環境を使用し、実運用のリソースには送信しないでください。Azure・SORACOMの利用料金は環境に応じて発生します。

## オフラインで試験条件を確認

Python 3.12。依存関係は測定時のバージョンを `requirements.lock.txt` に記録しています。

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock.txt
.venv/bin/python verify_local.py
.venv/bin/python measurement_plan.py --include-resume --output-dir plan
.venv/bin/python sender.py --case-id steady-r01-funnel-http-15000
```

最後のコマンドはdry-runです。仮想時計・メモリ内の受信による検証と、実リソースを使った計測は別です。

## Azure側

- East Japanに共通のLinux VMを用意。Python依存関係と受信側ファイルを `/home/bench/app` に配置し、`collector.py` を起動します。VM外からはHTTPS/TLS終端を経由してローカルの8080に接続させます。接続経路と送信元を試験に必要な範囲へ限定。送信側の `vm-ca.pem` はこの終端の証明書の信頼に使用します。
- [Event Hubs](https://learn.microsoft.com/azure/event-hubs/event-hubs-about)はStandard 1 TU、ハブ名 `bench`、1パーティション。試験用のSendとListenの権限を分けます。送信側にはHTTPS用の短期SASも設定します。
- [Event Grid MQTT](https://learn.microsoft.com/azure/event-grid/mqtt-support)はStandard 1 TU、MQTT 3.1.1・QoS 1。試験用X.509証明書と、`publisher`、`wss-publisher`、`beam-publisher`、`subscriber` の4つの認証名を用意し、`bench/#` だけにIDごとの必要な権限を付与します。
- Web PubSubはStandard S1 1ユニット、ハブ名 `bench`、JSONサブプロトコル。試験用の短期接続URLを各側に設定し、試験に必要なグループのjoin/sendだけを許可します。Container AppsはConsumption、0.25 CPU・0.5 GiB・1レプリカを維持し、`forwarder.py` を起動します。転送用の `VM_URL`、`VM_CA`、`BENCH_TOKEN` はリポジトリに保存せず、環境ごとに設定します。

## SORACOM側

- 許可された試験用Arc vSIMとSIMグループを用意。経路として、直送は通常接続、Beam/Funnelの宛先はArc経由。顧客ごとのルーティングは環境で設定し、本試験前に確認してください。
- [Funnel設定](https://users.soracom.io/ja-jp/docs/funnel/enable-funnel/)からAzure Event Hubsアダプターを指定。Beamは[HTTP](https://users.soracom.io/ja-jp/docs/beam/http/)を同じEvent HubsのHTTPS送信先へ、[MQTT](https://users.soracom.io/ja-jp/docs/beam/mqtt/)をEvent GridのTLS接続先へ、[Webサイト](https://users.soracom.io/ja-jp/docs/beam/website/)をWeb PubSubのTLS接続先へ転送します。HTTPの認証は試験専用SASを利用し、有効期限に注意してください。試験用Beam/Funnelは本番SIMのグループと分けて管理します。

## 試験の実行

`examples/` のJSONを別々の私用ディレクトリに複製して必要な値を入れます。送信側は `/run/bench/config.json`、受信側は `/home/bench/app/config.json` として配置し、両方に同じランダムな試験トークンを設定します。MQTT証明書と鍵は各側の設定ファイルと同じディレクトリに `mqtt-cert.pem` と `mqtt-key.pem` として配置し、送信側には `vm-ca.pem` も置きます。これらのファイルはGitに追加しないでください。

まず受信アプリがEvent HubsとMQTTの両方に接続できていることと、各転送先を少量の合成データで確認します。送信環境で `sender.py` のdry-runでケースIDを確認し、個々のケースを順に実行します。

```sh
python sender.py --execute --expected-experiment my-example-benchmark \
  --case-id steady-r01-funnel-http-15000 --output-dir ./out
```

連続送信と5秒休止後は分けて集計し、近い時間帯にサイズ順を入れ替えて実行します。送信開始遅れ50 ms超や、時計補正幅が片側25 ms超などの無効条件が出た場合は、実測値を削除せず、両サイズを含む同じ比較ブロックを取り直します。終了後は試験用のクラウドリソースとSIM設定を確認し、不要なものだけを片付けてください。

公開版は測定コードと設定例の移植後、オフラインの動作確認まで実施しています。公開版からクラウドへ再実行した結果は含みません。

# can-cache

<p align="center">
  <img src="docs/assets/logo.png" alt="can-cache logo" width="260" />
</p>

<div align="center">
  <a href="#english">🇬🇧 English</a>
  &nbsp;|&nbsp;
  <a href="#turkce">🇹🇷 Türkçe</a>
</div>

---

<a id="english"></a>
## English

`can-cache` is a Quarkus 4 based, memcached-text-protocol compatible distributed in-memory cache.

### What is in this repository?

- `can-cache-application`: core cache server (protocol parser, in-memory engine, clustering, replication, hinted handoff, metrics).
- `can-cache-agent`: hardened TCP edge proxy, registration/discovery service, and live operations dashboard.
- `can-cache-integration-tests`: JUnit protocol, agent routing, replica repair, and metrics tests for local or Docker clusters.
- `can-cache-performance-tests`: Java load runner with latency/throughput reports and configurable profiles, including 5 GB in 5 minutes.

### Architecture (end-to-end)

1. **Client command path**
   - Clients connect over TCP to `CanCachedServer` (`app.network.port`, default `11211`).
   - Command parsing supports classic memcached text commands (`set/get/add/replace/append/prepend/cas/delete/incr/decr/touch/flush_all/stats/version/quit`).

2. **Storage and consistency path**
   - `ClusterClient` routes keys with `ConsistentHashRing` + virtual nodes.
   - `CacheEngine` + `CacheSegment` store data in memory and enforce TTL/CAS semantics.
   - Replication between nodes is handled by `RemoteNode` and `ReplicationServer`.
   - `HintedHandoffService` replays missed writes when a node recovers.

3. **Reliability and observability path**
   - Durability is in-memory only; process restart drops data unless clients repopulate.
   - Metrics are exported with Micrometer/Prometheus (`/metrics`).
   - Cluster membership and failure detection run via multicast heartbeat settings under `app.cluster.discovery.*`.

Replicated writes carry ordered versions and deletion markers. `ADD` and `CAS` are admitted atomically at the
key's primary; repairs and hinted handoff cannot replace newer retained versions. The internal `P`/`V`
replication commands require cache nodes to run the same build; the memcached client protocol is unchanged.
Versioned reads compare the reachable replicas' versions, including deletion markers; strict quorum reads
require a majority of replica responses. This adds replica reads compared with the old first-hit FAST path.
Deletion and expired-version markers remain in the bounded in-memory cache until eviction, clear or restart,
so deletion protection is limited to that retention period and is not durable.

Expiry metadata keeps one indexed deadline per expiring key. Hinted handoff has configurable per-node/global
count and estimated-byte limits under `app.cluster.hinted-handoff.*`. When a required hint cannot be retained,
the client receives `SERVER_ERROR hinted handoff capacity exceeded`; existing accepted hints are retained and
reachable replicas may already contain the partial write. See [limits and acceptance policy](docs/QUARKUS4_REVIEW.md#bellek-sınırları-ve-handoff-kabul-politikası).

### Quick start

Requirements: Java 25 + Gradle Wrapper.

`./gradlew build` also runs the dashboard tests and requires Node.js 22+.
Quarkus code generation and packaging use the Java 25 toolchain, even when the Gradle daemon runs on Java 21.
Migration findings and validation are recorded in [the Quarkus 4 review](docs/QUARKUS4_REVIEW.md).

```bash
# run core server
./gradlew :can-cache-application:quarkusDev

# basic protocol test
printf 'set foo 0 60 3\r\nbar\r\nget foo\r\n' | nc 127.0.0.1 11211
```

### Cluster example

```bash
# node A
./gradlew :can-cache-application:quarkusDev

# node B
./gradlew :can-cache-application:quarkusDev \
  -Dquarkus.http.port=0 \
  -Dapp.network.port=11212 \
  -Dapp.cluster.replication.port=18081 \
  -Dapp.cluster.discovery.node-id=node-b
```

### Agent integration (recommended for multi-instance)

In each `can-cache-application` instance:

```properties
app.agent.enabled=true
app.agent.host=127.0.0.1
app.agent.port=11211
app.agent.registration-port=11311
app.agent.registration-token=<shared-secret>
app.agent.advertised-host=<instance-ip-or-dns>
```

When registration crosses the local host, configure the shared token on both sides. Registration uses plain TCP, so
use mTLS or an authenticated tunnel on untrusted networks.

Run agent:

```bash
./gradlew :can-cache-agent:quarkusDev
```

Clients connect only to the agent (`agent.listen.port`), while agent balances traffic across healthy cache nodes.
Open `http://localhost:8080/agent/` for the admin dashboard: instance health and details, cache/HTTP/replication
ports, agent listener ports, live traffic, completed connections, and events. The panel includes search, status
filters, endpoint copying, JSON export, and light/dark themes. Compare 2–4 nodes by traffic rate, connection load,
and interval errors, then export the observed intervals as CSV. Port metadata comes from the running cache nodes;
legacy registrations and DNS-only nodes show unknown HTTP/replication ports. Health and Prometheus endpoints are available at
`/q/health/live`, `/q/health/ready`, and `/q/metrics`.
The HTTP operations surface binds to loopback by default. Put it behind an authenticated reverse proxy before
exposing it outside a trusted host or network.

Run one local agent + three local cache nodes (Bash, Python 3 and JDK 25 required):

```bash
./local-setup.sh start
./local-setup.sh status
./local-setup.sh test
# connect client to 127.0.0.1:11211
./local-setup.sh logs
# Ctrl-C stops following logs; the stack keeps running
./local-setup.sh restart
./local-setup.sh stop
```

`start` packages both applications in one incremental Gradle invocation, waits until all three nodes are healthy
and have discovered one another, then verifies `add/get/set/delete` through the agent and reads from every node.
The test uses a unique key with a 60-second TTL and never flushes existing data. Repeating `start` checks the
running stack; `restart` rebuilds and replaces it. A failed start cleans up the processes it launched.

To generate continuous traffic on this stack (Bash + Python 3):

```bash
./local-traffic.sh
# More traffic, or a bounded test run:
./local-traffic.sh --workers 12 --interval 0.1 --value-size 1024
./local-traffic.sh --duration 30
./local-traffic.sh --help
```

The script sends `set/get` through the agent using six clients by default, renews connections every ten cycles,
and periodically verifies values through all three cache endpoints. Every two seconds it prints operation/error
counts, a sample key/value, and the agent's per-node connection and byte counters. Keep the dashboard or
`./local-setup.sh logs` open to follow traffic. Node reads use cluster routing, so they verify endpoint-visible
values rather than physical replica storage. Each run uses its own bounded key pool and a 60-second TTL.
Ctrl-C stops the traffic and leaves the stack running; a run with failed operations exits with status 1.

For a target of **5 GB written in 5 minutes**:

```bash
./local-traffic.sh --heavy
# Or choose the amount and duration explicitly:
./local-traffic.sh --target-gb 5 --duration 300
```

Heavy mode uses 16 clients, 256 KiB values, no extra pause, and a paced target of 16.67 MB/s. It counts only
successful `SET` value bytes toward the decimal GB target; `GET`, protocol and replication traffic are additional.
The output includes written/read GB, average write MB/s, and target progress. Its 64 reused keys hold at most
16 MiB of raw values before encoding/replication overhead. Node checks and connection renewal occur every 100
cycles. Explicit options override the preset. Actual throughput depends on the running stack; an unmet target
or any operation error produces exit status 1, with the actual delivered byte count printed at the end.
The duration bounds new sends; in-flight requests finish before the final summary.

Run the automated suites against the local stack:

```bash
# Self-contained test-client and measurement tests; no running cluster required:
./gradlew :can-cache-integration-tests:test :can-cache-performance-tests:test
# Start the stack before these commands:
./can-cache-integration-tests/run-integration-tests.sh --local
./can-cache-performance-tests/run-local.sh small
./can-cache-performance-tests/run-local.sh heavy
```

Integration tests check protocol responses, routing, cross-node consistency, physical replica repair, and metrics.
The performance runner separates warmup from measurement and reports successful payload bytes, throughput,
latency percentiles, and errors. See the [integration guide](can-cache-integration-tests/README.md) and
[performance guide](can-cache-performance-tests/README.md) for Docker runs, profiles, thresholds, and report locations.

All TCP endpoints bind to `127.0.0.1`:

| Service | Client TCP | HTTP | Replication TCP |
| --- | --- | --- | --- |
| Agent | 11211 | 8080 | — |
| Cache 1 | 11212 | 8081 | 18081 |
| Cache 2 | 11213 | 8082 | 18082 |
| Cache 3 | 11214 | 8083 | 18083 |

Agent registration uses TCP `11311`. Cluster discovery requires multicast support and uses group `239.255.77.77`
on UDP `45566`, separate from the default cluster. Open `http://127.0.0.1:8080/agent/` for the dashboard.
Process logs and PID files are stored separately under `.local-runtime/`.
The script finds Java 25 in `JAVA_HOME`, `PATH`, SDKMAN or Gradle installations; override it with
`JAVA_BIN=/path/to/jdk-25/bin/java ./local-setup.sh start`. Use `SKIP_BUILD=1 ./local-setup.sh start` to reuse
existing packaged builds. If another process owns a required port, startup fails before launching anything.

### Documentation index

- Detailed architecture: `ARCHITECTURE.md`
- Extension points and patterns: [docs/EXTENDING.md](docs/EXTENDING.md)
- Resolved review findings: [docs/CODE_REVIEW.md](docs/CODE_REVIEW.md)
- Usage and operations guide: `help.md`
- Agent-specific guide: `can-cache-agent/README.md`
- Integration test guide: `can-cache-integration-tests/README.md`
- Performance test guide: `can-cache-performance-tests/README.md`

---

<a id="turkce"></a>
## Türkçe

`can-cache`, Quarkus 4 üzerinde çalışan, memcached metin protokolü ile uyumlu dağıtık bellek içi cache sunucusudur.

### Bu repoda neler var?

- `can-cache-application`: çekirdek cache sunucusu (protokol ayrıştırma, bellek motoru, kümeleme, replikasyon, hinted handoff, metrik).
- `can-cache-agent`: çoklu node dağıtımları için sertleştirilmiş TCP edge proxy, kayıt/keşif servisi ve canlı operasyon paneli.
- `can-cache-integration-tests`: yerel veya Docker kümelerinde JUnit protokol, agent yönlendirme, replika onarımı ve metrik testleri.
- `can-cache-performance-tests`: gecikme/hız raporları ve 5 dakikada 5 GB dahil ayarlanabilir profiller sunan Java yük testi.

### Uçtan uca mimari

1. **İstemci komut akışı**
   - İstemciler TCP üzerinden `CanCachedServer`'a bağlanır (`app.network.port`, varsayılan `11211`).
   - Klasik memcached metin komutları desteklenir (`set/get/add/replace/append/prepend/cas/delete/incr/decr/touch/flush_all/stats/version/quit`).

2. **Veri ve tutarlılık akışı**
   - `ClusterClient`, anahtarları `ConsistentHashRing` + sanal node ile yönlendirir.
   - `CacheEngine` + `CacheSegment`, veriyi bellekte tutar; TTL/CAS kurallarını uygular.
   - Node'lar arası replikasyon `RemoteNode` ve `ReplicationServer` ile yürür.
   - `HintedHandoffService`, kesinti sırasında kaçan yazmaları node geri dönünce tekrar oynatır.

3. **Dayanıklılık ve gözlemlenebilirlik**
   - Dayanıklılık bellek içidir; süreç yeniden başlatılırsa veri kaybolur ve istemci yeniden doldurmalıdır.
   - Metrikler Micrometer/Prometheus ile `/metrics` altında sunulur.
   - Küme üyeliği ve hata tespiti `app.cluster.discovery.*` multicast heartbeat ayarlarıyla yapılır.

Replike edilen yazmalar sıralanabilir sürümler ve silme işaretleri taşır. `ADD` ve `CAS`, anahtarın birincil
node'unda atomik olarak kabul edilir; onarım ve hinted handoff, saklanan daha yeni sürümleri ezemez.
İç replikasyondaki `P`/`V` komutları nedeniyle cache node'ları aynı derlemeyi çalıştırmalıdır; memcached istemci
protokolü değişmez. Sürümlü okumalar, silme işaretleri dahil erişilebilir replikaların sürümlerini karşılaştırır;
strict quorum okumaları replikaların çoğunluğundan yanıt gerektirir. Bu, eski ilk eşleşmede dönen FAST yoluna
göre ek replika okumaları getirir. Silme ve süresi dolmuş sürüm işaretleri, kapasitesi sınırlı bellek içi cache'te eviction,
clear veya yeniden başlatmaya kadar tutulur. Silme koruması bu saklama süresiyle sınırlıdır, kalıcı değildir.

Expiration metadata her TTL'li anahtar için tek indeks kaydı tutar. Handoff adet ve tahmini byte sınırları
node başına ve global olarak `app.cluster.hinted-handoff.*` altında ayarlanır. Gerekli hint saklanamıyorsa
istemci `SERVER_ERROR hinted handoff capacity exceeded` alır; önceden kabul edilen hint'ler korunur.
Erişilebilir replikalarda yazı kısmen uygulanmış olabilir. [Sınırlar ve kabul politikası](docs/QUARKUS4_REVIEW.md#bellek-sınırları-ve-handoff-kabul-politikası).

### Hızlı başlangıç

Gereksinimler: Java 25 + Gradle Wrapper.

`./gradlew build` panel testlerini de çalıştırır; bunun için Node.js 22+ gerekir.
Gradle daemon'u Java 21 ile çalışsa bile Quarkus kod üretimi ve paketleme Java 25 toolchain'ini kullanır.
Geçiş bulguları ve doğrulama sonuçları [Quarkus 4 incelemesinde](docs/QUARKUS4_REVIEW.md) yer alır.

```bash
# çekirdek sunucuyu çalıştır
./gradlew :can-cache-application:quarkusDev

# temel protokol testi
printf 'set foo 0 60 3\r\nbar\r\nget foo\r\n' | nc 127.0.0.1 11211
```

### Küme örneği

```bash
# node A
./gradlew :can-cache-application:quarkusDev

# node B
./gradlew :can-cache-application:quarkusDev \
  -Dquarkus.http.port=0 \
  -Dapp.network.port=11212 \
  -Dapp.cluster.replication.port=18081 \
  -Dapp.cluster.discovery.node-id=node-b
```

### Agent entegrasyonu (çoklu instance için önerilir)

Her `can-cache-application` instance'ında:

```properties
app.agent.enabled=true
app.agent.host=127.0.0.1
app.agent.port=11211
app.agent.registration-port=11311
app.agent.registration-token=<ortak-gizli-deger>
app.agent.advertised-host=<instance-ip-veya-dns>
```

Registration aynı host dışına çıkıyorsa ortak token'ı iki tarafta da ayarlayın. Kayıt trafiği düz TCP kullandığı
için güvenilmeyen ağlarda mTLS veya kimlik doğrulamalı bir tünel kullanın.

Agent çalıştırma:

```bash
./gradlew :can-cache-agent:quarkusDev
```

İstemciler sadece agent'a bağlanır (`agent.listen.port`), agent sağlıklı cache node'ları arasında trafiği dağıtır.
Canlı panel için `http://localhost:8080/agent/` adresini açın. Karşılaştırma ekranında 2–4 node'un trafik hızını,
bağlantı yükünü ve aralıktaki hata artışını yan yana izleyebilir, ölçümleri CSV olarak indirebilirsiniz. Sağlık ve Prometheus endpoint'leri
`/q/health/live`, `/q/health/ready` ve `/q/metrics` altında sunulur.
HTTP operasyon yüzeyi varsayılan olarak yalnız loopback üzerinde dinler. Güvenilir host veya ağ dışına açmadan
önce kimlik doğrulamalı bir reverse proxy arkasına alın.

Localde 1 agent + 3 cache node ayağa kaldırma (Bash, Python 3 ve JDK 25 gerekir):

```bash
./local-setup.sh start
./local-setup.sh status
./local-setup.sh test
# istemciyi 127.0.0.1:11211 adresine bağla
./local-setup.sh logs
# Ctrl-C log takibini durdurur; servisler çalışmaya devam eder
./local-setup.sh restart
./local-setup.sh stop
```

`start`, iki uygulamayı tek bir artımlı Gradle çağrısıyla paketler; üç node sağlıklı olana ve birbirini keşfedene
kadar bekler. Ardından agent üzerinden `add/get/set/delete` işlemlerini ve her node üzerinden okumayı doğrular.
Test, 60 saniye TTL'li benzersiz bir anahtar kullanır ve mevcut verileri topluca silmez. Tekrar `start` çağrısı
çalışan sistemi kontrol eder; `restart` yeniden derleyip süreçleri yeniler. Başlatma başarısız olursa yeni açılan
süreçler kapatılır.

Bu sisteme sürekli veri göndermek için (Bash + Python 3):

```bash
./local-traffic.sh
# Daha yoğun trafik veya süreli bir test:
./local-traffic.sh --workers 12 --interval 0.1 --value-size 1024
./local-traffic.sh --duration 30
./local-traffic.sh --help
```

Script varsayılan olarak altı istemciyle agent üzerinden `set/get` gönderir; her on turda bağlantıları yeniler
ve düzenli aralıklarla üç cache ucu üzerinden değerleri doğrular. İki saniyede bir işlem/hata sayıları, örnek
anahtar/değer ve agent'ın node başına bağlantı ve bayt sayaçları yazdırılır. Trafiği izlemek için paneli veya
`./local-setup.sh logs` komutunu açık tutabilirsiniz. Node okumaları küme yönlendirmesini kullanır; her uçtan
değerin okunabildiğini doğrular, fiziksel replika depolamasını doğrulamaz. Her çalıştırma kendine özel, sınırlı
bir anahtar havuzu ve 60 saniye TTL kullanır. Ctrl-C veri göndermeyi durdurur, servisler çalışmaya devam eder;
işlem hatası oluşan çalıştırmalar çıkış kodu 1 döndürür.

**5 dakikada 5 GB yazma** hedefi için:

```bash
./local-traffic.sh --heavy
# Veri miktarını ve süreyi açıkça belirtmek için:
./local-traffic.sh --target-gb 5 --duration 300
```

Yoğun mod 16 istemci, 256 KiB değerler ve ek bekleme olmadan 16,67 MB/sn yazma hedefini zamana yayar.
Ondalık GB hedefine yalnız başarılı `SET` işlemlerinin değer baytları sayılır; `GET`, protokol ve replikasyon
trafiği buna eklenir. Ekranda yazılan/okunan GB, ortalama yazma MB/sn ve hedef yüzdesi görünür. Yeniden kullanılan
64 anahtar, kodlama/replikasyon ek yükü hariç en fazla 16 MiB ham değer tutar. Node kontrolleri ve bağlantı
yenileme her 100 turda yapılır. Elle verilen seçenekler hazır ayarları değiştirir. Gerçek hız çalışan sistemin
kapasitesine bağlıdır; hedef tamamlanamazsa veya işlem hatası oluşursa çıkış kodu 1 döner ve sonunda gerçekten
yazılan bayt sayısı gösterilir. Süre dolunca yeni gönderimler durur; başlamış istekler tamamlandıktan sonra
sonuç yazdırılır.

Otomatik testleri yerel kurulum üzerinde çalıştırmak için:

```bash
# Test istemcisi ve ölçüm testleri; çalışan küme gerektirmez:
./gradlew :can-cache-integration-tests:test :can-cache-performance-tests:test
# Aşağıdaki komutlardan önce yerel kurulumu başlatın:
./can-cache-integration-tests/run-integration-tests.sh --local
./can-cache-performance-tests/run-local.sh small
./can-cache-performance-tests/run-local.sh heavy
```

Integration testleri protokol yanıtlarını, yönlendirmeyi, node'lar arası tutarlılığı, fiziksel replika onarımını
ve metrikleri doğrular. Performans testi ısınmayı ölçümden ayırır; başarılı değer baytlarını, işlem hızını,
gecikme yüzdeliklerini ve hataları raporlar. Docker kullanımı, profiller, eşikler ve rapor konumları için
[integration rehberine](can-cache-integration-tests/README.md) ve
[performans rehberine](can-cache-performance-tests/README.md) bakın.

Bütün TCP uçları `127.0.0.1` üzerinde dinler:

| Servis | İstemci TCP | HTTP | Replikasyon TCP |
| --- | --- | --- | --- |
| Agent | 11211 | 8080 | — |
| Cache 1 | 11212 | 8081 | 18081 |
| Cache 2 | 11213 | 8082 | 18082 |
| Cache 3 | 11214 | 8083 | 18083 |

Agent kaydı TCP `11311` kullanır. Küme keşfi multicast desteği gerektirir; varsayılan kümeden ayrı olarak
`239.255.77.77` grubunda UDP `45566` kullanılır. Panel: `http://127.0.0.1:8080/agent/`.
Her sürecin log ve PID dosyaları `.local-runtime/` altında ayrı tutulur.
Script, Java 25'i `JAVA_HOME`, `PATH`, SDKMAN veya Gradle kurulumlarında bulur. Elle seçmek için
`JAVA_BIN=/path/to/jdk-25/bin/java ./local-setup.sh start` kullanın. Mevcut paketleri derlemeden çalıştırmak için
`SKIP_BUILD=1 ./local-setup.sh start` kullanılabilir. Gerekli portlardan biri başka süreçte kullanılıyorsa
başlatma, yeni süreç açılmadan hata verir.

### Doküman dizini

- Detaylı mimari: `ARCHITECTURE.md`
- Genişletme noktaları ve tasarım desenleri: [docs/EXTENDING.md](docs/EXTENDING.md)
- Düzeltilen inceleme bulguları: [docs/CODE_REVIEW.md](docs/CODE_REVIEW.md)
- Kullanım ve operasyon rehberi: `help.md`
- Agent rehberi: `can-cache-agent/README.md`
- Integration test rehberi: `can-cache-integration-tests/README.md`
- Performans test rehberi: `can-cache-performance-tests/README.md`

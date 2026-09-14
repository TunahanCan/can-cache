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

`can-cache` is a Quarkus 3 based, memcached-text-protocol compatible distributed in-memory cache.

### What is in this repository?

- `can-cache-application`: core cache server (protocol parser, in-memory engine, clustering, replication, hinted handoff, metrics).
- `can-cache-agent`: hardened TCP edge proxy, registration/discovery service, and live operations dashboard.
- `can-cache-integration-tests`: Docker-based protocol and metrics integration tests.
- `can-cache-performance-tests`: JMeter sampler and load profiles (`small/medium/large/xl`).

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

### Quick start

Requirements: Java 25 + Gradle Wrapper.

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
filters, endpoint copying, JSON export, and light/dark themes. Port metadata comes from the running cache nodes;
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
- Performance test guide: `can-cache-performance-tests/README.md`

---

<a id="turkce"></a>
## Türkçe

`can-cache`, Quarkus 3 üzerinde çalışan, memcached metin protokolü ile uyumlu dağıtık bellek içi cache sunucusudur.

### Bu repoda neler var?

- `can-cache-application`: çekirdek cache sunucusu (protokol ayrıştırma, bellek motoru, kümeleme, replikasyon, hinted handoff, metrik).
- `can-cache-agent`: çoklu node dağıtımları için sertleştirilmiş TCP edge proxy, kayıt/keşif servisi ve canlı operasyon paneli.
- `can-cache-integration-tests`: Docker tabanlı protokol ve metrik entegrasyon testleri.
- `can-cache-performance-tests`: JMeter sampler ve yük profilleri (`small/medium/large/xl`).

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

### Hızlı başlangıç

Gereksinimler: Java 25 + Gradle Wrapper.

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
Canlı panel için `http://localhost:8080/agent/` adresini açın. Sağlık ve Prometheus endpoint'leri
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
- Performans test rehberi: `can-cache-performance-tests/README.md`

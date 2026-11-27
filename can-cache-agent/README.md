# can-cache-agent

<div align="center">
  <a href="#english">🇬🇧 English</a>
  &nbsp;|&nbsp;
  <a href="#turkce">🇹🇷 Türkçe</a>
</div>

---

<a id="english"></a>
## English

`can-cache-agent` is a Quarkus + Vert.x TCP edge proxy designed for `can-cache` clusters.

### Core capabilities

- Single external TCP listener (`agent.listen.port`, default `11211`).
- Optional upstream discovery by DNS (`agent.discovery.enabled`, `agent.discovery.dns`) and app-driven registration.
- Registration protocol support on `agent.registration.port` (default `11311`).
- Health checks and upstream status tracking.
- Selection policies: `RR` and `LEAST_CONN`.
- Terminal dashboard (`tui`) and configurable dashboard modes.
- Responsive admin dashboard with light/dark themes, instance details, endpoint port map, live traffic, node comparison, and CSV traffic export (`GET /agent/`).
- REST status endpoint for connected instances and recent connection state (`GET /agent/instances`).
- Liveness/readiness checks and Prometheus metrics.
- Connection admission limits, dial failover, passive node ejection, and graceful draining.

### Registration protocol

Cache nodes can register themselves by opening a TCP connection to registration port and sending:

```text
REGISTER <host> <port> [token]
```

Example:

```text
REGISTER 10.42.1.9 11212 my-shared-token
```

Current cache nodes include their node identity and bound HTTP/replication endpoints:

```text
REGISTER_META <host> <cache-port> [token] <base64url-node-id> <http-port> <replication-host> <replication-port>
```

The node ID is UTF-8 encoded with URL-safe Base64. An HTTP or replication port of `0` means that listener's port
is not yet available; a later registration refreshes it. Metadata follows the same token authentication and lease
rules as `REGISTER`. Legacy `REGISTER` and DNS discovery remain supported; their unreported HTTP/replication
ports are shown as unknown rather than inferred from the cache port. A legacy renewal clears previously
advertised metadata for that address. Expired leases clear advertised endpoints even if DNS still discovers the
node. Metadata commands are limited to 2048 characters; legacy commands keep their 512-character limit. Node IDs
must be nonblank, contain no control characters, and fit within 128 characters; nodes with other IDs use legacy
registration so caching remains available. Run the updated agent before enabling metadata-capable cache nodes.

The agent replies before closing the registration connection:

```text
OK REGISTERED 10.42.1.9:11212 lease-ms=15000
```

Configure the same secret as `agent.registration.token` on the agent and
`app.agent.registration-token` on each cache node. A token is mandatory whenever the registration listener is not
bound to loopback; use a random printable-ASCII value of at most 128 bytes. The registration protocol is plain TCP;
on an untrusted network, carry it through mTLS (for example, a service mesh or authenticated tunnel) so the bearer
token cannot be observed and replayed.
Registration binds to `127.0.0.1` by default; multi-host or multi-pod deployments must explicitly set the bind host
and token.

### Web dashboard and operations endpoints

Open the admin dashboard:

```text
http://localhost:8080/agent/
```

The sidebar opens the cluster overview, searchable instance list, port map, recent completed connections, and
events, plus a comparison view for 2–4 nodes. Each instance has a detail drawer with its cache/HTTP/replication ports, health check result, lease dates,
connection counters, and traffic. Agent proxy, registration, and HTTP ports are shown separately. Port buttons
copy the corresponding endpoint. The panel refreshes every three seconds; polling can be paused, refreshed
manually, or exported as a JSON snapshot. The traffic chart uses counter changes observed while the page is open,
with selectable 90-second, 3-minute, and 5-minute windows. Missing data stays unknown and failed refreshes visibly
mark the last snapshot as stale. The interface supports mobile screens and remembers the selected theme.

The comparison view aligns node samples and shows incoming/outgoing/combined byte rates, active and pending
connections, observed traffic share among selected nodes, and interval error changes beside lifetime counters.
Sort the instance list by load, total traffic, or errors and add nodes to the comparison directly. Export the
shared observed intervals as CSV. History stays in this browser session for at most five minutes; restart,
counter resets, missing nodes, stale responses, and paused polling are shown as gaps or unavailable rates.
These counters cover traffic through this agent; they do not measure cache replication, operations per second,
or command latency.

The underlying status API is:

```bash
curl http://localhost:8080/agent/instances
```

This endpoint returns current instance list, health state, active/total connections, traffic counters, latest events, and recent connection summaries. The `agent` object contains bound listener ports and operational settings; each instance includes advertised endpoint metadata and lease timestamps. Unavailable metadata is `null`. Registration tokens are not included.

- Liveness: `GET /q/health/live`
- Readiness: `GET /q/health/ready`
- Prometheus: `GET /q/metrics`

The HTTP operations surface binds to `127.0.0.1` by default. If remote access is required, explicitly change
`quarkus.http.host` and place the dashboard, status API, health endpoints, and metrics behind an authenticated
reverse proxy or an equivalent trusted network boundary.
Load balancers should use `/q/health/ready`, not a bare TCP-connect check: during graceful shutdown the proxy keeps
established sessions alive for the configured grace period while rejecting new application traffic.

### Quick run

```bash
./gradlew :can-cache-agent:quarkusDev
```

Package + run:

```bash
./gradlew :can-cache-agent:build
java --enable-native-access=ALL-UNNAMED -jar can-cache-agent/build/quarkus-app/quarkus-run.jar
```

### Key configuration

See `src/main/resources/application.yaml`.

- `agent.listen.host/port`
- `agent.listen.max-connections/max-pending-connections/write-queue-max-bytes`
- `agent.registration.enabled/host/port/ttl/cleanup-interval/read-timeout/max-connections/max-nodes/token`
- `agent.discovery.enabled/dns/interval`
- `agent.health.interval/connect-timeout/healthy-threshold/unhealthy-threshold/passive-failure-threshold`
- `agent.selection.policy/max-attempts`
- `agent.timeouts.connect/idle`
- `agent.dashboard.mode/refresh/snapshot-interval`
- `agent.shutdown.grace`

---

<a id="turkce"></a>
## Türkçe

`can-cache-agent`, `can-cache` kümeleri için tasarlanmış Quarkus + Vert.x tabanlı bir TCP edge proxy'dir.

### Temel yetenekler

- Tek dış TCP dinleme noktası (`agent.listen.port`, varsayılan `11211`).
- Opsiyonel DNS ile upstream keşfi (`agent.discovery.enabled`, `agent.discovery.dns`) ve uygulama tabanlı kayıt.
- `agent.registration.port` (varsayılan `11311`) üzerinden kayıt protokolü desteği.
- Sağlık kontrolleri ve upstream durum takibi.
- Seçim politikaları: `RR` ve `LEAST_CONN`.
- Terminal dashboard (`tui`) ve yapılandırılabilir dashboard modları.
- Açık/koyu temalı responsive admin paneli; instance detayları, port haritası ve canlı trafik (`GET /agent/`).
- Liveness/readiness kontrolleri ve Prometheus metrikleri.
- Bağlantı limitleri, dial failover, pasif node ejection ve güvenli bağlantı drain.

### Kayıt protokolü

Cache node'ları, registration portuna TCP bağlantısı açıp şu satırı göndererek kendini kaydedebilir:

```text
REGISTER <host> <port> [token]
```

Örnek:

```text
REGISTER 10.42.1.9 11212 ortak-gizli-deger
```

Güncel cache node'ları kendi kimliğini ve açılmış HTTP/replikasyon portlarını da bildirir:

```text
REGISTER_META <host> <cache-port> [token] <base64url-node-id> <http-port> <replication-host> <replication-port>
```

Node kimliği UTF-8 olarak URL-safe Base64 ile kodlanır. HTTP veya replikasyon portunun `0` olması, listener
portunun henüz bilinmediğini belirtir; sonraki kayıt portu günceller. Metadata, `REGISTER` ile aynı token ve lease
kurallarını kullanır. Eski `REGISTER` komutu ve DNS keşfi desteklenir; bildirilmeyen HTTP/replikasyon portları,
cache portundan tahmin edilmeden bilinmiyor olarak gösterilir. Eski protokolle kayıt yenilemek aynı adresin
önceki metadata bilgisini temizler. Kayıt süresi dolduğunda node DNS üzerinden keşfedilmeye devam etse bile
bildirilen portlar temizlenir. Metadata komutları 2048, eski komutlar 512 karakterle sınırlıdır. Node kimliği
boş olmamalı, kontrol karakteri içermemeli ve 128 karakteri aşmamalıdır; farklı kimliklere sahip node'lar cache
erişimini sürdürmek için eski kayıt protokolünü kullanır. Metadata gönderen node'lardan önce güncel agent'ı çalıştırın.

Agent, registration bağlantısını kapatmadan önce sonucu bildirir:

```text
OK REGISTERED 10.42.1.9:11212 lease-ms=15000
```

Agent'ta `agent.registration.token`, cache node'larında ise `app.agent.registration-token` için aynı değer
kullanılmalıdır. Registration listener loopback dışında dinliyorsa token zorunludur; en fazla 128 baytlık rastgele,
yazdırılabilir bir ASCII değeri kullanın. Kayıt protokolü düz TCP kullanır; güvenilmeyen bir ağda bearer token'ın
izlenip tekrar kullanılmasını önlemek için trafiği mTLS (örneğin service mesh veya kimlik doğrulamalı tünel)
üzerinden taşıyın.
Registration varsayılan olarak `127.0.0.1` üzerinde dinler; farklı host veya pod'lardaki kurulumlar bind hostunu ve
token'ı açıkça ayarlamalıdır.

### Web paneli ve operasyon endpoint'leri

Admin panelini açın:

```text
http://localhost:8080/agent/
```

Sol menüden küme özeti, aranabilir instance listesi, 2–4 node için Karşılaştırma ekranı, port haritası, son tamamlanan bağlantılar ve olaylar açılır.
Instance detay paneli; cache/HTTP/replikasyon portlarını, sağlık kontrolünü, kayıt tarihlerini, bağlantı sayaçlarını
ve trafiği gösterir. Agent'ın proxy, registration ve HTTP portları ayrı gösterilir. Port düğmeleri ilgili adresi
kopyalar. Panel üç saniyede bir yenilenir; otomatik yenileme duraklatılabilir, elle yenilenebilir ve anlık durum
JSON olarak indirilebilir. Trafik grafiği sayfa açıkken gözlenen sayaç farklarını 90 saniye, 3 dakika veya 5 dakika
aralığında gösterir. Eksik bilgiler bilinmiyor olarak kalır; yenileme hatası son verinin güncel olmadığını açıkça
belirtir. Arayüz mobil ekranlara uyum sağlar ve seçilen temayı hatırlar.

Karşılaştırma ekranı aynı zaman aralıklarında giriş/çıkış/toplam byte hızını, aktif ve bekleyen bağlantıları,
seçili node'lar arasındaki gözlenen trafik payını ve hata artışını gösterir. Toplam sayaçlar ayrıca etiketlenir.
Instance listesi yük, toplam trafik veya hataya göre sıralanabilir; node'lar buradan karşılaştırmaya eklenebilir.
Ortak ölçüm aralıkları CSV olarak indirilebilir. Geçmiş yalnız bu tarayıcı oturumunda en fazla beş dakika tutulur;
restart, sayaç sıfırlanması, kaybolan node, eski yanıt ve duraklatma ölçüm boşluğu olarak gösterilir.
Sayaçlar agent üzerinden geçen trafiği kapsar; cache replikasyonunu, işlem/saniye sayısını veya komut gecikmesini ölçmez.

Panelin kullandığı durum API'si:

```bash
curl http://localhost:8080/agent/instances
```

Bu endpoint; anlık instance listesi, sağlık durumu, aktif/toplam bağlantı sayıları, trafik sayaçları, son eventler ve son bağlantı özetlerini JSON olarak döner. `agent` nesnesi açılmış listener portlarını ve operasyon ayarlarını, her instance ise bildirilen portları ve kayıt tarihlerini içerir. Bilinmeyen metadata alanları `null` olur. Kayıt token'ları yanıta dahil edilmez.

- Liveness: `GET /q/health/live`
- Readiness: `GET /q/health/ready`
- Prometheus: `GET /q/metrics`

HTTP operasyon yüzeyi varsayılan olarak `127.0.0.1` üzerinde dinler. Uzak erişim gerekiyorsa
`quarkus.http.host` değerini bilinçli olarak değiştirin; paneli, durum API'sini, sağlık endpoint'lerini ve
metrikleri kimlik doğrulamalı bir reverse proxy veya eşdeğer güvenilir ağ sınırı arkasına alın.
Load balancer kontrollerinde yalnız TCP bağlantısı yerine `/q/health/ready` kullanın: agent güvenli kapanış sırasında
mevcut oturumları grace süresince açık tutarken yeni uygulama trafiğini reddeder.

### Hızlı çalıştırma

```bash
./gradlew :can-cache-agent:quarkusDev
```

Paketleyip çalıştırma:

```bash
./gradlew :can-cache-agent:build
java --enable-native-access=ALL-UNNAMED -jar can-cache-agent/build/quarkus-app/quarkus-run.jar
```

### Önemli konfigürasyon alanları

`src/main/resources/application.yaml` dosyasına bakın.

- `agent.listen.host/port`
- `agent.listen.max-connections/max-pending-connections/write-queue-max-bytes`
- `agent.registration.enabled/host/port/ttl/cleanup-interval/read-timeout/max-connections/max-nodes/token`
- `agent.discovery.enabled/dns/interval`
- `agent.health.interval/connect-timeout/healthy-threshold/unhealthy-threshold/passive-failure-threshold`
- `agent.selection.policy/max-attempts`
- `agent.timeouts.connect/idle`
- `agent.dashboard.mode/refresh/snapshot-interval`
- `agent.shutdown.grace`

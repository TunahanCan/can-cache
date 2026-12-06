# can-cache Mimari Dokümanı

`can-cache`, Memcached text protokolü konuşan, dağıtık ve bellek içi bir cache sistemidir. Bu doküman kodun güncel halini esas alır ve sistemi ayakta tutan kritik algoritmaları görünür kılmaya odaklanır.

Yeni komut, seçim politikası ve panel ekranı eklemek için [genişletme rehberine](docs/EXTENDING.md),
bu incelemede düzeltilen hatalar için [kod inceleme notlarına](docs/CODE_REVIEW.md) bakın.

> Animasyonlu algoritma haritası: [docs/assets/critical-algorithms.svg](docs/assets/critical-algorithms.svg)

![can-cache critical algorithms](docs/assets/critical-algorithms.svg)

## 1. Kısa Özet

Sistem iki çalıştırılabilir parçadan oluşur:

| Parça | Rol | Önemli sınıflar |
| --- | --- | --- |
| `can-cache-application` | Asıl cache node'u; veri tutar, cluster üyeliğini izler, replikasyon yapar. | `CanCachedServer`, `CacheEngine`, `ClusterClient`, `CoordinationService`, `ReplicationServer`, `RemoteNode` |
| `can-cache-agent` | Stateless edge proxy; client bağlantılarını sağlıklı upstream node'lara taşır. | `TcpProxyServer`, `UpstreamRegistry`, `HealthService`, `SelectionPolicy` |

Temel veri yolu:

```text
client
  -> can-cache-agent (opsiyonel proxy)
  -> CanCachedServer
  -> protocol parser
  -> ClusterClient
  -> CacheEngine veya RemoteNode
  -> ReplicationServer
```

Node tek başına da çalışabilir; cluster aktif olduğunda `ClusterClient` her key için replica setini ring üzerinden seçer ve quorum mantığını uygular.

## 2. Katmanlar

### 2.1. Protocol ve ağ katmanı

`CanCachedServer`, Vert.x `NetServer` üzerinde Memcached text protokolünü okur; komut davranışını
`CacheCommandProcessor` ve immutable `CommandRegistry` üzerinden yürütür. TCP paketleri parçalı gelebileceği için parser state-machine gibi davranır:

1. Komut satırı okunur.
2. Storage komutları için belirtilen byte sayısı kadar payload beklenir.
3. Komut bir `CommandResult` üretmek üzere worker tarafa aktarılır.
4. Yanıt yine Memcached text formatında socket'e yazılır.

Bu katman cluster detayını bilmez; asıl yönlendirme `ClusterClient` üzerinde yapılır.

### 2.2. Bellek içi veri katmanı

`CacheEngine`, key-value verisini segmentlere bölerek tutar. Her `CacheSegment` kendi lock alanına sahiptir; farklı segmentlerdeki key'ler birbirini gereksiz yere bekletmez.

Veri saklama kuralları:

- TTL, absolute expire zamanı olarak taşınır.
- CAS, optimistic update için kullanılır.
- Değerler `StoredValueCodec` ile metadata ve payload birleşimi olarak encode edilir.
- Eviction politikası config ile seçilir; LRU ve TinyLFU ailesi desteklenir.

### 2.3. Cluster yönlendirme katmanı

`ClusterClient`, istemci komutunu cluster operasyonuna çevirir:

- `set`, `delete`, `cas`: sıralanabilir sürüm içeren kayıtlar replica setine uygulanır ve çoğunluk başarı sayılır. Silme işlemi sürümlü bir silme işareti taşır.
- `add` ve `cas`: koşul anahtarın birincil node'unda atomik olarak denetlenir; kabul edilen kayıt replikalara yayılır.
- `get`: replikalar okunur; sürümlü kayıtlarda en yeni sürüm kazanır. Silme veya süresi dolmuş kayıt `null` döner. STRICT QUORUM, tam replica setinin çoğunluğundan yanıt gerektirir. Read-repair açıksa eski replikalara kazanan kayıt gönderilir.
- Ulaşılamayan replica için `HintedHandoffService` kuyruğuna hint yazılır.

### 2.4. Koordinasyon ve replikasyon katmanı

`CoordinationService`, multicast heartbeat ile üyelik bilgisini yönetir. Yeni node keşfedildiğinde TCP join handshake yapılır, node ring'e eklenir ve bootstrap stream başlatılır.

Node'lar arası veri taşıma Memcached text protokolüyle değil, özel binary protokol ile yapılır:

```text
Version-checked APPLY frame:
[CMD_APPLY ('P'):1][keyLen:4][valueLen:4][expireAt:8][key bytes][versioned value bytes]
```

`V` komutu, birincil node'da beklenen değere göre atomik güncelleme yapar. Eski `S` komutu da
mevcuttur; güncel replikasyon yolu sürüm denetimli `P` komutunu kullanır. İç protokol için bütün
cache node'ları aynı build'i çalıştırmalıdır.

`RemoteNode`, uzak node'u `Node<String,String>` arayüzü gibi gösterir. Altında Vert.x `NetClient`, connection pool ve bounded request executor vardır.

## 3. Kritik Algoritmalar

### 3.1. Consistent hash ve replica seçimi

Kod: `ConsistentHashRing`

Ring, her sanal node'u hash, node ID ve vnode numarasıyla sıralar. Aynı hash'e
sahip farklı node'lar halkada ayrı kalır. Key hash'i bulunduktan sonra algoritma
şu sırayla çalışır:

1. Key hash'inden başlayan tail map taranır.
2. Karşılaşılan node'lar `LinkedHashSet` ile tekilleştirilir.
3. Yeterli replica bulunmazsa ring başına sarılır.
4. `replicationFactor` kadar benzersiz node döner.

Bu yaklaşım iki özellik sağlar:

- Node ekleme/çıkarma sırasında sadece ring komşuluğundaki key'ler yer değiştirir.
- Sanal node'lar dağılımı yumuşatır ve tek node'a aşırı yük binmesini azaltır.

### 3.2. Quorum yazma

Kod: `ClusterClient#set`, `ClusterClient#delete`, `ClusterClient#compareAndSwap`

Varsayılan `DEGRADED` politika yazma çoğunluğunu o anda keşfedilen replica setinden
hesaplar. RF=3 ve üç görünür replica için eşik 2'dir. Keşif bir üyeyi çıkardığında
set ve eşik küçülebilir.

`STRICT` için bütün node'larda aynı `app.cluster.strict-members` listesi, RF ve
vnode sayısı kullanılmalıdır. Liste benzersiz `app.cluster.discovery.node-id`
değerlerini içerir. RF=1 için liste belirtilmezse tek üye yerel node'dur. Örneğin:

```properties
app.cluster.replication-factor=3
app.cluster.read-repair.quorum-policy=STRICT
app.cluster.strict-members=cache-1,cache-2,cache-3
```

STRICT, replica yerleşimini bu sabit listeden ve çoğunluk eşiğini yapılandırılan
RF'den hesaplar. Keşif yalnızca erişilebilir endpoint'leri belirler. RF=3'te
kesintiden sonra tek node yazıyı kabul etmez ve quorum okuması miss döner.
ADD/CAS, yapılandırılmış primary'ye ulaşmayı gerektirir. Üye listesi değişikliği
bütün node'ların koordineli yeniden yapılandırılmasını gerektirir.

Akış:

1. Key için replica set seçilir.
2. Her replica üzerinde işlem denenir.
3. Başarılı işlem sayısı quorum'a ulaşırsa client başarılı yanıt alır.
4. Başarısız veya exception atan replica için hint kaydedilir.
5. Leader başarısızlığı quorum da sağlanamıyorsa exception olarak yukarı taşınır.

Yazma acknowledge edilmeden önce bazı replikalara uygulanmış olabilir. Bu durum,
quorum veya handoff kabul hatası sonrasında bir okumanın kısmi yazıyla karşılaşmasına
izin verir.

#### Flush

`flush_all` mevcut üyelere tek bir flush nesli ve aktivasyon zamanı yollar. Her
node deadline'a kendi işlem yolunda ve temizleyicisinde uyar. Önceki neslin
kayıtları okunamaz ve sonraki handoff, repair veya bootstrap ile yeniden
uygulanamaz. Yeni yazılar aktif nesli taşır. Üyeler heartbeat ile flush durumunu
paylaşır ve yeni endpoint rotaya girmeden önce bilinen flush durumunu alır.
Flush ACK'i gönderilen üye setinin tamamı onay verince döner. Bir onay eksik
kalırsa istemci hata alabilir ve flush bir kısım node'da uygulanmış olabilir.
STRICT modunda flush için yapılandırılmış üyelerin tamamı gerekir.

Flush nesli bellek içindedir. Gecikmeli flush için node saatlerinin senkron olması
gerekir. Replika flush komutu ve etkin flush nesli sonrasında üretilen kayıtlar
bütün peer'larda güncel sürüm gerektirir. Dağıtım sırasında eski ve yeni peer'lar
aynı cluster'da çalışırken flush garantisine güvenilmemelidir.

### 3.3. Hinted handoff

Kod: `HintedHandoffService`

Bir replica geçici olarak ulaşılamadığında yazma tamamen kaybolmaz. Koordinatör node, hedef node ID'si altında bir hint kuyruğu tutar:

- `SetHint`: kabul edilmiş kaydı `Node.apply` ile yeniden uygular. Güncel yazma yolunda değer ve
  silme işaretleri sürümlü olduğundan eski hint daha yeni kaydı ezemez; mutlak son kullanma zamanı korunur.
- `DeleteHint` ve `CasHint`: eski doğrudan operasyon API'leri için bulunur. Güncel `ClusterClient`,
  koşullu yazma ve silme dahil kabul edilen sürümlü kayıtları `SetHint` olarak kuyruğa alır.

`CoordinationService`, heartbeat ile node'u tekrar gördüğünde `hintedHandoffService.replay(...)` çağırır.
Replay exception verirse hint kuyruğun başına geri konur; sonraki periyotta tekrar denenebilir.
Sürüm denetiminin reddettiği eski hint kuyruktan düşürülür.

### 3.4. Bootstrap replica filtresi

Kod: `CoordinationService#bootstrapFrom`

Yeni node cluster'a katıldığında mevcut node'dan `CMD_STREAM` ile snapshot alır. Kritik nokta şudur: yeni node her key'i almak zorunda değildir. Güncel davranış, stream'den gelen her key için tekrar ring hesabı yapar:

```text
stream key
  -> ring.getReplicas(key, replicationFactor)
  -> localNode replica setinde mi?
  -> evet: localNode.set(...)
  -> hayır: skip
```

Bu filtre olmazsa bootstrap node gereksiz veri taşır ve ring'in sahiplik modelini kirletir. Filtre, node katılımı sonrası veri dağılımını consistent hashing kararına hizalar.

### 3.5. Read-repair

Kod: `ClusterClient#get`

Read-repair, okuma sırasında replica drift'ini azaltır. Sürümlü kayıtlarda iki mod da erişilebilir
replikaların sürümlerini karşılaştırır; silme işareti de bu karşılaştırmaya katılır:

| Mod | Davranış | Kullanım |
| --- | --- | --- |
| `FAST` | Erişilebilir replikalar arasında en yeni kaydı seçer. | Çoğunluk şartı olmadan sürüm karşılaştırması |
| `QUORUM` | En yeni kaydı seçer; STRICT kullanılıyorsa çoğunluk yanıtı şarttır. | Daha güçlü okuma tutarlılığı |

Onarımın arka planda veya çağrı içinde çalışmasını `app.cluster.read-repair.async` belirler.
Eski, sürümsüz kayıtlar için uyumluluk yolu FAST'ta ilk bulunan değeri, QUORUM'da değer çoğunluğunu kullanır.

QUORUM modunda quorum policy ayrıca seçilir:

| Policy | Quorum hesabı |
| --- | --- |
| `STRICT` | Tam replica set boyutu üzerinden çoğunluk ister. |
| `DEGRADED` | Sadece ulaşılabilen replica sayısı üzerinden çoğunluk ister. |

Repair işleri bounded executor ile çalışır. Aynı key için eş zamanlı repair tekrarı `repairsInFlight` setiyle engellenir ve `rateLimitPerSecond` ile repair üretimi sınırlandırılır.

### 3.6. Anti-entropy

Kod: `AntiEntropyRepairer`

Anti-entropy, okuma beklemeden arka planda replica drift'ini azaltır. Periyodik olarak local snapshot taranır:

1. Local key'in replica seti hesaplanır.
2. Local node o replica setinde değilse key atlanır.
3. Sürümlü kayıtta remote sürüm daha eskiyse veya yoksa local kayıt sürüm denetimiyle uygulanır.
4. Sürümsüz kayıtta eksik/expired replica beklenen değere göre atomik olarak onarılır; farklı canlı değer conflict metriği üretir.

Yeni korumalar:

- Her run için `maxRepairsPerRun` bütçesi vardır.
- Per-key dedupe ile aynı key üzerinde çakışan repair engellenir.
- `repairRatePerSecond` ile onarım hızı sınırlanır.
- `CoordinationService` aynı anda ikinci anti-entropy run başlatmaz.

### 3.7. Pool ve backpressure

Kod: `RemoteNode`, `SocketConnectionPool`, `ConnectionPoolManager`

Uzak node çağrıları iki seviyede sınırlanır:

- Socket sayısı pool boyutuyla sınırlıdır.
- Non-virtual caller, bounded request executor kuyruğuna alınır.

Pool doluysa `acquireConnection()` request timeout süresi kadar boş socket bekler. Executor kuyruğu dolarsa `RejectedExecutionException` kontrollü biçimde communication error'a çevrilir. Böylece sınırsız thread veya sınırsız bekleyen request birikimi oluşmaz.

## 4. Uçtan Uca Akışlar

### 4.1. Yazma akışı

```mermaid
sequenceDiagram
    participant C as Client
    participant S as CanCachedServer
    participant CC as ClusterClient
    participant R as ConsistentHashRing
    participant A as Replica A
    participant B as Replica B
    participant H as HintedHandoff

    C->>S: set user:42
    S->>CC: set(key,value,ttl)
    CC->>R: getReplicas(key, rf)
    R-->>CC: [A,B,C]
    CC->>A: set
    CC->>B: set
    B--xCC: timeout/error
    CC->>H: recordSet(B,key,value,ttl)
    A-->>CC: ok
    CC-->>S: quorum ok if majority reached
    S-->>C: STORED
```

### 4.2. Read-repair akışı

```mermaid
sequenceDiagram
    participant C as Client
    participant CC as ClusterClient
    participant A as Replica A
    participant B as Replica B
    participant Q as Repair Executor

    C->>CC: get user:42
    CC->>A: get
    A-->>CC: value v2
    CC->>B: get
    B-->>CC: value v1
    CC-->>C: v2 (en yeni sürüm)
    CC->>Q: schedule repair(user:42)
    Q->>B: apply user:42 = v2 (sürüm denetimli)
```

### 4.3. Bootstrap akışı

```mermaid
sequenceDiagram
    participant N as New Node
    participant C as CoordinationService
    participant R as Remote Member
    participant Ring as ConsistentHashRing
    participant L as LocalNode

    N->>C: heartbeat discovered
    C->>R: CMD_JOIN
    R-->>C: ACCEPT + epoch
    C->>Ring: add remote node
    C->>R: CMD_STREAM
    R-->>C: key/value chunks
    C->>Ring: getReplicas(key)
    alt local node owns replica
        C->>L: set(key,value,ttl)
    else not in replica set
        C->>C: skip key
    end
```

## 5. Concurrency Modeli

| İş | Çalıştığı yer | Koruma |
| --- | --- | --- |
| Client TCP read/write | Vert.x event loop | Event loop bloklanmaz |
| Cache komutları | Worker executor / virtual thread | Segment lock |
| Coordination heartbeat | Vert.x timer + listener thread | `membershipLock` |
| Membership processing | Bounded coordination executor | Queue capacity |
| Read-repair | Bounded repair executor | Per-key dedupe + rate limit |
| Anti-entropy | Bounded coordination executor | Single-flight + repair budget |
| Remote node request | Bounded request executor + socket pool | Pool timeout + queue rejection |

Bu modelin amacı, arka plan bakım işlerinin client trafiğini boğmasını engellemektir.

## 6. Önemli Konfigürasyonlar

| Ayar | Etki |
| --- | --- |
| `app.cluster.replication-factor` | Her key için kaç replica seçileceği |
| `app.cluster.strict-members` | STRICT için tüm node'larda ortak, virgülle ayrılmış sabit üyelik listesi |
| `app.cluster.virtual-nodes` | Ring dağılımını yumuşatan sanal node sayısı |
| `app.cluster.discovery.*` | Multicast heartbeat ve failure timeout davranışı |
| `app.cluster.coordination.task-threads` | Coordination executor thread sayısı |
| `app.cluster.coordination.task-queue-capacity` | Coordination iş kuyruğu sınırı |
| `app.cluster.coordination.anti-entropy-max-repairs-per-run` | Tek anti-entropy turundaki repair bütçesi |
| `app.cluster.coordination.anti-entropy-repair-rate-per-second` | Anti-entropy repair rate limit |
| `app.cluster.read-repair.mode` | `FAST` veya `QUORUM` |
| `app.cluster.read-repair.quorum-policy` | `STRICT` veya `DEGRADED` |
| `app.cluster.read-repair.max-threads` | Read-repair executor thread sayısı |
| `app.cluster.read-repair.queue-capacity` | Read-repair kuyruğu sınırı |
| `app.cluster.read-repair.rate-limit-per-second` | Read-repair rate limit |
| `app.network.worker-threads` | Client komutlarının worker kapasitesi |

## 7. Failure Modeli

| Senaryo | Davranış |
| --- | --- |
| Replica yazma sırasında timeout olur | Quorum sağlanırsa client başarılı yanıt alır, failed replica için hint yazılır. |
| Quorum sağlanamaz | Operasyon başarısız döner veya leader exception'ı yukarı taşınır. |
| Node heartbeat kesilir | Failure timeout sonrası ring'den çıkarılır. |
| Node geri gelir | Join handshake yapılır, ring'e eklenir, bootstrap ve hint replay tetiklenir. |
| Replica drift oluşur | Read-repair veya anti-entropy eski/eksik sürümü onarır; daha yeni kayıt korunur. |
| Remote pool doyar | Request timeout veya bounded executor rejection ile backpressure uygulanır. |

## 8. Sınırlar ve Bilinçli Tercihler

- Veri bellek içidir; process restart sonrası kalıcılık hedeflenmez.
- Multicast discovery küçük/local cluster için uygundur; cloud ortamlarında gossip veya registry tabanlı discovery gerekebilir.
- Sürümlü kayıtlarda revision ve writer sırası çatışmayı çözer; onarım daha yeni kaydı ezmez. Sürümsüz kayıtların farklı canlı değerleri conflict metriği üretir.
- Silme ve son kullanma işaretleri kapasitesi sınırlı bellekte kalır; eviction, clear veya yeniden başlatma bu korumayı kaldırır.
- Agent stateless proxy olarak tasarlanmıştır; tek başına veri tutarlılığı kararı vermez.

## 9. Kod Okuma Rotası

Dağıtık davranışı anlamak için önerilen sıra:

1. `ConsistentHashRing`
2. `ClusterClient`
3. `HintedHandoffService`
4. `CoordinationService`
5. `ReplicationServer`
6. `RemoteNode`
7. `AntiEntropyRepairer`
8. `CacheEngine` ve `CacheSegment`

Bu sıra, key'in ring üzerinde yer bulmasından başlayıp node'lar arası onarım ve backpressure davranışına kadar aynı zihinsel modeli korur.

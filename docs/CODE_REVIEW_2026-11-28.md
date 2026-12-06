# Can-cache kod incelemesi — 28 Kasım 2026

Bu belge inceleme anındaki durumu kaydeder. Bulguların uygulama karşılıkları
ve güncel cluster sözleşmesi için [düzeltme kaydına](CODE_REVIEW_FIXES.md) bakın.

**Sonuç: 4 P1, 14 P2 ve 3 P3 bulgu açık.** Bunlara ek olarak, quorum ile üyelik
değişiminin birlikte sağladığı tutarlılık garantisi netleştirilmeli. Quarkus 4
derlemesi başarılı olsa da veri temizleme, protokol çerçeveleme ve üyelik değişimi
yollarında doğrulanmış doğruluk sorunları var. Bu çalışma incelemedir; üretim
koduna düzeltme uygulanmadı.

İncelenen taban `13cb43c` ve inceleme başındaki beş çalışma ağacı değişikliğidir:
`AgentMain`, `AgentReadinessCheck`, `HealthService`, `RemoteNode`,
`CanCacheAgentConnector`. Bunlar korundu. Son dosyadaki yeni `Math.clamp` kullanımı
ayrı bir sınır hatası oluşturuyor (bulgu 19); diğer dört değişiklikte doğrulanmış
yeni regresyon bulunmadı. `RemoteNode.has()` ile çağıran koşullar birlikte
tersine çevrilmiş; yalnızca metot adına bakılarak hata sayılmadı.

Kapsam: agent, application, integration-tests ve performance-tests modüllerindeki
141 Java dosyası; dashboard'un 18 JS/MJS dosyası; HTML/CSS/SVG, YAML, Gradle,
Docker/Compose, shell/Python yardımcıları ve ilgili mimari belgeler. Agent tarafında
26 üretim Java sınıfı ile 12 test dosyası; application tarafında cluster'ın 22
üretim dosyası dahil core, protocol, coordination, config, codec, metrics, pubsub
ve başlangıç/kapanış yolları incelendi. Üretilen build çıktıları ve üçüncü taraf
bağımlılıkların iç kodu kaynak incelemesine dahil değildir.

**Doğrulama:** `./gradlew build --console=plain` başarılı: agent 53, application
182, integration yardımcıları 5, performance 13 olmak üzere **253 Java testi**;
ayrıca **26 JavaScript testi**, hata/atlama yok. Shell sözdizimi, iki Python
yardımcısının parse kontrolü ve ana `docker compose config --quiet` geçti.
Bu turda canlı çok node'lu Docker entegrasyonları, browser görsel kontrolleri,
native-image, ARM veya uzun süreli yük testi yeniden çalıştırılmadı. Önceki
raporlardaki canlı test sayıları bu çalıştırmanın sonucu değildir.

Bulgu 15 kaynak akışıyla; diğer numaralı bulgular küçük, kontrollü örneklerle
doğrulandı. [Tekrar üretim paketi](review-reproductions/2026-11-28/README.md)
mevcut cluster'a bağlanmadan çalışır. Bu örnekler otomatik regresyon testi yerine
gözlem çıktısı üretir. P1 önce düzeltilmesi gereken veri/hizmet riski; P2 belirli
bir işlev veya senaryoda hata; P3 daha düşük etkili tanılama/ölçüm sorunudur.

**1. P1 — Başarılı `flush_all` sonrasında eski veri handoff ile geri geliyor.**

Kaynak: [ClusterClient.clear](../can-cache-application/src/main/java/com/cancache/agent/cluster/ClusterClient.java#L463).
Üç replikanın ikisine yazı başarılı, üçüncüsü için hint birikmişken node iyileşip
üçü de başarıyla temizleniyor. Eski hint replay edilince `get(key)=before-flush`;
read repair diğer iki replikayı da eski değerle dolduruyor. Eşzamanlı yeni yazı
veya başarısız clear gerekmiyor. `clear` ayrıca node temizleme hatalarını yutuyor.
`ClusterReviewRepro` çıktısı: `{} {} {}` → `all replicas now restored=true`.
Çözüm, kayıt/handoff/repair/bootstrap/anti-entropy yollarının uyduğu bir flush
nesli veya sürüm sınırı olmalı. Yalnızca yerel hint kuyruğunu silmek, sürmekte olan
işleri ve diğer node'lardaki kopyaları engellemez. Test: başarılı flush ile önceden
yakalanmış her replay/repair türünü yarıştırmak.

**2. P1 — Reddedilen storage gövdesi komut olarak çalıştırılıyor.**

Kaynak: [CacheCommandProcessor:176](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L176),
[CanCachedServer:209](../can-cache-application/src/main/java/com/cancache/agent/net/CanCachedServer.java#L209).
Item sınırını aşan header `ImmediateCommand` hata yanıtı döndürüyor; bildirilmiş
gövde tüketilmeden parser yeniden komut bekliyor. Sınır 16 baytken 17 baytlık
`flush_all\r\nabcdef` gövdesi `CLIENT_ERROR`, ardından `OK`, sonra `ERROR` üretti;
önceden yazılan guard anahtarı silindi. Bu, payload ile komut sınırının kaybolmasıdır;
ayrı bir yetki atlatma iddiası değildir. Çözüm: boyutu bilinen reddedilmiş gövdeyi
sınırlı buffering ile tam tüketmek veya bağlantıyı kapatmak. `ReviewRepro` gerçek
TCP üzerinde gösteriyor. Test, gövdesinde komut benzeri baytlar bulunan aşırı büyük
storage isteğini ve arkasındaki geçerli komutu kapsamalı.

**3. P1 — Başarısız endpoint değişimi sağlıklı node'u halkadan kalıcı çıkarabiliyor.**

Kaynak: [CoordinationService:318](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L318).
Yeni adresin handshake'i doğrulanmadan mevcut node ring'den çıkarılıyor.
Handshake başarısız olunca eski üye `members` içinde kalıyor. Eski geçerli
adresinden heartbeat gelmesi `lastSeen` değerini güncelliyor fakat ring'e yeniden
eklemiyor; sağlıklı heartbeat'ler sürdükçe timeout da bunu onarmıyor.
`MemberRemovalRepro`: `[local, remote]` → `[local]` → geçerli eski heartbeat sonrası
yine `[local]`, `members=[remote]`. Veri erişimi ve replica sayısı etkileniyor.
Önce aday bağlantıyı doğrulayıp ardından üye ve ring durumunu atomik değiştirmek
gerekir. Test, başarısız adres değişimi sonrası eski adresin çalışmasını kapsamalı.

**4. P1 — Multi-get, toplam yanıt bütçesi olmadan heap'i aşabiliyor.**

Kaynak: [CacheCommandProcessor:309](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L309).
Tüm değerler tek `Buffer` içinde birleştiriliyor; tekrar edilen key'ler de tekrar
ekleniyor. Güvenli örnekte bir 4 KiB değer, 512 kez istenince 1.027 baytlık komut
**2.106.373 baytlık** yanıt oluşturdu. Varsayılan 1 MiB item ve 64 KiB header
sınırında tek kısa key'in tekrarı yaklaşık 32 GiB mantıksal yanıta karşılık gelir;
gerçek ayırma çok daha erken başarısız olabilir. Büyük allocation denenmedi.
Bağlantı başına tek komut backpressure'ı, o komutun buffer'ını sınırlamıyor.
Bu önceki raporda açık olan sınırlamadır; somut büyütme yolu nedeniyle burada P1
olarak değerlendirildi. Çözüm: yanıt byte bütçesi veya socket backpressure'ına uyan
parçalı üretim. Test, küçük heap ve tekrarlı anahtarlarla allocation sınırını doğrulamalı.

**5. P2 — Gecikmeli flush, komutu alan sunucuya yeni trafik gelmeden uygulanmıyor.**

Kaynak: [CacheCommandProcessor:483](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L483)
ve [537](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L537).
Deadline processor içinde tutuluyor ve yalnızca onun komutları sırasında kontrol
ediliyor. Aynı cluster'ı kullanan iki TCP sunucusunda A `flush_all 1` kabul etti;
1,15 saniye sonra B eski değeri döndürdü. A'ya `version` gönderilince B miss döndürdü.
Geciken gerçek clear, deadline sonrası başka yerde kabul edilen yazıları da silebilir.
Trafikten bağımsız bir zamanlama ile cluster genelinde uygulanabilen flush sınırı
gerekli. Mevcut entegrasyon testi komutu alan bağlantıyı sorguladığından bunu kaçırıyor.
Gecikmeli flush'ın zaman anlamı [resmî protokolde](https://raw.githubusercontent.com/memcached/memcached/master/doc/protocol.txt)
tanımlı. `ReviewRepro` iki sunuculu durumu kapsıyor.

**6. P2 — Bootstrap sırasında adres değişimi socket'i yanlış havuza iade ediyor.**

Kaynak: [CoordinationService:479](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L479)
ve [534](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L534).
Acquire ile release arasında aynı `RemoteMember` nesnesinin host/port alanları
değişebiliyor. İade yeni endpoint'e, socket eski endpoint'e ait oluyor.
`BootstrapEndpointRaceRepro`, iki TCP peer ve latch ile yeni havuzdan eski porta
bağlı socket alındığını gösterdi: yeni havuz `total=1, idle=2`, eski havuz `active=1`.
Eski bootstrap'ın `completeBootstrap` çağrısı yeni üyenin durumunu da etkileyebilir.
Acquire edilen havuz/lease immutable tutulmalı; tamamlanma üyelik nesliyle
doğrulanmalı. Test: stream sürerken aynı node ID'nin endpoint'ini değiştirmek.

**7. P2 — Hash çakışması node'ları birbirinin üstüne yazıyor.**

Kaynak: [ConsistentHashRing:28](../can-cache-application/src/main/java/com/cancache/agent/cluster/ConsistentHashRing.java#L28),
[varsayılan hash](../can-cache-application/src/main/java/com/cancache/agent/config/AppConfig.java#L89).
Bir integer konuma tek node yazılıyor; silerken sahipliği kontrol edilmiyor.
Geçerli `Aa` ve `BB` ID'leri `Arrays::hashCode` ile bütün vnode suffix'lerinde
çakışıyor. İkisi eklendiğinde yalnızca `BB` kalıyor, `Aa` çıkarıldığında ring boşalıyor.
Farklı discovery sırası farklı yönlendirme de üretebilir. `ClusterReviewRepro`
64 vnode ile gösteriyor. Çözüm: çakışmayı koruyan deterministik token/node sırası
ve sahiplik kontrollü silme. Daha güçlü hash tek başına doğruluk garantisi değildir.

**8. P2 — Removal callback'leri segment kilidi altında deadlock ve kapasite aşımı yaratıyor.**

Kaynak: [CacheSegment:80](../can-cache-application/src/main/java/com/cancache/agent/core/CacheSegment.java#L80),
[CacheEngine:649](../can-cache-application/src/main/java/com/cancache/agent/core/CacheEngine.java#L649).
Eviction/insert tamamlanmadan dış listener çağrılıyor. Kapasite 1 iken listener'ın
bir kez yeniden yazması fiziksel boyutu 2 yaptı (`CoreRepro`). İki segmentte
eşzamanlı delete, callback'lerinde karşı segmente yazınca JVM gerçek deadlock
tespit etti (`CoreDeadlockRepro`). Dahili sunucu listener'ı yalnızca sayaç güncelliyor;
deadlock senaryosu ek API listener'ı gerektiriyor. Bildirimler mutasyon sırasında
toplanıp kilit bırakıldıktan sonra sırası korunarak iletilmeli. Testlerde expiry
sırasında callback reinsertion var; eviction ve çapraz segment senaryosu yok.

**9. P2 — Ayrılan veya başarısız aday endpoint'lerin havuzları sınırsız tutuluyor.**

Kaynak: [ConnectionPoolManager:50](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/ConnectionPoolManager.java#L50),
[CoordinationService:651](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L651).
Manager map'i yalnızca uygulama kapanırken temizleniyor. Prune, RemoteNode'un ayrı
istemcisini kapatıyor; manager havuzunu kapatmıyor. `MemberRemovalRepro`: prune
sonrası `members=0`, tutulan havuz `2`, eski endpoint'te bir açık idle socket.
Idle süresi yalnızca sonraki acquire/release sırasında denetlendiği için bir daha
kullanılmayan havuzlar kapanmıyor. Node/adres değişimi arttıkça map, socket ve
buffer birikiyor. Endpoint retirement, aktif lease'leri güvenli kapatma ve
başarısız aday havuzları için sınırlı/periyodik temizlik gerekli.

**10. P2 — Kopan bağlantı havuz bekleyicisini uyandırmıyor.**

Kaynak: [RemoteNode:361](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/RemoteNode.java#L361)
ve [420](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/RemoteNode.java#L420).
Bekleyen yalnızca idle socket kuyruğuna bakıyor; close handler kapasiteyi boşaltınca
yeni bağlantı açma hakkını yeniden kontrol etmiyor. `PoolWaitRepro`: havuz boyutu 1,
ilk bağlantı 250 ms sonra kopuyor; ikinci çağrı yaklaşık 5.000 ms sonunda timeout,
sunucunun kabul ettiği toplam bağlantı hâlâ 1. Yeni bağlantı kabul edilebilecekken
çağrı başarısız oluyor. Kapasite ve kuyruğu birlikte yöneten uyandırma/permit
mekanizması veya deadline içinde sınırlı yeniden kontrol gerekli.

**11. P2 — Mutlak TTL, storage gövdesini beklerken ileri kayıyor.**

Kaynak: [CacheCommandProcessor:183](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L183),
[267](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L267)
ve [630](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L630).
Unix deadline header okunurken göreli süreye çevriliyor, gövde gelince yeni
`now` değerine ekleniyor. `ReviewRepro` gövdeyi deadline sonrasında teslim etti;
değer hâlâ okunabildi, gerçek bitiş yaklaşık 1,05 saniye ilerideydi. Gecikme
arttıkça kayma artar. Mutlak deadline pending komutta korunmalı; kalan TTL yazma
anında hesaplanmalı. [Resmî expiration tanımı](https://raw.githubusercontent.com/memcached/memcached/master/doc/protocol.txt)
mutlak zamanın böyle uzatılmasına izin vermez. Test, parçalı storage gövdesini
deadline öncesi/sonrası göndermeli. ReplicaRecord'un iç StoredValue expiry kontrolü
ayrıca incelendi; başka bir iç/dış TTL uyumsuzluğu doğrulanmadı.

**12. P2 — `curr_items`, tek fiziksel key için sınırsız artabiliyor.**

Kaynak: [CacheCommandProcessor:203](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L203),
[CanCachedServer:90](../can-cache-application/src/main/java/com/cancache/agent/net/CanCachedServer.java#L90).
Artış mantıksal yokluk üzerinden, azalış fiziksel yerel engine removal üzerinden
yapılıyor. Sürüm kayıtlarının süresi geçmiş durumu fiziksel engine TTL olmadan
tutması bu iki sayımı ayırıyor. Aynı key'e 100 anında süresi dolan set sonucunda
`curr_items=100`, fiziksel key=1, expiration index=0, get=miss. Eşzamanlı ve
replike yazılar da request-local/storage-local sayımlarını karıştırıyor.
Önce metriğin canlı mantıksal değer mi yerel tutulan kayıt mı saydığı tanımlanmalı,
sonra ilgili storage geçişinden hesaplanmalı. `ReviewRepro` sapmayı gösteriyor.

**13. P2 — Geçerli unsigned 32-bit flags reddediliyor.**

Kaynak: [CacheCommandProcessor:150](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L150)
ve [319](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java#L319).
`Integer.parseInt` nedeniyle `4294967295` için `CLIENT_ERROR numeric value expected`
alınıyor; negatif flags ise kabul ediliyor. [Modern memcached flags alanı](https://raw.githubusercontent.com/memcached/memcached/master/doc/protocol.txt)
unsigned 32-bit'tir. Bit deseni içeride int tutulabilir, ancak unsigned parse ve
format gerekir. Test: `2147483648`, `4294967295`, negatif ve 32-bit dışı değerler.
Mevcut sınır hatası `ReviewRepro` ile doğrulandı.

**14. P2 — Legacy CAS, geçmiş expiry için token kontrol etmeden siliyor.**

Kaynak: [ReplicationServer:672](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/ReplicationServer.java#L672).
Wire `X` isteğinin expiry'si geçmişse doğrudan delete ve success uygulanıyor.
`LegacyCasRepro` gerçek TCP'de yanlış token `-1`, expiry `1` ile `T` yanıtı aldı;
canlı değer `null` oldu. **Kapsam:** güncel ClusterClient daha yeni `P`/`V` yollarını
kullanıyor; hata desteklenen eski `Node.compareAndSwap`/`X` yolunda. Süresi geçmiş
koşullu komut tokenı atlayarak mutasyon yapmamalı; mevcut yeni komutlarla tutarlı
reddetme ve wire regresyon testi gerekli.

**15. P2 — Heartbeat replication adresi yerine client arayüzünü duyuruyor.**

Kaynak: [CoordinationService:630](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L630)
ve [662](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L662).
Payload `clientAdvertisedHost` ile replication portunu birleştiriyor. Belirli bir
`app.network.host`, `replication.advertise-host` değerinin önüne geçiyor. Client ve
replication farklı arayüzlere bağlanırsa peer yanlış adrese handshake yapıyor.
Kaynak akışıyla doğrulandı; bu turda çok arayüzlü ağ testi yapılmadı. İki endpoint
ayrı duyurulmalı, join ile heartbeat aynı replication adresini kullanmalı.
Test, farklı client/replication host konfigürasyonuyla üretilen paketleri doğrulamalı.

**16. P2 — Genel bakış trafik grafiği veri boşluğunu güncel örnek gibi gösteriyor.**

Kaynak: [model.js:35](../can-cache-agent/src/main/resources/META-INF/resources/agent/modules/model.js#L35),
[app.js:42](../can-cache-agent/src/main/resources/META-INF/resources/agent/app.js#L42),
[chart.js:15](../can-cache-agent/src/main/resources/META-INF/resources/agent/views/chart.js#L15).
Hata/duraklatmada yalnızca node karşılaştırmasının baseline'ı sıfırlanıyor.
Genel bakış, aradan ne kadar zaman geçtiğine bakmadan delta hesaplayıp çizgiyi
birleştiriyor. `overview-gap.mjs`: 60 saniyelik kesinti sonrası 1.000 B/s örnek;
10 dakikalık boşluk sonrası 90 saniyelik pencerede 600 saniyenin 100 B/s ortalaması.
Bu süreyi son kısa aralığın ölçümü gibi göstermek yanıltıcı. Genel bakış da hata,
pause ve uzun aralıkta baseline bırakmalı, ölçüm başlangıç/bitişini korumalı,
boşluklarda çizgiyi kesmeli. Karşılaştırma ekranındaki ilgili testler geçiyor;
aynı senaryolar genel bakış için eksik.

**17. P2 — Kabul edilen registration lease ile gerçek ömrü uyuşmuyor.**

Kaynak: [AgentConfigValidator:58](../can-cache-agent/src/main/java/com/cancache/agent/config/AgentConfigValidator.java#L58),
[UpstreamRegistry:75](../can-cache-agent/src/main/java/com/cancache/agent/service/UpstreamRegistry.java#L75),
[RegistrationService:244](../can-cache-agent/src/main/java/com/cancache/agent/service/RegistrationService.java#L244).
Validator 1 ms'den itibaren kabul ediyor; registry en az 1.000 ms uyguluyor;
ACK orijinal TTL'yi bildiriyor. `LeaseRepro` gerçek listener'da 100 ms ayarıyla
`lease-ms=100` aldı, gerçek deadline 1.000 ms ve kontrollü saatte 500 ms sonra
node hâlâ seçilebilir durumdaydı. Varsayılan 15 saniye etkilenmiyor. Ya kabul
edilen süre aynen uygulanmalı ya validator en az 1 saniye istemeli; ACK etkili
değeri bildirmeli. TTL sınırı, ACK ve seçim aynı testte kontrol edilmeli.

**18. P2 — Application launcher, `JAVA_HOME` ile seçilen JDK'yi kullanmıyor.**

Kaynak: [script.sh:19](../can-cache-application/script.sh#L19).
Gradle Java 25 ile paketliyor; script `exec java` ile PATH'teki runtime'ı seçiyor.
Bu ortamda `JAVA_HOME` açıkça Java 25 iken PATH Java 21 olduğunda launcher anında
`UnsupportedClassVersionError` verdi: class version 69, runtime en fazla 65.
Komut `JAVA_HOME=/home/tnnhn/.sdkman/candidates/java/25-amzn timeout 10 bash
can-cache-application/script.sh` ile doğrulandı; servis dinlemeye başlamadı.
JAVA_HOME/JAVA seçimi diğer launcher'larla tutarlı yapılmalı ve runtime sürümü
başlangıçta doğrulanmalı. PATH zaten 25 olduğunda bu hata görülmez.

**19. P3 — Yeni `Math.clamp` çağrısı startup beklemesinin son 99 ms'sinde hata veriyor.**

Kaynak: [CanCacheAgentConnector:138](../can-cache-application/src/main/java/com/cancache/agent/net/CanCacheAgentConnector.java#L138).
`remainingMillis` 1–99 iken alt sınır 100, üst sınır daha küçük; `Math.clamp`
exception atıyor. 50 ms startup bütçesiyle gerçek private wait metodu
`IllegalArgumentException: 100 > 49` üretti (`ReviewRepro`; `netClient=null` ile
başarısız deneme yolu çalıştırıldı, gerçek startup TCP bağlantısı kurulmadı). Bu, başarısız bağlantı
denemesinden sonraki hata yoludur; sağlıklı bağlantının mutlaka engellendiği
gösterilmedi. Etkisi son beklemeyi kesmek ve anlamlı erişilememe hatasını kaybetmek.
Önceki `min(max(...), remaining)` ifadesi veya son kısa aralığın açık işlenmesi
gerekli. Kalan süre için 0, 1, 99, 100 ms sınırları test edilmeli.

**20. P3 — Eviction sayacı kapasite eviction'ını saymıyor.**

Kaynak: [CacheSegment:80](../can-cache-application/src/main/java/com/cancache/agent/core/CacheSegment.java#L80),
[CacheEngine:607](../can-cache-application/src/main/java/com/cancache/agent/core/CacheEngine.java#L607).
`cache_evictions` yalnızca cleaner'ın expire ettiği kayıtlarla artıyor. Kapasite
1 örneğinde gerçek eviction olmasına karşın sayaç 0 (`CoreRepro`). Removal nedeni
taşınıp capacity eviction ve expiry ayrı ölçülmeli; lazy/aktif expiry tutarlı
sayılmalı. Aksi hâlde kapasite baskısı grafikleri gerçeği yansıtmaz.

**21. P3 — Tek delete iki silme olayı yayımlıyor.**

Kaynak: [CacheEngine:363](../can-cache-application/src/main/java/com/cancache/agent/core/CacheEngine.java#L363)
ve [643](../can-cache-application/src/main/java/com/cancache/agent/core/CacheEngine.java#L643).
`segment.remove` removal callback üzerinden yayımlıyor; `delete` tekrar yayımlıyor.
Kayıt tutan Broker ile tek başarılı silmede iki `keyspace:del` çağrısı gözlendi
(`CoreRepro`). Yayının tek sahibi olmalı. Broker'ın public subscribe API'sinin
olmaması önceki belgelerdeki ayrı sınırlamadır; bu bulgunun mevcut etkisi API
uzantısı/özel Broker kullananlarla sınırlıdır.

**Quorum ve üyelik sözleşmesi ayrıca ele alınmalı.**

[ClusterClient:183](../can-cache-application/src/main/java/com/cancache/agent/cluster/ClusterClient.java#L183)
ve [225](../can-cache-application/src/main/java/com/cancache/agent/cluster/ClusterClient.java#L225)
quorum eşiğini mevcut ring'in döndürdüğü replica sayısından hesaplıyor.
[Prune](../can-cache-application/src/main/java/com/cancache/agent/cluster/coordination/CoordinationService.java#L651)
RF=3 içinden iki üyeyi çıkarınca eşik 1'e düşüyor; STRICT okuma da bunu kullanıyor.
`StrictQuorumRepro`, QUORUM/STRICT ve RF=3 ile üç node'dan ikisini ring'den
çıkardıktan sonra `SET=true`, `GET=single-node-value` sonucunu doğruladı; yeni
değer yalnızca kalan node'da vardı. Üyelik silme davranışı kontrollü uygulanmıştır,
gerçek bir ağ bölünmesi yaratılmamıştır.
Bu yüzden [mimari belgedeki](../ARCHITECTURE.md#L108) koşulsuz “RF=3 → quorum=2,
çoğunluk kaybında yazma yok” anlatımı gerçekte garanti değil. Kaynak akışından
çıkarım: partition'ların yerel ring'leri farklılaşırsa conditional-write primary'leri
de farklılaşabilir; ayrı ADD/CAS kabulü engellenmiş sayılmaz. Çok makineli
split-brain testi bu turda yapılmadı. Sabit quorum paydası tek başına yeterli
çözüm değildir; voting membership, üyelik nesli/fencing ve availability tercihi
açıkça tanımlanmalı. Sonra prune sonrası STRICT ve iki partition'da conditional
write testleri eklenmeli. Güçlü tutarlılık beklentisi varsa bu karar P1 düzeyinde
ele alınmalıdır.

Önceki iki P1 için yapılan expiration-index ve bounded-handoff düzeltmelerinde
eski sınırsız metadata/kuyruk hatasının geri geldiği doğrulanmadı. Buradaki havuz
birikmesi farklı bir kaynak yaşam döngüsüdür. Handoff limitinde kısmi yazı ve açık
hata dönmesi; tombstone'un eviction/restart sonrası dayanıklı olmaması; agent'ın
IPv4/A kaydı kapsamı; Java serialization'ın güvenilen veri gerektirmesi; browser
geçmişinin yerel/sınırlı oluşu mevcut tasarım sınırları olarak ayrıldı.

Application shutdown sırasında kabul edilmiş komutları drain etme eksikliği de
önceki rapordan açık kalıyor; yeni bulgu sayısına dahil edilmedi. Protokol aralığı
dışındaki `Long.MAX_VALUE` exptime, `Duration.toMillis` taşmasıyla bağlantıyı
kapatabiliyor (`ReviewRepro`); düşük öncelikli input validation eki olarak tutuldu.

İlk düzeltme sırası: flush generation ve framing; üyelik replacement/lease
yaşam döngüsü; toplam yanıt belleği; TTL/koşullu mutasyon ve callback kilitleri;
ardından metrik ve dashboard tutarlılığı. Yeni testler mevcut başarılı yolları
tekrarlamak yerine bu rapordaki kesinti, sınır ve eşzamanlılık senaryolarını
yakalamalı. İnceleme tüm ilk taraf kaynak gruplarını kapsar; tüm olası yürütmelerin
hatasızlığı, üretim kapasitesi veya karşılaştırmalı hız artışı sonucu çıkarılamaz.

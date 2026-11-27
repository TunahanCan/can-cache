# Quarkus 4 geçişi ve kod incelemesi

Tarih: 27–28 Kasım 2026. Hedef: Quarkus 4.0.1, Java 25, Vert.x 5.2.3.

İnceleme dört modülün kaynak kodunu, testlerini, agent panelini, Gradle yapılandırmasını,
Docker dosyalarını ve yerel çalıştırma betiklerini kapsar. Önceden yapılmış kullanıcı
değişiklikleri korunmuştur. Bulgular statik inceleme, bağımlılıkların kaynakları ve aşağıda
belirtilen çalıştırmalarla değerlendirilmiştir; her olası dağıtık sistem davranışının
doğrulandığı veya ölçülmüş bir hız artışı sağlandığı anlamına gelmez.

## Düzeltilen bulgular

| Öncelik | Sorun ve somut etkisi | Uygulanan düzeltme ve kontrol |
| --- | --- | --- |
| P1 | Gradle Java 21 ile çalışırken Java 25 sınıflarını Quarkus paketleme sırasında yükleyemiyordu. | İki Quarkus modülünde kod üretimi ve build worker JVM'i Java toolchain'den seçilir. Java 21 daemon ile paketleme doğrulanır. |
| P1 | `RemoteNode.close()` ölü node temizliğinde event loop üzerinde Future bekleyerek döngüyü kilitleyebiliyordu. | Event loop üzerinde asenkron kapanış; senkron uzak komutlar event loop'ta erken reddedilir. Kontrollü Future testleri. |
| P1 | Bağlantı timeout/interrupt sonrasında tamamlandığında havuz dışında socket kalıyor, kapanışta bekleyen istekler timeout'a kadar açık kalabiliyordu. | Geç gelen socket kapatılır, bekleyen promise hata ile tamamlanır; `andThen` havuz yeniden kullanımından önce handler temizliğini tamamlar. |
| P1 | Kesilmiş bootstrap akışında EOF başarı sayılıyor ve eksik veri sonraki heartbeat'te yeniden istenmiyordu. | Yalnız açık bitiş işareti başarı sayılır; tamamlanmamış aktarım sonraki heartbeat'te tekil olarak yeniden denenir. Gerçek TCP peer ile kesilme ve bozuk uzunluk testleri. |
| P1 | Anti-entropy hız sınırı, hızlı cevaplanan anahtarların çoğunu atlayıp 30 saniye sonraki tura bırakıyordu; canlı testte eksik replika 60 saniyede onarılamadı. | Her replica kontrolü worker üzerinde kesilebilir beklemeyle hızlandırılmadan sırayla yürütülür. Tur bütçesi ve turlar arası hız sınırı korunur; sahte saat/bekleyiciyle çoklu anahtar, iptal ve devam testleri. |
| P1 | Replikasyon uzunlukları ve yavaş alıcıya yazılar sınırsız bellek büyümesine izin veriyordu. | Paylaşılan alan uzunluğu sınırları; worker/yanıt sırasında okumayı durdurma; snapshot parçalarını timeout ile sırayla yazma. Normal maksimum payload da test edilir. |
| P1 | Uzun TTL ile aynı anahtarı tekrar yazmak eski expiration kayıtlarını biriktiriyordu. | Segment kilidi altında anahtar başına tek kayıt tutan indeksli min-heap; overwrite/CAS/replay günceller, silme/eviction/clear kaydı kaldırır. Güncelleme ve amortize silme O(log n); metadata canlı expiring-key sayısıyla sınırlıdır. |
| P1 | Uzun node kesintisinde handoff kuyruğu sınırsız büyüyordu. | Global ve node başına adet/bellek bütçesi, hedef node sayısı ve backlog yaşı sınırı; replay sırasında tutulan kayıtlar da bütçeye dahildir. Kapasite reddi istemciye açık hata olarak döner, kabul edilmiş ipuçları sessizce düşürülmez. |
| P1 | Handoff kuyruğuna ekleme, boş kuyruğun kaldırılması ve eşzamanlı replay arasında ipuçları kaybolabiliyordu. | Node başına atomik enqueue/removal ve tek replay; başarısız aktarılan ipucu kuyrukta kalır. |
| P2 | Agent config doğrulaması listener'larla aynı startup önceliğindeydi; kullanılmayan CDI proxy injection'ları sıralama sağlamıyordu. | Validator `@Startup(1)` ile önce çalışır; public registration token ve DNS ayarları listener açılmadan doğrulanır. Paketlenmiş uygulamada negatif başlangıç kontrolü. |
| P2 | Fallback Vert.x producer'ı Quarkus tarafından kullanılmadığından event loop/worker ayarları etkisizdi. | `VertxOptionsCustomizer` yönetilen örneği yapılandırır; komut ve replikasyon worker'ları açıkça boyutlandırılır. Gerçek CDI container'ında event loop sayısı test edilir. |
| P2 | Cache TCP bağlantısı worker çalışırken yeni girdiyi ve yavaş istemciye yanıtları biriktirebiliyordu. | Bağlantı başına tek komut/yanıt; pause/resume ve write Future tamamlanması. 64 KiB komut satırı sınırı, parçalı CRLF ve pipeline/quit testleri. |
| P2 | Segment sayısı kapasiteden büyükken cache sınırı aşılabiliyor, bölme kalanı kapasiteyi eksiltiyordu. | Segment sayısı kapasiteyle sınırlandırılır, kalan kapasite dağıtılır; küçük ve bölünmeyen kapasite testleri. |
| P2 | Çok büyük TTL değerleri milisaniyeye dönüşümde taşabiliyordu. | Cache ve uzak istek yolunda `Long.MAX_VALUE` ile sınırlandırma. |
| P2 | Timer min/max/örnek indeksi yarışları ve kullanılmayan sıfır örnekleri yüzdelikleri bozuyordu. | Tutarlı kayıt/snapshot; yalnız gerçek örnekler üzerinden yüzdelik hesabı. Eşzamanlı kayıt ve az örnek testleri. |
| P2 | DNS istemcisi servis kapanışında açık kalıyor; panel sağlıklı upstream yokken de “Hazır” gösterebiliyordu. | DNS kaynağı kapanır; panel hazır durumu sağlıklı node ve etkin registration listener'ını dikkate alır. |
| P2 | Entegrasyon modülü Jackson 2/JUnit 5 sürümlerini sabitleyip uygulama platformundan ayrılıyordu. | Quarkus BOM, Jackson 3 `JsonMapper`/`JsonNode` ve güncel JUnit platformu ortak kullanılır. |
| P3 | Panel testleri normal Gradle build dışında kalıyordu. | `dashboardTest` artık `check` bağımlılığıdır. Node.js 22+ gereksinimi belgelenir; Docker yalnız `quarkusBuild` ile paketler. |

## Quarkus 4 özelliklerinin projeye uygulanması

- **Vert.x 5 Future API:** eski callback overload'ları kaldırıldı; tamamlanma sırası ve hata yolları korundu.
- **Yönetilen kaynaklar / CDI 5:** Vert.x yaşam döngüsü Quarkus'ta kalır. `CacheEngine` ve
  `ClusterClient` producer'larında `@AutoClose`, yalnız `close()` çağıran disposer'ların yerini alır.
  Öncelik gereken validator için `@Startup` korunur. Geçiş gerekçeleri
  [resmî Quarkus 4 kılavuzuyla](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0) kontrol edilmiştir.
- **Native transport:** agent ve application, BOM yönetimindeki Linux x86_64/aarch64 epoll ve
  io_uring kütüphanelerini içerir. `quarkus.vertx.native-transport=if-available` uygun transport'u
  seçer, kullanılamadığında NIO'ya döner. Bu ayar build zamanında belirlenir. io_uring için
  `-Dquarkus.vertx.native-transport-type=io-uring` ile yeniden paketleme ve hedef kernel üzerinde
  ölçüm gerekir. ARM/io_uring bu incelemede ayrıca çalıştırılmamıştır.
  Gradle worker/test/dev JVM'leri, Docker entrypoint'leri ve yerel başlatıcılar Java 25 için
  `--enable-native-access=ALL-UNNAMED` kullanır. Canlı yerel çalıştırmada dört süreçte de epoll doğrulandı.
  [Native transport referansı](https://quarkus.io/guides/native-transport-reference/).
- **Jackson 3 / JUnit 6:** uygulama ve entegrasyon testleri platformun yönettiği sürümleri kullanır.
- **Paketleme:** application, remote development/reaugmentation kullanmadığı için `fast-jar`
  üretir; `quarkus-app/quarkus-run.jar` çalıştırma yolu korunur.
- **Otomatik kazanımlar:** Netty 4.2 allocator ve mevcut Micrometer bağımlılıklarının sağladığı
  Dev UI observability Quarkus platformundan gelir. Bunlar için ek ölçüm altyapısı eklenmedi.
  [Quarkus 4 sürüm notları](https://quarkus.io/blog/quarkus-4-0-released/).

HTTP/3, Quarkus Data/Hibernate, yeni REST virtual-thread varsayılanı, Signals ve ek telemetry
extension'ları ihtiyaç olmadan eklenmedi. Veri yolu TCP cache protokolüdür; mevcut HTTP handler'ı
bellekteki durum verisini döndürür. Uzak I/O yapan koordinasyon/repair görevleri ve yük üreticisi
zaten virtual thread kullanır. AOT/native image ayrı paketleme ve hedef ortam testi gerektirir.

## Bellek sınırları ve handoff kabul politikası

Expiration indeksi, her segmentin veri kilidiyle birlikte güncellenir. Bir anahtarın eski TTL kaydı
sonraki değeri silemez; TTL kaldırılınca indeks kaydı da hemen kaldırılır. Temizleyici aynı anda
tek iş çalıştırır; yavaş removal callback'leri yeni temizleme işlerinin sınırsız kuyruğa alınmasına yol açmaz.
`cache_expiration_entries` metriği tutulan expiration kayıtlarını gösterir. Büyük indeksler küçülünce
arka diziler de seyrek, amortize yeniden kurmayla küçültülür; `clear` bunları bırakır.

Handoff ayarlarının tamamı `app.cluster.hinted-handoff.` öneki altındadır:

| Ayar | Varsayılan |
| --- | ---: |
| `max-hints-per-node` | 10.000 |
| `max-hints` | 100.000 |
| `max-bytes-per-node` | 16 MiB (16.777.216 byte) |
| `max-bytes` | 64 MiB (67.108.864 byte) |
| `max-nodes` | 256 |
| `max-age` | 1 saat (`PT1H`) |

Byte bütçesi tutulan String içeriklerini UTF-16 üzerinden ve sabit bir metadata payıyla tahmin eder;
JVM'in ölçülmüş toplam heap tüketimi değildir. Adet ve node sınırları ayrıca metadata büyümesini sınırlar.
Aynı node/key için kuyruk sonundaki ardışık sürümlü SET kayıtları, sürüm sırasını koruyarak birleştirilebilir;
replay edilen kayıtlar ve CAS/delete sıralaması bu optimizasyonun dışındadır.

Kapasite dolarsa veya hedef node'un en eski bekleyen kaydı `max-age` sınırına ulaşırsa yeni hint
reddedilir. Önceden kabul edilmiş kayıtlar silinmez; node dönünce replay edilir. Sürümlü silme ve
expiration işaretleri bu yaş nedeniyle düşürülmez. Eski, sürümsüz TTL kayıtları ise ömürleri dolduğunda
atılır; replay kalan TTL ile yapılır. Böylece kesinti süresi TTL'yi uzatmaz.

Replay sırasında yazının `false` dönmesi tek başına eski sürüm kanıtı sayılmaz: sürümlü kayıt,
replikada aynı kayıt veya daha yeni sürüm doğrulanınca emekli edilir; kapasite nedeniyle reddedilen
kayıt tekrar denenmek üzere tutulur. `hinted_handoff_pending_hints`, `hinted_handoff_pending_bytes`,
`hinted_handoff_pending_nodes` ve `hinted_handoff_oldest_age_seconds` metrikleri backlog'u izler;
rejected/coalesced/expired/obsolete sayaçları kabul ve replay kararlarını ayırt eder.

`ClusterClient` handoff reddini quorum sağlansa da başarıya çeviremez. Text protokolü
`SERVER_ERROR hinted handoff capacity exceeded` döndürür; `noreply` ve pipeline sıralaması korunur.
Erişilebilir replikalara yazı uygulanmış olabilir: hata bir rollback garantisi vermez. Handoff hâlâ
bellek içidir; süreç yeniden başlatıldığında kalıcı olarak saklanmaz.

## Agent: node karşılaştırma ve trafik analizi

`/agent/` panelindeki **Karşılaştırma** ekranı 2–4 node'u aynı zaman aralıklarıyla karşılaştırır:
giriş/çıkış/toplam trafik hızı, aktif ve bekleyen bağlantılar, seçili node'lar arasındaki trafik payı,
aralıktaki hata artışı ve toplam sayaçlar. Instance listesinden node seçilebilir; liste bağlantı yükü,
toplam trafik veya hata sayısına göre sıralanabilir. Gözlenen ortak aralıklar CSV olarak indirilebilir.

90 saniye, 3 dakika ve 5 dakika pencereleri yalnız açık tarayıcı oturumunda toplanan örnekleri kullanır.
Agent restart, sayaç sıfırlanması, saat geri gidişi, kaybolan node ve polling kesintisi yeni baseline
gerektirir; grafik eksik aralıklar arasında yapay çizgi oluşturmaz. Duraklatılmış ve eski veriler
canlı ölçüm gibi gösterilmez. Sayaçlar agent üzerinden geçen TCP trafiğini ölçer; cache içi replikasyon
trafiğini, işlem/saniye sayısını veya komut gecikmesini temsil etmez.

## Kalan bulgular ve sınırlar

1. **P2 — tek multi-get yanıtı:** [CacheCommandProcessor.handleGet](../can-cache-application/src/main/java/com/cancache/agent/net/protocol/CacheCommandProcessor.java) birden çok büyük değeri tek
   `Buffer` içinde toplar. Bağlantı kuyruğu artık sınırlıdır, ancak tek yanıtın toplam boyutu için
   ayrıca byte bütçesi veya akışlı cevap tasarımı gerekir.
2. **P2 — uygulama kapanışı:** cache node'u listener/socket'ları kapatır; worker executor'ın
   close Future'ı bütün iş komutlarının tamamlandığı anlamına gelmez. Agent'ın drain davranışından
   bağımsız olarak, node için kabul edilmiş komutları sayan bir shutdown drain tasarımı gerekir.
3. DNS discovery A kaydı/IPv4-hostname ile sınırlıdır; IPv6/AAAA uçtan uca doğrulanmamıştır.
   `Broker` içinde yayın yolu var, ancak abonelik oluşturma API'si yoktur. `JavaSerializerCodec`
   yalnız güvenilir veri içindir; mevcut ağ protokolü bunu doğrudan kullanmaz.

Replikasyon key/node-id alanları en çok 64 KiB, encoded değerler ise
`min(Integer.MAX_VALUE, 2 * max-item-size-bytes + 4096)` byte kabul eder. Bu pay mevcut iç içe
Base64/metadata biçimini kapsar. Cluster node'larında aynı build ve item-size ayarı kullanılmalıdır.

## Doğrulama

`./gradlew build` Java 21 daemon ve Java 25 toolchain ile başarılı:

| Kapsam | Geçen test |
| --- | ---: |
| Agent Java | 53 |
| Application Java | 182 |
| Entegrasyon istemcisi birim testleri | 5 |
| Performans aracı birim testleri | 13 |
| Panel JavaScript | 26 |

253 Java ve 26 panel testinde hata/atlama yok. Yeni kapsam bağlantı iptali/kapanışı,
bootstrap retry, frame sınırları, slow-write sıralaması, handoff yarışları, cache kapasitesi,
TTL taşması, sayaçlar, etkin thread ayarları ve panel hazır durumunu içerir. Son eklemeler:
100.000 TTL değişikliği, uzun TTL overwrite/CAS/replay ve eşzamanlı temizleme; handoff adet/byte/node/yaş
sınırları, aynı key birleştirme, in-flight bütçesi, kalan TTL, kapasite reddinden sonra replay ve gerçek TCP
üzerinden overload/pipeline/noreply; node karşılaştırma hesapları, reset/gap davranışı ve CSV güvenliği.

Son paketle geçici topolojide `run-integration-tests.sh --local --destructive` ile **22/22 entegrasyon testi**
geçti; flush testleri yalnız bu doğrulama için oluşturulan kümede çalıştırıldı. Eksik replikanın
istemci okuması olmadan onarıldığı anti-entropy testi de geçti.

`app.cluster.coordination.anti-entropy-repair-rate-per-second` replica kontrolü/saniye olarak
uygulanır; sağlıklı replica kontrolleri de bu hız ve tur bütçesini tüketir. Bekleme coordinator
worker'ında yapılır, event loop üzerinde çağrı reddedilir.

Paketlenmiş agent, public registration için token yokken proxy listener açılmadan reddedildi.
Geçici yerel agent + üç node topolojisinde epoll, tam üyelik, agent üzerinden
add/duplicate-add/get/set/delete ve üç node üzerinden okuma doğrulandı.

Paketlenmiş panel gerçek üç node ile Chrome'da doğrulandı: üç trafik serisi ve sıfırdan büyük hızlar,
aralık/yön seçimi, klavye ile node seçimi, 390 px mobil görünüm, koyu tema ve altı gerçek örnek satırı
içeren CSV indirme. JavaScript çalışma zamanı hatası yok. Ayrı fixture kontrolleri boş/duraklatılmış/eski
veri durumlarını, dört node sınırını ve sıralamayı da kapsadı. Canlı `/metrics` yanıtında expiration ve
handoff backlog gauge'ları doğrulandı.

Son kısa yük kontrolü: 4 istemci, 4 KiB değer, istemci başına 4 anahtar, 1 saniye warmup ve
12 saniye ölçüm; **36.632 istek, 0 hata**. Bu bir smoke kontrolüdür; eski sürümle karşılaştırmalı
benchmark veya üretim kapasite ölçümü değildir. Geçici dört süreç doğrulama sonunda kapatıldı.

Shell/Python syntax ve `git diff --check` kontrolleri geçti. Docker image build, ARM,
io_uring, GraalVM native image ve AOT çalıştırmaları bu doğrulamanın kapsamında değildir.

# Kod incelemesi düzeltmeleri

Aşağıdaki değişiklikler 28 Kasım'da raporlanan 21 bulguyu kapsar.
[İnceleme raporu](CODE_REVIEW_2026-11-28.md).

| Bulgular | Düzeltme |
| --- | --- |
| 1, 5 | Flush nesli replika kaydıyla taşınır. Depo, önceki neslin yazma ve repair girişimlerini reddeder. Gecikmeli flush deadline'ı peer'lara gönderilir ve her peer deadline'ı kendi okuma, yazma ve temizlik yolunda uygular. |
| 2, 4 | Güvenle çerçevelenemeyen storage isteği tek hata yanıtıyla bağlantıyı kapatır. Multi-get en fazla 1.024 anahtar ve 8 MiB toplam yanıt kabul eder. Tek anahtarlı GET, yapılandırılan item sınırını kullanır. |
| 3, 6, 7 | Adres değişimi doğrulandıktan sonra rota değiştirilir. Bootstrap bağlantısı alındığı havuza iade edilir. Hash çakışmasında farklı node'ların vnode'ları korunur. |
| 8, 20, 21 | Removal bildirimi mutasyon tamamlanıp segment kilidi bırakıldıktan sonra yapılır. Kapasite eviction ve expiration ayrı sayılır. Delete tek olay yayımlar. |
| 9, 10, 15 | Ayrılan veya reddedilen endpoint'in havuzu kapatılır. Bağlantının kapanması bekleyen çağrının boş kapasiteyi kullanmasına izin verir. Heartbeat, client ve replikasyon adreslerini ayrı taşır. |
| 11, 13, 14 | Mutlak TTL ve tekrar denemeler aynı deadline'ı korur. Flags unsigned 32-bit olarak okunur ve yazılır. Süresi geçmiş legacy CAS isteği depoyu değiştirmeden reddedilir. |
| 12 | `stats curr_items` yerel canlı kayıtları sayar. Tombstone, süresi geçmiş kayıt ve eski flush nesilleri sayımdan çıkarılır. |
| 16, 17 | Genel bakış grafiği duraklatma, hata ve uzun gözlem aralığında çizgiyi keser. Subsecond registration lease için ACK ve fiilî süre aynıdır. |
| 18, 19 | Launcher `JAVA_BIN`, `JAVA_HOME`, ardından PATH sırasıyla Java seçer ve Java 25 veya üzerini ister. Startup beklemesi son kısa aralığı doğru sınırlar. |

Ek olarak protokol aralığı dışındaki exptime değerleri ayrıştırmada reddedilir.
Application kapanışında işleme alınmış TCP komutlarına ve yanıtlarına beş saniye
tanınır.

STRICT, yapılandırılan RF'nin çoğunluğunu ve sabit üye listesine göre seçilen
primary'yi kullanır. Bu ayarı kullanacak çok node'lu kurulumlarda
`app.cluster.strict-members` değerini bütün node'larda aynı verin.
[Quorum ve flush sözleşmesi](../ARCHITECTURE.md#32-quorum-yazma).

Flush wire komutunu ve nesil taşıyan kayıtları kullanmak için peer'ları aynı
sürüme yükseltin. Başarılı gecikmeli flush bütün hedeflerin deadline öncesi
onayını gerektirir. Aksayan fanout hata döner ve bir kısım node'da flush etkili
olabilir. Flush nesilleri bellek içindedir ve deadline uygulaması peer
saatlerinin senkron olmasına dayanır.

`./gradlew build --console=plain` ile 282 Java ve 29 JavaScript testi geçti.
İzole bir agent ve üç STRICT cache node'u üzerinde 22 canlı entegrasyon
testi geçti. Kapsamda node'lar arası gecikmeli flush, read repair, anti-entropy,
eşzamanlı ADD/CAS, TTL, metrikler ve ikili payload aktarımı vardı.
İki test node'u kapatılıp üyelik zaman aşımı beklendiğinde kalan node
SET ve ADD için `NOT_STORED`, GET için `END` döndürdü. Yerel replika değeri
reddedilen yazılardan etkilenmedi.

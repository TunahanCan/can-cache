# 28 Kasım 2026 incelemesinin tekrar üretim örnekleri

Bu dosyalar [inceleme raporundaki](../../CODE_REVIEW_2026-11-28.md) bulguları
gözlemlemek içindir. Normal regresyon test paketine eklenmezler; başarılı çıkış
kodu hatanın düzeldiği anlamına gelmez. Konsol çıktısı rapordaki gözlemlerle
karşılaştırılmalıdır. Kaynaklar `13cb43c` ve raporda belirtilen çalışma ağacı
değişiklikleri üzerinde çalıştırılmıştır. Bu dizin tarihsel inceleme kaydıdır.
Güncel sürümde ilgili davranışlar Gradle regresyon testleriyle doğrulanır.
[Düzeltme kaydı](../../CODE_REVIEW_FIXES.md).

Java 25, Node.js, `rg`, GNU `timeout` ve tamamlanmış `./gradlew build` gerekir.
`JAVA_HOME` Java 25 JDK dizinini göstermelidir. SmallRye Config'in bağımsız mapping
üretimi için mevcut Gradle önbelleğindeki ASM kullanılır; yeni bağımlılık indirilmez.

Depo kökünden:

```bash
./gradlew build --console=plain
bash docs/review-reproductions/2026-11-28/run.sh
```

Örnekler kendi bellek içi cache'lerini ve geçici loopback portlarını kullanır;
mevcut cluster'a bağlanmaz. Java örneği başına heap 128 MiB, süre 30 saniyeyle
sınırlıdır. Multi-get örneği yalnızca yaklaşık 2 MiB yanıt üretir. Deadlock örneği
yalnızca kendi JVM'indeki iki daemon thread'i kilitler ve JVM kapanır. Derlenen
sınıflar geçici dizine yazılır, çıkışta temizlenir. Üretim kaynakları değiştirilmez.

| Örnek | Gözlenen sorun |
| --- | --- |
| `ReviewRepro.java` | Storage framing, gecikmeli flush, mutlak TTL, item sayısı, unsigned flags, multi-get buffer ve startup clamp sınırı |
| `CoreRepro.java` | Callback sırasında kapasite aşımı, eviction sayacı, çift silme yayını |
| `CoreDeadlockRepro.java` | Karşılıklı segment callback'leriyle JVM tarafından saptanan deadlock |
| `ClusterReviewRepro.java` | Başarılı clear sonrası handoff ile veri dönüşü; `Aa`/`BB` hash çakışması |
| `MemberRemovalRepro.java` | Başarısız endpoint değişiminden sonra eksik ring üyesi; prune sonrası tutulan havuzlar |
| `BootstrapEndpointRaceRepro.java` | Bootstrap sürerken endpoint değişince bağlantının yanlış havuza dönmesi |
| `LegacyCasRepro.java` | Geçersiz token ve geçmiş expiry ile legacy CAS'ın canlı veriyi silmesi |
| `PoolWaitRepro.java` | Bağlantı kopunca boşalan havuz kapasitesinin bekleyeni uyandırmaması |
| `StrictQuorumRepro.java` | RF=3/STRICT ayarında iki üye ring'den çıkarıldıktan sonra tek node ile okuma/yazma kabulü |
| `LeaseRepro.java` | 100 ms kabul/ACK karşılığında 1.000 ms gerçek registration lease |
| `overview-gap.mjs` | Genel bakış grafiğinin uzun veri boşluğunu güncel hız gibi göstermesi |

Membership örneklerinde özel metotlara reflection ile erişilerek heartbeat ve
prune zamanlaması kontrol edilir. Bootstrap yarışında iki gerçek TCP peer ve latch
kullanılır. Bu düzenekler gerçek çok makineli ağ bölünmesi testi yerine geçmez.

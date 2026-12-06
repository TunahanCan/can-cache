# Agent ve application kod incelemesi

28 Kasım 2026 tarihli tüm modülleri kapsayan inceleme, o tarihteki bulgular ve
tekrar üretim örnekleri [CODE_REVIEW_2026-11-28.md](CODE_REVIEW_2026-11-28.md)
dosyasındadır. Uygulanan düzeltmeler [CODE_REVIEW_FIXES.md](CODE_REVIEW_FIXES.md)
dosyasında kayıtlıdır.

Quarkus 4 geçişinin daha geniş incelemesi ve güncel doğrulama sonuçları
[QUARKUS4_REVIEW.md](QUARKUS4_REVIEW.md) dosyasındadır. Aşağıdaki bölüm önceki incelemenin kaydıdır.

Bu inceleme agent seçimi/kayıt süresi, cache text protokolü ve agent web panelinin genişletilebilirliğini
kapsar. Aşağıdaki bulgular bu değişiklikte düzeltildi; bütün dağıtık sistemin eksiksiz denetimi değildir.

| Öncelik | Bulgu ve etkisi | Düzeltme / regresyon kapsamı |
| --- | --- | --- |
| P1 | `replace`, okuma ile koşulsuz set arasında silinen anahtarı yeniden oluşturabiliyordu. | `CacheCommandProcessor.storeReplace`: atomik CAS, sınırlı retry; araya giren silme ve yazma testleri. |
| P2 | Süresi dolmuş kayıt, periyodik temizliğe kadar yeni bağlantı/sağlık adayı olarak seçilebiliyordu. | `UpstreamRegistry.isSourced` geçerli lease kontrolü; sürenin dolduğu anda seçim dışı kalma testi. |
| P2 | Kayıt kapasitesi, süresi geçmiş lease'ler yüzünden yeni node'u reddedebiliyordu. | Kapasite reddinden önce temizlik; mevcut bağlantı sayaçlarının korunmasını da kapsayan test. |
| P2 | Boş payload için `incr/decr` sayı kontrolünden geçiyor, exception bağlantıyı kapatıyordu. | Boş/non-numeric değer kontrolü; gerçek TCP pipeline'da sonraki `version` yanıtının alınması. |
| P2 | `incr/decr ... noreply` değer hatası fazladan yanıt üreterek pipeline yanıtlarını kaydırabiliyordu. | Değer hatasında `noreply` uygulanması; boş ve sayısal olmayan payload testleri. |
| P2 | En büyük integer item-size ayarında payload + CRLF uzunluğu taşabiliyordu. | Üst sınır `Integer.MAX_VALUE - 2`; büyük bellek ayırmadan framing sınırı testi. |
| P2 | Sunucu saati geriye gidince trafik grafiği yeni örnekleri eski saate yetişene kadar alamıyordu. | Saat geri gidişinde baseline sıfırlanır; restart/counter reset/clock rollback testleri. |
| P3 | Kapalı registration servisi veya eksik host, kopyalanabilir canlı endpoint gibi sunulabiliyordu. | Kapalı port ve bilinmeyen adres gösterimi; endpoint testleri. |

Genişletilebilirlik değişiklikleri: node seçimi için CDI Strategy, komutlar için immutable Registry/Command,
panel için HTTP Adapter, bağımsız poller ve ekran kayıt tablosu. Yeni özellik ekleme adımları
[EXTENDING.md](EXTENDING.md) içinde açıklanır. API yolları ve mevcut politika ayarları korunur.

## Doğrulama sonucu

- Agent: 46 Java testi; application: 128 Java testi. Hata veya atlanan test yok.
- Panel: 12 bağımlılıksız Node testi; trafik hesabı, polling, HTTP adapter ve endpoint davranışları.
- Her iki Quarkus paketi başarıyla oluşturuldu. Agent ve üç cache node'u ile yerel smoke test geçti:
  agent üzerinden add/duplicate add/get/set/delete ve üç node'dan okuma.
- Headless Chrome ile beş ekran, filtreler, detay penceresi, grafik aralığı, açık/koyu tema,
  JSON export, hata/iyileşme durumu, API metninin güvenli gösterimi ve mobil menü kontrol edildi.
  Paketlenmiş uygulamada gerçek TCP trafiğiyle grafik, pano kopyalama, tema kalıcılığı ve mobil
  ekran tekrar doğrulandı; JavaScript hatası görülmedi.

Bu çalıştırmada Docker tabanlı entegrasyon ve JMeter yük testleri çalıştırılmadı.

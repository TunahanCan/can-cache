# Performance tests

Baştan yazılan Java 25 yük üreticisi, `local-setup.sh` ile açılan agent üzerinden
paralel SET/GET gönderir. JMeter kurulumu, `.jmx` planları ve sampler JAR kopyalama
adımları kaldırıldı. Çalışma zamanı bağımlılığı yalnızca Java 25'tir.

```bash
./local-setup.sh start
./can-cache-performance-tests/run-local.sh small
./can-cache-performance-tests/run-local.sh heavy
```

`heavy`, **300 ölçüm saniyesinde en az 5.000.000.000 byte başarılı SET verisi**
hedefler. Anahtar hazırlığı ve 5 saniye ısınma bu süreye eklenir. Okuma ve
replikasyon ayrıca trafik oluşturur; bu 5 GB kalıcı cache kapasitesi değildir.
Varsayılan anahtar havuzu 16 MiB'tır; aynı anahtarlar tekrar yazılır.
Donanım/cluster hızı hedefi karşılamıyorsa test başarısız olur.

| Profil | İstemci | Değer | Anahtar / istemci | Okuma | Isınma | Ölçüm | SET hedefi |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| small | 4 | 1 KiB | 16 | %50 | 3 sn | 15 sn | Sınırsız hız |
| medium | 8 | 4 KiB | 16 | %70 | 10 sn | 60 sn | Sınırsız hız |
| large | 16 | 64 KiB | 8 | %50 | 10 sn | 120 sn | Sınırsız hız |
| xl | 32 | 256 KiB | 4 | %50 | 15 sn | 300 sn | Sınırsız hız |
| heavy | 16 | 256 KiB | 4 | %50 | 5 sn | 300 sn | 5 GB |

```bash
# Kısa hedefli koşu: 10 saniyede 50 MB SET
./can-cache-performance-tests/run-local.sh heavy --duration 10 --warmup 1 --target-gb 0.05

# Hedefi kaldırıp maksimum throughput; isteğe bağlı kabul eşikleri
./can-cache-performance-tests/run-local.sh medium --duration 30 --target-gb 0 \
  --max-p95-ms 50 --max-p99-ms 100 --min-ops 1000

# Her istekte yeni bağlantı; %80 okuma
./can-cache-performance-tests/run-local.sh small --read-percent 80 --reconnect-every 1

# Derleme ve gerçek TCP taklidiyle istemci/ölçüm testleri
./gradlew :can-cache-performance-tests:build
./can-cache-performance-tests/run-local.sh --help
```

Scriptler herhangi bir çalışma dizininden çağrılabilir. `JAVA_BIN`/`JAVA_HOME`
veya PATH, SDKMAN, Gradle JDK dizinlerinden Java 25 seçilir. Yerel script hedef
servisi başlatmaz veya kapatmaz.

## Ölçüm modeli

- Her istemcinin benzersiz, sınırlı bir anahtar havuzu vardır. Ön hazırlıkta
  tamamı yazılır ve yeni agent bağlantısından byte byte doğrulanır. Hazırlık ve
  ısınma ölçüm sonuçlarına katılmaz.
- Kalıcı bağlantılar varsayılan her 100 istekte yenilenir. Agent bağlantı
  bazında upstream seçtiği için bu seçim politikasını çalıştırır. `0` sürekli
  bağlantı, `1` her istekte yeni bağlantıdır. Agent GET'leri doğrudan her node'u
  okumayı garanti etmez; doğrudan node doğrulamaları integration testtedir.
- GET; anahtar, flags, byte uzunluğu, değer ve `END` satırını tam doğrular.
  Payload CRLF ve her SET için sürüm işareti içerir. Eski/bozuk değer, miss,
  timeout ve protokol hatası başarısız istektir.
- Başarısız istek tekrar denenmez. Hata kaydedilir; sonraki istek yeni bağlantı
  açar. İlk 10 hata JSON'a yazılır. Hazırlık/ısınma hataları koşuyu başarısız
  yapar; ölçümde varsayılan hata toleransı sıfırdır.
- Hedef varsa SET'ler ortak takvimle ölçüm süresinin ilk %98'ine dağıtılır;
  kalan %2 son yanıtlar içindir. Her SET tam payload büyüklüğündedir; hedef
  yukarı yuvarlanır, en fazla bir payload eksi bir byte fazla yazılır.
  Yalnızca ölçüm penceresi kapanmadan `STORED` alınan byte'lar hedefe sayılır.
- Süre bitince yeni istek başlamaz. Devam eden istek socket timeout'a kadar
  sürebilir. Okuma ve yazmanın tamamına uygulanan istek timeout
  bağlantıyı kapatarak bloklanan yazmayı da keser. `drainSeconds` ve `lateCompletions` bunu gösterir; geç yanıtlar
  hedefi tutturmuş gibi gösterilmez.
- Throughput başarılı isteklerin ölçüm + drain süresine bölümüdür. Gecikme tüm
  ölçüm isteklerini, hataları, gerektiğinde bağlantı kurmayı ve geç yanıtları
  içerir; pacing beklemesi hariçtir. p50/p95/p99 sabit bellekli histogram üst
  sınırlarıdır: 64 μs altında 1 μs, üstünde en fazla %1,563 sapma. Kapalı çevrim
  yükte her istemci yanıt bekler; coordinated omission düzeltmesi yoktur.
- Varsayılan TTL 600 saniyedir. Uzun/yalnızca okuma koşularında TTL'yi hazırlık
  + ısınma + ölçümden uzun seçin. Anahtarlar TTL ile silinir; `flush_all` yoktur.

## Rapor ve eşikler

Terminal saniyelik SET/GET GB, MB/sn, ops/sn, hata, p50/p95/p99 gösterir.
JSON: `results/<profil>-<UTC tarih>-<pid>.json`; `--result PATH` veya
`RESULT_FILE` ile değişir. Ayarlar, ısınma, ölçüm, gerçek süre, hata örnekleri ve
başarısızlık sebepleri kaydedilir. `successfulSetPayloadBytes` tüm başarılı
ölçüm SET'lerini; `withinWindowSetPayloadBytes` süre içindekileri gösterir.
Protokol ve replikasyon byte'ları dahil değildir. CPU/heap/replikasyon gecikmesi
bu istemciyle ölçülmez; eski belgelerdeki uygulanmayan vaatler kaldırıldı.

- `0`: En az bir başarılı ölçüm isteği ve bütün etkin eşikler geçti.
- `1`: Hazırlık/ısınma/ölçüm, byte hedefi veya gecikme/throughput eşiği başarısız.
- `2`: Geçersiz çalışma argümanı.
- Ctrl-C: Bağlantılar kapanır, `interrupted: true` raporu yazılır, süreç başarılı çıkmaz.

`--max-error-rate` 0..1 arası oran; `--max-p95-ms`, `--max-p99-ms`, `--min-ops`
isteğe bağlıdır (`0` devre dışı). `nfr/` altında açıkça etkinleştirilen örnekler var.

Korunan ortam değişkenleri: `TARGET_HOST`, `TARGET_PORT`, `PAYLOAD_SIZE`,
`DURATION_SECONDS`, `TTL_SECONDS`, `CONNECT_TIMEOUT_MILLIS`,
`READ_TIMEOUT_MILLIS`, `RESULT_FILE`. `CONNECTION_MODE=single` sürekli bağlantı,
`separate` her istekte yeniden bağlantı anlamına gelir. Yeni değişkenler:
`WORKERS`, `KEYS_PER_WORKER`, `READ_PERCENT`, `WARMUP_SECONDS`, `TARGET_GB`,
`RECONNECT_EVERY`. CLI ortamı geçersiz kılar. JMeter `-J...` argümanları ve `.jtl`
biçimi kaldırıldı; `ALLOW_JMETER_ERRORS` yerine `--max-error-rate` kullanın.

## Docker

```bash
./can-cache-performance-tests/run-docker.sh small
APP_COUNT=3 ./can-cache-performance-tests/run-docker.sh heavy
APP_COUNT=4 DURATION_SECONDS=20 ./can-cache-performance-tests/run-docker.sh medium
```

Docker Compose v2 ve Python 3 gerekir; host JDK gerekmez. Benzersiz bir Compose
projesi bir agent + varsayılan üç cache node açar. Host portları kullanılmaz.
`APP_COUNT=2|3|4|8` desteklenir. Hazır olma kontrolü tam healthy üyelik ve agent'a
yazılan değerin her node'dan tam okunmasını bekler. Bu ön kontrol sınırlı süre
tekrar denenebilir ve ölçüme dahil değildir.

`compose.py` aktif Compose JSON'unu üretir; eski statik
`docker-compose.performance.yml` kaldırıldı. `KEEP_STACK=1` dışında script kendi
projesini temizler. Hata logları `results/` altında tutulur. Docker için
`RESULT_FILE` veya `--result` modülün `results/` dizininde `.json` dosyası olmalıdır.
`TARGET_HOST=can-cache-agent`, `WAIT_TIMEOUT_SECONDS=120`, `REPLICATION_FACTOR=3`
ve önceki replikasyon ayarları desteklenir.

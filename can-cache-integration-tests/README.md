# Integration tests

Gerçek TCP ve HTTP üzerinden çalışan, JUnit ve Jackson 3 sürümlerini Quarkus 4 BOM'undan alan test paketi. Varsayılan topoloji,
`local-setup.sh` tarafından açılan **1 agent + 3 cache instance** yapısıdır.
`integrationTest` bağlantı/topoloji hatalarında başarısız olur; servis yokken
bütün testleri atlayıp başarılı rapor üretmez.

```bash
./local-setup.sh start
./can-cache-integration-tests/run-integration-tests.sh --local
```

Runner mevcut servisleri başlatmaz veya durdurmaz. Test anahtarları her çalışmada
UUID ile ayrılır, TTL taşır ve test sonunda temizlenir. Varsayılan çalışmada
`flush_all` testleri hariçtir. Bu iki testi de çalıştırmak için, yalnızca test
verisi bulunan bir ortamda:

```bash
./can-cache-integration-tests/run-integration-tests.sh --local --destructive
```

`--destructive` hedef kümedeki **tüm veriyi silen** immediate/delayed `flush_all`
komutlarını çalıştırır. Trafik/performance testi ile aynı anda çalıştırmayın;
özellikle bağlantı dağılımı ve sayaç testleri sabit bir topoloji bekler.

HTML raporu: `build/reports/tests/integrationTest/index.html`.
JUnit XML: `build/test-results/integrationTest/`. Komut herhangi bir dizinden
çalıştırılabilir. Başarısız test veya erişilemeyen servis sıfırdan farklı çıkış
kodu üretir. JDK 25 gerekir; `JAVA_BIN` veya `JAVA_HOME` ile seçilebilir.

## Kapsam

- Storage: `set`, `add`, `replace`, `append`, `prepend`, `delete`; flags ve CAS metadata.
- `get`/`gets` çoklu anahtar, eksik anahtar, stale/missing CAS, eşzamanlı ADD/CAS için tek kazanan.
- Artırma/azaltma: sıfır alt sınırı, uint64 taşması, eksik ve sayısal olmayan değerler.
- UTF-8, ikili veri, boş ve 1 MiB değer; parçalı TCP frame, pipelining ve `noreply`.
- Relative/absolute TTL, `touch`, protokol hatası sonrası aynı bağlantının kullanılması, stats artışı.
- Agent kayıt/sağlık metadata'sı, açık tutulan bağlantıların tüm instance'lara dağıtılması ve byte sayaçları.
- Agent ve her doğrudan instance üzerinden yazma, tüm instance'lardan payload/flags doğrulaması,
  güncelleme/silme sonrası eski verinin dönmemesi.
- Gerçek replica kaybı: binary replication protokolüyle fiziksel kopyaları silme,
  kalan kopyadan okuma ve metadata'nın birebir onarılması. Anti-entropy testinde
  hata oluşturulduktan sonra sadece yerel replication GET kullanılır;
  memcached GET ile read repair tetiklenmez. Read testinde anti-entropy de açık
  olduğu için test yalnızca read repair mekanizmasını izole ettiğini iddia etmez.
- Her instance'ın Prometheus metric aileleri ve doğrulanmış trafik sonrası sayaç artışı.

Ajanın seçim politikası bağlantı başına işler. Dağılım testi, `LEAST_CONN` eşit
bağlantı sayısında adres sıralamasını kullandığı için istemci bağlantılarını test
süresince açık tutar. Her istekte bağlantıyı kapatıp açmak dağılımı kanıtlamaz.

## Docker ile izole çalışma

```bash
./can-cache-integration-tests/run-integration-tests.sh --docker
./can-cache-integration-tests/run-integration-tests.sh --docker --nodes 8 --timeout 120
```

Docker ve Compose plugin gerekir. `--nodes` 2..16 aralığını destekler, varsayılan
3'tür. Her çalışmada ayrı Compose project/network kullanılır; host'a port
publish edilmez. İzole ortamda destructive testler de çalışır. Çıkışta sadece bu
çalışmaya ait container/network/volume kaldırılır; loglar ve JUnit/HTML raporları
`build/docker-runs/<project>/` altına kopyalanır. `--no-build` mevcut integration
image'larını yeniden kullanır. `docker-compose.integration.yml` aynı 3-node
topolojinin elle kullanım için örneğidir.

```bash
./can-cache-integration-tests/run-integration-tests.sh --print-compose --nodes 3
```

## Gradle ve özel topoloji

```bash
# Servis gerektirmeyen test istemcisi doğrulama testleri; root check bunu çalıştırır.
./gradlew :can-cache-integration-tests:test

# Mevcut topoloji üzerinde gerçek integration testleri.
./gradlew :can-cache-integration-tests:integrationTest

# Belirli test sınıfı.
./can-cache-integration-tests/run-integration-tests.sh --local -- \
  --tests '*ReplicationRepairIntegrationTest'
```

| Değişken | Varsayılan |
| --- | --- |
| `CAN_CACHE_HOST`, `CAN_CACHE_PORT` | `127.0.0.1`, `11211` |
| `CAN_CACHE_AGENT_HOST`, `CAN_CACHE_AGENT_HTTP_PORT` | agent host, `8080` |
| `CAN_CACHE_AGENT_STATUS_PATH` | `/agent/instances` |
| `CAN_CACHE_APP_COUNT` | `3` |
| `CAN_CACHE_APP_N_HOST`, `CAN_CACHE_APP_N_PORT` | `127.0.0.1`, `11211 + N` |
| `CAN_CACHE_APP_N_HTTP_PORT` | `8080 + N` |
| `CAN_CACHE_APP_N_REPLICATION_PORT` | `18080 + N` |
| `CAN_CACHE_APP_N_ADDRESS` | `host:cachePort`; agent'ın bildirdiği adres farklıysa override |
| `CAN_CACHE_METRICS_PATH` | `/metrics` |
| `CAN_CACHE_WAIT_TIMEOUT_SECONDS` | `60`; readiness ve repair deadline |
| `CAN_CACHE_RUN_DESTRUCTIVE` | doğrudan Gradle kullanımında `true` flush testlerini açar |

`N` yerine 1..instance sayısı kullanılır. Eski `CAN_CACHE_APP1_HOST/PORT/REPLICATION_PORT`
adları da kabul edilir; alt çizgili değişkenler önceliklidir. Sayısal değerler
geçersizse test konfigurasyonu hata verir. Küme üyeliği hazır sayılmadan önce
her node üzerinden yazılmış geçici anahtarlar diğer tüm node'lardan okunur.

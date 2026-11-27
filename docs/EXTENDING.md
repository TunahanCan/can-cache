# Agent ve uygulamayı genişletme

Yeni özellikleri aşağıdaki kayıt noktalarından ekleyin. TCP taşıma, node seçimi, komut davranışı
ve ekran çizimi farklı sorumluluklardır; birindeki ekleme diğerlerinin koşul/switch bloklarını büyütmemeli.

## Kullanılan desenler

| Alan | Desen | Sorumluluk ve genişletme noktası |
| --- | --- | --- |
| Agent node seçimi | Strategy + Dependency Injection | `SelectionPolicy` uygulamaları CDI ile bulunur; `UpstreamSelector` yapılandırılan politikayı seçer. |
| Cache komutları | Command + Registry + Builder | `CommandRegistry` komutu çözer; `ImmediateCommand` veya `StorageCommand` yürütmeyi taşır. Kayıt tablosu oluşturulduktan sonra değişmez. |
| Storage komutları | Strategy | `registerStorage` ortak payload/CRLF/noreply işlemesini kullanır, komuta özel operasyonu alır. |
| Cache eviction | Strategy + enum factory | Mevcut `EvictionPolicy` sözleşmesi ve `EvictionPolicyType.create` korunur. |
| Panel veri erişimi | Adapter | `modules/api.js` HTTP durum yanıtını doğrular; ekranlar `fetch` yanıtı işlemez. |
| Panel yenileme | Bağımlılıkları enjekte edilen servis | `modules/poller.js` tek eşzamanlı istek, zamanlama, duraklatma ve hata akışını yönetir. |
| Panel ekranları | View registry + modüler bileşenler | `views/index.js` ekran metinlerini ve render fonksiyonlarını kaydeder; `modules/navigation.js` kayıtları kullanır. |

## Yeni node seçim politikası

1. `AgentConfig.Policy` enum'una yapılandırma anahtarını ekleyin.
2. `selection/` altında `@ApplicationScoped` bir `SelectionPolicy` uygulaması oluşturun.
3. `type()` ile enum değerini, `select(List<NodeStats>)` ile seçilen node'u döndürün.
4. `agent.selection.policy` ayarını yeni değere getirin.

`UpstreamSelector` ve `TcpProxyServer` değişmez. Eksik politika veya aynı anahtara kayıtlı iki uygulama
başlangıçta hata verir. Stratejiler uygulama kapsamında paylaşılır; sayaçları thread-safe tutun, boş
liste için `Optional.empty()` döndürün. `LEAST_CONN` gibi yük hesabında pending bağlantıları da sayın.

Referans: `UpstreamSelectorTest`, `LeastConnPendingLoadTest`.

## Yeni cache komutu

`net/protocol/CacheCommandProcessor#createCommandRegistry()` tek kayıt noktasıdır.

Gövdesiz komut:

```java
registry.register("new_command", parts ->
        new ImmediateCommand(() -> handleNewCommand(parts)));
```

Komut handler'ı `CommandResult` döndürür. Parsing sırasında cache erişimi yapmayın: parsing Vert.x
event loop üzerinde, `ImmediateCommand` yürütmesi worker üzerinde çalışır. Handler'da mevcut komutlar
gibi `maybeApplyDelayedFlush()` çağırın; argümanları doğrulayın ve protokol yanıtını üretin.

Mevcut storage formatını kullanan komut:

```java
registerStorage(registry, "new_storage", this::storeNewOperation);
```

Operasyon `(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing)`
parametrelerini alır ve yanıt metni döndürür. Ortak akış byte sınırını, payload CRLF'sini, gecikmiş
flush'ı, sayaçları ve `noreply` davranışını yönetir. Farklı argüman düzeni gereken komutun kendi parser'ı
`StorageCommand(pending, executor)` oluşturabilir. `CanCachedServer` yalnız framing ve sıralı yürütme yapar.

Okuyup ardından koşulsuz `set` yapmak, eşzamanlı silinen anahtarı geri getirebilir. Var olan değere
bağlı güncellemelerde `ClusterClient.compareAndSwap` ve sınırlı retry kullanın. `add` için
`ClusterClient.add` kullanın; protokol katmanında ayrı get/set ile taklit etmeyin.

Referans: `CommandRegistryTest`, `CacheCommandProcessorTest`, `CanCachedServerConsistencyTest`.
Komut isimleri büyük/küçük harften bağımsızdır; mükerrer kayıt kabul edilmez.

## Yeni panel ekranı

Panel native ES modules kullanır; bundler veya frontend framework gerektirmez.

1. `views/` içinde `renderExample(state)` fonksiyonunu ekleyin. Ortak DOM parçaları için
   `modules/components.js`, biçimlendirme için `modules/format.js` kullanın.
2. `views/index.js` içindeki `views` tablosuna `label`, `title`, `description` ve `render` kaydını ekleyin.
3. `index.html` içine `class="view-section" data-views="example" hidden` bölümünü ve
   `href="#example" data-view="example" class="nav-link"` menü bağlantısını ekleyin.
4. Gerekirse ekranın etkileşimlerini `app.js` bileşim noktasında bağlayın. Yeni filtreleri mevcut
   filtre tanımları dizisine ekleyebilirsiniz.

Ekranlar API'yi doğrudan çağırmaz; son snapshot `state.payload` içindedir. Render fonksiyonları aynı
state ile tekrar çağrılabilir olmalıdır. API metinlerini `textContent` ile yazın; dinamik veriyi `innerHTML`
içine koymayın. Bilinmeyen portları tahmin etmeyin. Canlı yenilemede odak korunmalı; hata halinde son
snapshot görünür kalmalı ve güncel olmadığı belirtilmelidir.

`app.css` içindeki renk değişkenleri açık/koyu temanın ortak tasarım değerleridir. `assets/mark.svg`,
depodaki özgün `docs/assets/logo.png` logosunun katman/şimşek kimliğini küçük ekrana taşıyan
vektör simgedir. Simge uygulamadan sunulur; harici font veya ikon CDN'i gerekmez.

## Doğrulama

JDK 25 ile iki modülün testleri ve CDI/paket doğrulaması:

```bash
./gradlew :can-cache-agent:test :can-cache-application:test \
  :can-cache-agent:quarkusBuild :can-cache-application:quarkusBuild
```

Node.js 22+ ile ek paket kurmadan panelin veri/yenileme testleri:

Bu testler `./gradlew build` / `check` görevlerine de dahildir; tek başına
`./gradlew :can-cache-agent:dashboardTest` ile çalıştırılabilir.

```bash
node --experimental-default-type=module --test can-cache-agent/src/test/js/dashboard.test.mjs
```

Çalışan üç node ve agent üzerinden smoke test:

```bash
./local-setup.sh start
./local-setup.sh test
```

Paneli `/agent/` adresinde masaüstü ve mobil genişliklerde kontrol edin: altı ekran, arama/filtre/sıralama,
instance detayları, 2–4 node karşılaştırma, trafik yönü/aralığı, CSV/JSON indirme, tema, port kopyalama, otomatik yenilemeyi durdurma ve API kesintisi
sonrası toparlanma. Trafik grafiği örnekleri açık sayfada birikir; boş grafiğe sahte veri eklemeyin.

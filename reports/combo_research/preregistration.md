# Ön-kayıt: formasyonlar + akış modeli birleşimi

Bu belge, birleşim modellerinin hiçbir sonucu hesaplanmadan **önce** yazıldı ve commit edildi. Sonuçlar bu kuralları
değiştirmez. Kod: `tools/combo/combo.py` (modeller, seçim, işlem), `tools/combo/gbdt.py` (karar ağacı modeli),
`tools/combo/h0_build.py` (kontrol dönemi verisi).

## Neden

Kullanıcı, formasyon dedektörlerinin etkili olanlarının akış (alıcı/satıcı, pozisyonlanma) modeliyle
birleştirilmesini istedi. Hedef, günde 30–40 sinyal ve maliyetlerden sonra pozitif beklenti.

## Literatür (özet; kaynaklar raporda)

- **Meta-etiketleme** (López de Prado; Joubert 2022): kural tabanlı bir birincil sinyal yönü verir. İkinci bir model,
  o sinyale girilip girilmeyeceğini tahmin eder. Kazanç, birincil modelin kalitesine bağlıdır ve garanti değildir.
- **Emir akışı dengesizliği** kısa vadede fiyatı öngörüyor. Ancak etkiler küçük: saniye–dakika ölçeğinde, işlem
  başına brüt birkaç bp. 15 dakikalık sınırlarda daha güçlü etki raporlanmış (Quarter-Hour Effect, 2026).
- **Kazanan yaklaşımlar** (G-Research Crypto, Kaggle 2022): gradient boosting (LightGBM). Kazancın çoğu model
  seçiminden değil, özellik tasarımından geldi.
- **Formasyonlar:** 5m ölçeğinde, maliyet sonrası kazandırdığını gösteren hakemli bir çalışma bulunamadı. "Smart money"
  (likidite süpürme, order block) için yalnızca satıcı sitelerinin backtestleri var.

## Veri

| Ad | Dönem | Durum |
|---|---|---|
| dev | 2026-03-01 → 2026-08-31 | görüldü (akış modeli bu dönemde eğitildi) |
| H1 | 2025-07-01 → 2025-12-31 | görüldü (akış saklı testi, formasyon testleri) |
| H2 | 2026-09-01 → 2026-11-30 | görüldü (akış saklı testi, formasyon testleri) |
| **H0** | **2025-01-01 → 2025-06-30** | **hiç kullanılmadı.** Bu depodaki hiçbir 5m model bu dönemde çalıştırılmadı. |

- Evren: her gün, önceki günün hacmine göre ilk 20 coin (`stp5m.py research_universe`).
- Akış verisi `tools/flow_research/panel.py` ile çıkarıldı (`METRICS_DELAY_MIN=10`, düzeltilmiş log kodu).
- Formasyon kayıtları `stp5m.py`'nin 18 dedektörü, planlayıcısı ve simülatörüyle üretildi.
  - dev, H1 ve H2 kayıtları 2026-12-07'de üretildi.
  - Dedektör, planlayıcı ve simülatör kodu o günden beri değişmedi (`git diff c103f3f HEAD`).
  - H0 kayıtları aynı kodla üretiliyor.
- H0 verisinin indirilmesi bu belgeden önce başladı. Yalnızca dosya ve kayıt sayıları yazdırıldı, hiçbir sonuç
  hesaplanmadı veya görülmedi.

## Açıklamalar (dürüstlük için)

- dev, H1 ve H2 daha önce defalarca incelendi. Akış modelinin bu dönemlerdeki sonuçları (−0.010, −0.017, −0.032R)
  ve formasyonların tek tek negatif sonuçları biliniyor. Varyantlar bu bilgiyle seçildi.
- **H0, zaman olarak eğitim verisinden önce geliyor.** Yani son test geçmişe doğru yapılıyor. Bu, veri sızıntısı
  değildir: aynı satırlar kullanılmıyor. Ancak gerçek ileri test değildir.
- Bu ortamda yeni Python paketi kurulamadı. Karar ağacı modeli numpy ile yazıldı (`gbdt.py`) ve sentetik veride
  bilinen bir sinyali bulduğu doğrulandı (gerçek veride çalıştırılmadı). Aynı kod telefonda da çalışabilir.

## Varyantlar

Tüm maliyetler `sim.py` ile aynı. Her varyantta coin başına aynı anda tek açık sinyal.

**Akış tarzı.** 5m kapanışından sonra piyasa girişi, stop 3 ATR, hedef 1.5× stop, 2 saat. 0.5× hedef de
raporlanır, ancak karar 1.5× ile verilir. ATR ≥ 40 bp. Nedensel günlük eşikle ham oran günde 160 aday.

| Kod | Ad | Tanım |
|---|---|---|
| V0 | ridge | Canlı modelin aynı biçimi (43 akış özelliği, ridge λ = 50), eğitim dönemlerinde yeniden eğitilir. Karşılaştırma temeli. |
| V1 | ridge + formasyon | V0'ın 43 özelliğine 6 formasyon özelliği eklenir. Bu özellikler son 15 dakikada o coinde tespit edilen kurulumlardır: 5 aile × işaretli yön (süpürme, bölge/FVG, kırılım, dönüş formasyonu, harmonik) ve toplam net yön (±3'te kırpılır). |
| V2 | karar ağaçları | V1 ile aynı 49 girdi. Gradient boosting: 200 ağaç, derinlik 4, öğrenme hızı 0.05, yaprakta en az 2000 satır, L2 = 100, ağaç başına satırların %30'u, 64 kova, tohum 7. |
| V3 | uyum | V0 tahmini, yalnızca son 15 dakikada aynı yönde bir formasyon kurulumu varsa. Eşik bu satırlar arasında aynı kuralla (günde 160) hesaplanır. Bu satırlar daha azsa hepsi geçer. |

**Formasyon tarzı.** Dedektörün kendi limit girişi, yapısal stopu ve likidite hedefleri kullanılır; sonuçlar
kayıtlardaki simülasyondan gelir. Yalnızca yayınlanan kurulumlar sinyal sayılır. İşlem, dolan kurulumdur. Coin,
kurulumun kapanışına veya iptaline kadar meşgul kalır.

| Kod | Ad | Tanım |
|---|---|---|
| V4 | tüm formasyonlar | Yayınlanan her kurulum. |
| V5 | meta-etiketli formasyonlar | Karar ağaçları, her kurulumun net R'sini tahmin eder (dolmayan = 0, R [−2, 4]'te kırpılır). Girdiler: tespit anındaki 43 akış özelliği (ham ve yönle çarpılmış), V0 × yön, formasyon özellikleri × yön, planlayıcı alanları (skor, maliyet, TP1 net R, stop/ATR, TP sayısı, 9 bileşen, rejim, volatilite, strateji, aile) ve saat. Parametreler V2 ile aynı, yalnızca yaprakta en az 300 satır ve satırların %70'i. Nedensel günlük eşik: günde 40 ham kurulum. Bilgi amaçlı ek: tahmini R > 0 olanların hepsi. |
| V6 | akışla süzülmüş formasyonlar | Yayınlanan kurulumlardan yalnızca V0 yönü aynı olanlar ve \|V0\| o günün V0 eşiğinin üstündeyse. |

## Geliştirme (dev, H1, H2): seçim kuralı

- Üç katman: her seferinde bir dönem test edilir, model diğer ikisinde eğitilir.
- Bir varyant ancak şu iki koşulu sağlarsa uygundur:
  - Üç test döneminin birleşiminde günde en az 25 sinyal vermeli.
  - Üç test döneminin **her birinde** işlem başına ortalama net R, V0'dan yüksek olmalı.
- Uygun varyantlar arasından birleşik ortalama net R'si en yüksek olan **seçilir**.
- Uygun varyant yoksa seçilen V0'dır; canlı sistem değişmez.

## H0: tek seferlik kontrol

Tüm modeller dev + H1 + H2'nin hepsinde yeniden eğitilir. Tüm varyantlar H0'da bir kez çalıştırılır. Ek olarak, canlı
model (`model_dev.json`) hiç değiştirilmeden H0'da çalıştırılır; bu, canlı sistemin bağımsız bir testidir.

Seçilen varyant için kararlar:

1. **Kâr kanıtı.** Aşağıdakilerin hepsi sağlanırsa, varyant canlıda "DENEYSEL" etiketi olmadan yayınlanabilir:
   - H0'da işlem başına ortalama net R > 0
   - Gün kümeli %95 güven aralığının alt sınırı > 0
   - Günde en az 25 sinyal
   - En az 1000 işlem
2. **Daha iyi.** Aşağıdakilerin hepsi sağlanırsa, varyant canlı varsayılan olur ama "DENEYSEL" etiketi ve
   "kâr kanıtı yok" notu kalır:
   - H0'da ortalaması V0'ınkinden yüksek
   - Günler yeniden örneklenerek (4000 tekrar, aynı günler) hesaplanan P(fark > 0) ≥ 0.90
   - Günde en az 25 sinyal
3. İkisi de sağlanmazsa canlı sistem değişmez.

H0'daki diğer varyant sonuçları yalnızca bilgi amaçlıdır; karar değiştirmez.

## Raporlanacaklar

Her dönem ve varyant için:
- Günlük sinyal ve işlem sayısı
- Kazanma oranı
- Ortalama net R ve gün kümeli %95 güven aralığı
- Günlük toplam R
- Akış tarzında stop/hedef/süre payları

Sonuç ne çıkarsa çıksın raporlanır.

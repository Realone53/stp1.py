# Ön-kayıt: akış sinyallerinde seviyeden (destek/direnç, likidite) giriş

Bu belge, seviyeli girişlerin hiçbir sonucu hesaplanmadan **önce** yazıldı ve commit edildi. Sonuçlar bu kuralları
değiştirmez. Kod: `tools/levels/levels.py` (seviyeler, limit emir simülasyonu, seçim, karar),
`tools/levels/build_period.py` (son test döneminin verisi).

## Neden

Kullanıcının gözlemi: sinyal gelir gelmez piyasa fiyatından girmek tutarsız. Short sinyalinden sonra fiyat önce biraz
daha yükselebiliyor. Girişin önemli bölgelerde (direnç, likidite, satış baskısı) verilmesi ve hedeflerin buna göre
gerçekçi hesaplanması gerekiyor.

Test edilen soru: **aynı canlı sinyaller** için, piyasa fiyatından girmek yerine sinyalin yönündeki en yakın yapısal
seviyede limit emirle beklemek, maliyetler sonrası işlem başına sonucu iyileştiriyor mu?

Bilinen risk (ters seçim): limit emir en çok fiyat sinyalin aleyhine gittiğinde dolar. Dolmayan emirler çoğu zaman
fiyatın hemen doğru yöne gittiği, yani en iyi işlemlerdir. Bu yüzden sonuç önceden bilinemez ve ölçülmesi gerekir.

## Sinyaller (değişmiyor)

- Canlı akış modeli `reports/flow_research/model_dev.json` (ridge, 43 özellik), değişmeden.
- Seçim canlıdaki gibi: |tahmin|, önceki 7 günün uygun satırlarından hesaplanan günlük eşiğin üstünde
  (günde 160 ham aday hızı; geçmiş yetersizse eşik 0.1697), ATR ≥ 40 bp.
- Her coinde aynı anda tek açık emir veya pozisyon. Sinyal fiyatı P = 5m kapanışından sonraki ilk 1m açılışı.
  A = ATR (fiyat cinsinden).

## Seviyeler (yalnızca geçmiş veri)

Son 24 saatin, sinyal anında kapanmış 5m mumlarından (1m veriden toplanarak):

- **Salınım tepesi / dibi (L1):** her iki yanında 2'şer mum daha düşük tepe olan 5m tepe (long için tersi). Sağdaki iki
  mum sinyal anından önce kapanmış olmalı.
  - Short: P'nin 0.3–3 A üstündeki en yakın salınım tepesi.
  - Long: P'nin 0.3–3 A altındaki en yakın salınım dibi.
- **24 saatlik tepe / dip (L2), likidite:** short için son 24 saatin en yükseği, P'nin 0.3–3 A üstündeyse
  (long için en düşüğü, 0.3–3 A altındaysa).
- Aralıkta seviye yoksa o varyant için **sinyal verilmez**.

## Varyantlar (short için; long ayna)

| Ad | Giriş | Stop | Hedef | Süre |
|---|---|---|---|---|
| M | piyasa, P | 3 A | 1.5 × stop | 120 dk (canlı varsayılan) |
| M05 | piyasa, P | 3 A | 0.5 × stop | 120 dk (kullanıcının şu anki ayarı) |
| A1 | limit, P + 1 A (sabit mesafe kontrolü) | seviyeden 3 A | 1.5 × stop | dolumdan 120 dk |
| A1_05 | aynı | aynı | 0.5 × stop | aynı |
| L1 / L1_05 | limit, L1 seviyesi | seviyeden 3 A | 1.5× / 0.5× stop | dolumdan 120 dk |
| L2 / L2_05 | limit, L2 seviyesi | seviyeden 3 A | 1.5× / 0.5× stop | dolumdan 120 dk |
| L1s | limit, L1 seviyesi | seviyenin 1 A ötesi | P (sinyal fiyatı) | dolumdan 120 dk |
| L2s | limit, L2 seviyesi | seviyenin 1 A ötesi | P (sinyal fiyatı) | dolumdan 120 dk |

Limit emirler:

- 60 dakika geçerli, sonra iptal. İptal edilene kadar coin meşgul sayılır.
- Dolum: 1m tepe seviyeyi 1 bp geçerse seviyeden dolar (long için 1m dip). Dakika seviyenin ötesinde açılırsa o
  açılıştan dolar.
- Maker ücreti 2 bp, kayma yok.
- Dolum dakikasında stop görülürse stop sayılır. Hedef ancak sonraki dakikadan itibaren sayılır (temkinli).

Diğer her şey `tools/flow_research/sim.py` ile aynı:

- taker 5 bp, maker 2 bp;
- piyasa kayması 2 bp, stop kayması 3 bp, yarım spread 1 bp;
- hedefte 1 bp geçiş şartı;
- gerçek funding.

Ölçü:

- R = net kâr / (stop mesafesi + ücretler + stop kayması);
- güven aralıkları gün kümeli bootstrap ile.

## Dönemler

| Ad | Dönem | Durum |
|---|---|---|
| dev | 2026-03-01 → 2026-08-31 | görüldü (model burada eğitildi) |
| H1 | 2025-07-01 → 2025-12-31 | görüldü |
| H2 | 2026-09-01 → 2026-11-30 | görüldü |
| H0 | 2025-01-01 → 2025-06-30 | görüldü (birleşim çalışmasının son testi) |
| **Y24** | **2024-07-01 → 2024-12-31** | **hiç kullanılmadı.** Bu depodaki hiçbir 5m model bu dönemde çalıştırılmadı. |

Notlar:

- Y24 verisi (`tools/levels/build_period.py`, `tools/flow_research/panel.py`, `METRICS_DELAY_MIN=10`) bu belgeden
  önce indirilmeye başlandı. Yalnızca dosya sayıları yazdırıldı.
- Kodun çökmeden çalıştığını görmek için H1'de iki coinde yalnızca "seviye yok" ve "dolmadı" sayıları yazdırıldı.
  Hiçbir R veya kazanç değeri görülmedi.
- Y24 paneli kurulamazsa (eksik arşiv) son test yapılamaz; o zaman sonuç "karar verilemedi" olur ve canlı kod
  değişmez.

## Geliştirme ve seçim kuralı (dev, H1, H2, H0)

Bir aday varyant (A1, A1_05, L1, L1_05, L2, L2_05, L1s, L2s) ancak şu üç koşulu sağlarsa seçilebilir:

1. Dört dönemin **her birinde** işlem başına ortalama net R'si, aynı dönemdeki M ve M05'in büyüğünden yüksek.
2. Dört dönem birlikte günde ≥ 20 sinyal (gönderilen emir) ve günde ≥ 10 dolan işlem.
3. Koşulları sağlayanlar arasında dört dönem birlikte ortalama R'si en yüksek olan seçilir.

Hiçbiri sağlamazsa seçim "yok" olur.

## Son test (Y24, bir kez)

Seçilen varyant ile M ve M05, Y24'te bir kez çalıştırılır. Karar kuralları:

- **Benimseme:** seçilen varyantın ortalama R'si, gün bootstrap'inin (aynı günler yeniden örneklenerek) en az %90'ında
  hem M'den hem M05'ten yüksekse, canlı sistemde bu giriş biçimi varsayılan olur.
  - Canlı kod eşdeğerlik testleriyle yazılır.
  - Mesajlar limit seviyesini, geçerlilik süresini, stopu ve hedefi gösterir.
- **Kâr kanıtı:** ayrıca ≥ 1000 işlem, ortalama R > 0 ve %95 güven aralığının alt sınırı > 0 ise "maliyet sonrası
  pozitif" denir. Bu sağlanmazsa mesajlar "kâr kanıtı yok" demeye devam eder.
- Seçim yoksa M ve M05 yine Y24'te çalıştırılır. Bu, canlı modelin ikinci bağımsız testi olur ve olduğu gibi
  raporlanır.

## Yalnızca açıklayıcı (karar vermez)

- Tüm varyantların Y24 sonuçları.
- Piyasa girişinde fiyatın sinyalin aleyhine ne kadar gittiği (ATR cinsinden, ilk 120 dakika).
- Ters seçim: seviye emrinin dolduğu ve dolmadığı sinyallerde piyasa girişinin sonucu.

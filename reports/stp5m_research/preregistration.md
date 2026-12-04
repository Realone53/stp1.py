# STP5M araştırması: ön-kayıt (sonuçlardan ÖNCE yazıldı)

Bu belge, `stp5m.py` stratejilerinin geçmiş veride nasıl test edileceğini ve hangi koşulda "onaylı" sayılacağını
sonuçlar hesaplanmadan önce sabitler. Test bittikten sonra kurallar değiştirilmez. Değiştirilirse bu belgeye
tarihli bir not eklenir ve sonuç "ön-kayıtsız" olarak işaretlenir.

## 1. Dönemler

| Kısım | Aralık (UTC) | Kullanım |
|---|---|---|
| Isınma | 2026-02-21 → 2026-03-01 | Yalnızca gösterge hesaplamak için, sinyal yok |
| Geliştirme (dev) | 2026-03-01 → 2026-08-01 | Rejim ve skor eşiği seçimi |
| Saklı (holdout) | 2026-08-01 → 2026-12-01 | Tek seferlik onay testi |
| Saklı yarılar | 2026-08-01 → 2026-10-01 ve 2026-10-01 → 2026-12-01 | Kararlılık kontrolü |
| Walk-forward test ayları | 2026-06 … 2026-11 (6 ay) | Her ay için seçim yalnızca 2026-03-01 → o ayın başı verisiyle yeniden yapılır |

## 2. Evren

- Her gün, **bir önceki günün** USDT işlem hacmine göre ilk 20 USDT-M perpetual. Gelecekten bilgi kullanılmaz.
- En az 14 günlük listeleme şartı vardır. Delist edilen semboller kendi günlerinde evrende kalır, yani hayatta kalma yanlılığı yoktur.
- Hisse, ETF, emtia ve pre-IPO perp'leri hariçtir; liste `ResearchSettings.tradfi` içindedir. Arşiv dayanak türünü kaydetmediği için bu semboller hisse kodlarıyla ve hafta sonu hacim payının %6'nın altında olmasıyla elle belirlendi. Bu bir veri temizliğidir ve hiçbir strateji sonucuna bakılmadan yapıldı.
- Bağlam sembolü BTCUSDT'dir (BTC getirisi, rejimi ve korelasyonu için).

## 3. Veri (yalnızca Binance resmî arşivi, data.binance.vision)

| Veri | Kaynak | Not |
|---|---|---|
| 1m kline + taker-buy hacmi | aylık / günlük klines | Gerçek. 5m/15m/1h, 1m'den toplanır. Eksik 1m bar içeren üst bar "tamamlanmamış" sayılır ve o barda sinyal üretilmez. |
| Açık pozisyon (OI) | günlük metrics, 5 dk | T damgalı değer T+5 dk'da bilinmiş sayılır |
| Kaba derinlik | günlük bookDepth, 30 sn | ±%0.2 ve ±%1 dengesizliği. En fazla 2 dk eski snapshot kullanılır. |
| Funding | aylık fundingRate | Gerçek, uzlaşmış oranlar |
| Spread | **yok** (2026 bookTicker arşivi 404) | Sabit 2 bps VARSAYIMI |
| Likidasyon | **yok** (liquidationSnapshot 404) | Kullanılmaz |

Eksik veri tahminle doldurulmaz. OI veya derinlik yoksa ilgili skor bileşeni sabit "bilinmiyor" değerini (0.4) alır ve kayıtta `missing` olarak işaretlenir.

## 4. Hipotezler

15 dedektör × 2 yön = **30 strateji/yön çifti**. Her çift **tek başına** test edilir; stratejiler otomatik olarak birleştirilmez.
- Tek başına testte bir sembolde aynı anda tek sinyal olur. Önceki sinyal bitmeden gelen kurulum atlanır.
- Dedektörler: sweep_reclaim, failed_break, breakout_retest, compression_expansion, flag_pennant, double_top_bottom, head_shoulders, fvg_retest, supply_demand, harmonic_bat, harmonic_abcd, harmonic_gartley, harmonic_butterfly_crab, liquidation_flush, htf_pullback.

## 5. İşlem simülasyonu (canlı durum makinesiyle aynı kurallar)

**Giriş**
- Giriş yalnızca LIMIT emirledir. Emir, fiyat giriş bölgesine 1.2 ATR'den fazla yaklaşmadan yayınlanmaz, yani kovalama yoktur.
- Dolum için fiyatın limiti 1 bps geçmesi gerekir; dokunmak yetmez.

**Bar içi sıralama ve çıkışlar**
- Stop ile TP aynı bardaysa önce stop sayılır. Dolum barında TP sayılmaz, stop sayılır.
- TP1'den sonra stop, bir sonraki bardan itibaren başabaşa (ücretler dahil) çekilir.
- En uzun tutma süresi 720 dakikadır.

**İptal / süre dolması**
- Fiyat TP1 yolunun %80'ini dolum olmadan katederse sinyal iptal edilir.
- Sinyal ayrıca yapı bozulduğunda veya süre dolduğunda iptal edilir.

**Maliyetler**
- maker %0.02, taker %0.05, stop kayması 3 bps, varsayılan spread 2 bps; funding gerçek orandır.

**R birimi ve plan reddi**
- R, tam stopun maliyetler dahil kaybıdır.
- Maliyeti 0.20R'yi aşan planlar reddedilir.
- Net TP1'i 0.8R'nin altında kalan planlar reddedilir.

## 6. Seçim (yalnızca geliştirme dönemi)

1. Rejimler STRONG_UPTREND, WEAK_UPTREND, RANGE, WEAK_DOWNTREND, STRONG_DOWNTREND'dir. Geliştirme döneminde **≥ 30 dolum ve ortalama R > 0** olan rejimler seçilir. Hiçbiri yoksa çift elenir.
2. Seçilen rejimlerle skor eşiği {0, 50, 55, 60, 65, 70, 75} içinden seçilir. Eşik, **≥ 60 dolumla** ortalama R'yi en yüksek yapan değerdir. Uygun eşik yoksa çift elenir.

## 7. Onay kuralı (saklı dönem; HEPSİ gerekli)

1. ≥ 100 dolmuş ve kapanmış işlem
2. Ortalama net R > 0
3. Gün-kümeli bootstrap %95 güven aralığının alt sınırı > 0
4. İki yarının (Ağu–Eyl ve Eki–Kas) her birinde ortalama R > 0
5. Walk-forward OOS ortalaması > 0 (Haziran–Kasım; her ay yalnızca o aydan önceki veriyle seçim yapılır)

Onaylanan çiftler `stp5m.py` içindeki `APPROVED` sözlüğüne seçilen rejim ve min skorla yazılır. Canlı motor yalnızca bunları Telegram'a gönderir. Onaylanmayanlar SQLite'a gölge kayıt olarak yazılır, gönderilmez.

**Çoklu test uyarısı.** 30 çift test edildiği için, hiçbir gerçek avantaj olmasa bile bir çiftin şans eseri bütün koşulları geçme olasılığı sıfır değildir. Onaylanan bir çift "kanıtlanmış" değil, yalnızca "bu ön-kayıtlı testi geçmiş" sayılır ve canlıda gölge sonuçlarla izlenmeye devam eder.

## 8. Birleşik sistem (yalnızca bilgi amaçlı)

Onaylı çiftler saklı dönemde canlı portföy kurallarıyla birlikte oynatılır:
- sembol başına tek aday/sinyal
- aynı barda en yüksek skor önce
- stop-loss sonrası 30 dk bekleme
- yayın anında en fazla 6 aktif sinyal ve yön başına 4

Sinyal/gün, dolum oranı, ortalama R, güven aralığı ve en büyük düşüş raporlanır. 25–40 sinyal/gün bir hedeftir, kota değildir. Sayıyı tutturmak için onaysız sinyal gönderilmez.

## 9. Raporlanacaklar

- Her çift için filtresiz dev/holdout sonuçları
- Rejim kırılımı
- Seçim, holdout, yarılar, walk-forward ve karar tablosu
- Planlayıcı red sayıları
- Veri kalitesi

Olumsuz sonuçlar da aynen yazılır.

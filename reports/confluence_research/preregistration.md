# Konfluens motorları (v2): ön-kayıt (sonuçlardan ÖNCE yazıldı)

Bu belge `stp5m.py` içindeki üç yeni motorun kurallarını ve nasıl test edileceklerini, tam test çalıştırılmadan
önce sabitler. Bu belge ve kod birlikte commit edildikten sonra test bir kez çalıştırılır. Kurallar sonuca bakılarak
değiştirilmez. Değiştirilirse bu belgeye tarihli bir not eklenir ve sonuç "ön-kayıtsız" olarak işaretlenir.

## 0. Açık beyanlar (dürüstlük notları)

- **Dev dönemi daha önce görüldü.** 2026-03 → 2026-11 verisi önceki stp5m araştırmasında kullanıldı. O araştırmadaki
  sweep_reclaim, breakout_retest ve harmonik stratejileri bu motorlara benzer ailelerdir ve hepsi negatif çıkmıştı.
  Yani dev dönemi "temiz" değildir. Bu yüzden karar, 5m'de hiç kullanılmamış **2025-07 → 2025-12** saklı döneminde
  verilir.
- **Duman testi.** Kod yazılırken dev döneminin ilk 40 işinde (sembol × dönem) bir duman testi çalıştırıldı.
  - Bakılan şeyler yalnızca kurulum / yayın / dolum SAYILARI, planlayıcı red nedenleri ve çalışma süresiydi.
    Hiçbir R, kazanma oranı veya kâr sonucu hesaplanmadı ya da okunmadı.
  - Bu test sonucunda iki yapısal hata düzeltildi:
    1. Motor A'da "BOS tepesi" hedef olarak kullanılıyordu. %50 girişte bu hedef yapısı gereği ~1R uzakta kalır ve
       neredeyse her planı "TP1 yetersiz" diye reddettiriyordu; kaldırıldı.
    2. Motor C'nin limiti PRZ'nin dışında kalabiliyordu; limit PRZ içine alındı.
  - v2 hedefleri yalnızca likidite haritasından ve formasyondan gelir (VWAP bantları, ağırlıksız küçük 5m tepeleri yok).
- **Order book verisi.** 2025 bookDepth dosyalarında ±%0.2 seviyesi yok, yalnızca ±%1…±%5 var. Bu yüzden v2 motorları
  her iki dönemde de ±%1 derinlik dengesizliğini kullanır. Eski okuyucu 2025 dosyalarını boş okuyordu: ±%0.2 yoksa
  satırı atıyordu. Düzeltildi; ±%0.2 yoksa NaN kalır, tahmin edilmez.

## 1. Dönemler

| Kısım | Aralık (UTC, bitiş hariç) | Kullanım |
|---|---|---|
| Dev | 2026-03-01 → 2026-12-01 | Puan kartı (scorecard) ve eşik seçimi |
| Dev walk-forward test ayları | 2026-06 … 2026-11 | Her ay, yalnızca o aydan önce KAPANMIŞ işlemlerle kurulan puan kartıyla puanlanır |
| Saklı (holdout) | 2025-07-01 → 2026-01-01 | Tek seferlik onay testi (5m'de hiç kullanılmadı) |
| Saklı yarılar | 2025-07-01 → 2025-10-01 ve 2025-10-01 → 2026-01-01 | Kararlılık kontrolü |

Isınma her iş için 8 gündür.

## 2. Evren, veri, maliyet

Hepsi önceki stp5m araştırmasıyla aynıdır.
- **Evren:** her gün, önceki günün USDT hacmine göre ilk 20 kripto USDT-M perpetual. Listeleme ≥ 14 gün olmalı.
  Hisse/ETF/emtia perp'leri hariçtir. Delist olanlar kendi günlerinde evrende kalır.
- **Veri:** yalnızca Binance resmî arşivi.
  - 1m kline ve taker-buy hacmi. 5m / 15m / 1h barlar 1m'den üretilir; eksik barlı üst bar "tamamlanmamış" sayılır.
  - 5 dakikalık OI (T anındaki değer T+5 dk'da bilinir).
  - bookDepth (en fazla 2 dk eski snapshot).
  - Gerçek funding.
- **Arşivde olmayan veriler:** spread (sabit 2 bps varsayılır) ve likidasyon akışı (kullanılmaz).
- **Maliyetler:** maker %0.02, taker %0.05, stop kayması 3 bps. Limit dolumu için fiyatın emri 1 bps geçmesi gerekir.
- **Simülasyon:** canlı durum makinesiyle aynı kurallar. Stop ve TP aynı bardaysa önce stop sayılır. TP1 sonrası stop
  başabaşa (+ücret) çekilir. En uzun tutma 12 saattir. TP1 yolunun %80'i dolumsuz katedilirse sinyal iptal edilir.
  Yapı bozulursa veya süre dolarsa da iptal edilir.

## 3. Likidite haritası (bar kapanışında bilinenler)

**Kaynaklar ve ağırlıklar:**

| Kaynak | Ağırlık |
|---|---|
| Süpürülmemiş 1h pivotları (son 3 gün) | 1.5 |
| Süpürülmemiş 15m pivotları (son 3 gün) | 1.0 |
| Süpürülmemiş 5m pivotları (son 8 saat) | 0.5 |
| Önceki gün tepe/dip (bugün aşılmamışsa) | 1.5 |
| Asya seansı tepe/dip (bugün aşılmamışsa) | 1.0 |
| Önceki ISO hafta tepe/dip (bu hafta aşılmamışsa) | 2.0 |

**Kümeleme:** 0.2 × ATR(15m) içindeki seviyeler tek havuzdur. Havuz fiyatı kümenin uç noktasıdır; ağırlık bileşen
ağırlıklarının toplamıdır. İki veya daha fazla pivot içeren havuz "eşit tepeler / eşit dipler" olarak etiketlenir.

**Önemli havuz:** ağırlığı ≥ 1.5 olan havuzdur. Örneğin bir 1h pivotu, önceki gün seviyesi veya 15m eşit
tepeler / dipler.

## 4. Motorlar (yön d: +1 LONG, −1 SHORT; long tarif edilir, short aynasıdır)

### A — `lq_sweep_mss`: 15m likidite süpürme + reclaim + 5m mikro BOS

1. **Süpürme barı e:**
   - 5m düşük, önceki 12 barın en düşüğünün altına iner.
   - Bar e−1'de bilinen ≥ 1.5 ağırlıklı bir dip havuzu (P) 0.05–1.5 ATR delinir.
   - Bar e−1 P'nin üstünde kapanmış olmalı.
   - Uygun havuzlardan en güçlüsü seçilir.
2. **Reclaim:** e…e+2 içinde bir 5m kapanış P + 0.02 ATR üstüne çıkar. Bu süre içinde P altında en fazla 1 kapanış
   olabilir.
3. **Mikro BOS:**
   - Seviye, e'den önceki son mikro tepedir (2 sol / 1 sağ pivot, e−12…e−1 arası). Yoksa e'den önceki 6 barın
     tepesi kullanılır.
   - Seviye P'nin üstünde olmalı ve süpürme ucuna ≤ 4 ATR uzaklıkta olmalı.
   - e+9 bar içinde bir kapanış bu seviyenin üstüne çıkmalı. Bu sırada reclaim kaybedilmemeli ve süpürme derinliği
     1.5 ATR'yi aşmamalı.
   - Sinyal ilk BOS barında üretilir.
4. **Konum:** süpürülen seviye 15m'nin 24 saatlik aralığının alt yarısında olmalı (short için üst yarısında).
5. **Order flow:** 6 teyitten ≥ 2'si gerekir. Bilinmeyen veri teyit sayılmaz.
   - Süpürme barlarında hacim z ≥ 1.0
   - Absorpsiyon: süpürme barında taker delta ≤ −%5 ve kapanış barın üst yarısında
   - CVD uyumsuzluğu: önceki 5m dipten düşük dip, ama CVD daha yüksek
   - BOS barında taker delta ≥ +%5
   - OI süpürme öncesine göre düşmüş (> %0.1)
   - ±%1 defter dengesizliği ≥ +0.05
6. **Giriş, stop, hedef:**
   - Limit, dönüş bacağının (süpürme ucu → BOS sonrası tepe) %50'sindedir. Reclaim edilen seviyenin altına inilmez.
   - Stop süpürme ucunun ötesindedir.
   - Hedefler karşı taraftaki ≥ 1.0 ağırlıklı havuzlar ve 15m 24 saatlik aralık tepesidir.
   - Kurulum 12 bar (1 saat) geçerlidir.

### B — `tr_break_retest`: 15m trend + 5m kırılım/retest + hacim ve order flow

1. **15m trend:**
   - EMA20/50 yönü ve 15m yapı trendi aynı yönde olmalı.
   - 15m verimlilik oranı ≥ 0.20 olmalı.
   - 1h yönü ters olmamalı.
   - Kapanış 15m EMA20'ye ≤ 2.5 ATR(15m) uzaklıkta olmalı.
2. **Taban:** önceki 24 adet 5m bar, yüksekliği 1–4 ATR. Kırılım barından önce ATR6/ATR48 ≤ 1.0 olmalı.
3. **Kırılım barı:**
   - Kenarın ≥ 0.10 ATR ötesinde kapanış.
   - Gövde ≥ 0.5 ATR.
   - Kapanış barın dış %35'inde.
   - Bar aralığı ≤ 3.5 ATR.
   - Hacim z 1.0–5.0.
   - Yön taker deltası ≥ %8.
4. **Sahte kırılım kontrolleri:**
   - Ters fitil ≤ bar aralığının %35'i.
   - BTC son 3 barda 1 ATR'den fazla ters yönde değil.
   - OI düşmüyor.
   - Önde 1 ATR(15m) içinde ≥ 1.5 ağırlıklı havuz yok.
5. **Ek order flow:** şu 3 teyitten ≥ 1'i gerekir.
   - Taban boyunca CVD yönde.
   - OI son 15 dakikada ≥ %0.1 artmış.
   - ±%1 defter dengesizliği ≥ 0.05.
6. **Giriş, stop, hedef:**
   - Limit, kırılan kenarın retestindedir (kenar + 0.05 ATR).
   - Stop son 7 barın dibinin ötesindedir.
   - Hedefler ölçülen hareket (taban yüksekliği) ve öndeki ≥ 1.0 ağırlıklı havuzlardır.
   - Kurulum 8 bar geçerlidir.

### C — `h15_prz`: 15m Bat / AB=CD PRZ + 5m dönüş teyidi + limit (yardımcı motor)

1. **Formasyon:** yeni bir 15m pivotu C (2/2) onaylandığında 15m zigzag test edilir.
   - **Bat:**
     - XA ≥ 3 ATR(15m)
     - B 0.362–0.52 XA
     - C 0.382–0.886 AB
     - PRZ = [0.86, 0.91] XA ∩ [1.618, 2.618] BC
     - X→C en fazla 200 adet 15m bar
   - **AB=CD:**
     - AB ≥ 2 ATR(15m)
     - C 0.382–0.886 AB
     - PRZ = [1.0, 1.272] AB ∩ [1.13, 2.24] BC
     - A→C en fazla 120 adet 15m bar
   - PRZ genişliği ≤ 2.5 ATR(15m) olmalı. Bat önce denenir.
2. **PRZ ve geçersizlik:**
   - Fiyat C onaylandıktan sonra 96 bar (8 saat) içinde PRZ'ye girmeli. Bu sırada C aşılırsa formasyon geçersizdir.
   - Uç nokta PRZ'nin uzak kenarını 0.5 ATR(15m)'den fazla geçerse formasyon başarısızdır. Bat'ta X geçilirse de
     başarısızdır.
3. **Dönüş teyidi:**
   - Uç noktadan sonra 12 bar içinde, uçtan önceki son mikro tepenin üstünde bir kapanış (mikro BOS) gerekir.
   - Order flow teyitleri A'daki 6 teyittir; ≥ 1'i gerekir.
4. **Giriş, stop, hedef:**
   - Limit dönüş bacağının %50'sindedir, ama PRZ'nin yakın kenarının üstünde olamaz.
   - Stop D ucunun ötesindedir.
   - Hedefler 0.382 AD, 0.618 AD, C noktası ve karşı havuzlardır.
   - Kurulum 12 bar geçerlidir.

### Ortak planlayıcı kuralları

- **Stop:** yapısal uç + max(0.10 ATR, 2 × spread, 2 tick) + stop kayması.
- **Asgari stop:** stop girişe 0.5 ATR'den yakınsa 0.5 ATR'ye genişletilir.
- **Planı reddeden durumlar:**
  - Stop 5 ATR'den uzaksa plan reddedilir.
  - Maliyet 0.20R'yi aşarsa plan reddedilir.
  - Net TP1 0.8R'nin altındaysa plan reddedilir.
- **Gerçekçi TP1:** ilk likidite 2.0R'den (net) uzaksa 1.2R'de sabit bir kısmi kâr TP1'i eklenir. Sonraki hedefler
  likidite seviyeleridir.
- **Dağılım ve başabaş:** dağılım %50 / %30 / %20'dir (2 hedefte %60 / %40). TP1 sonrası stop başabaşa çekilir.
- **Kovalama yok:** limit, fiyat girişe 1.2 ATR'den fazla yaklaşmadan yayınlanmaz.

## 5. Konfluens skoru (0–100, sabit ağırlıklar)

| Bileşen | Ağırlık | Ölçü |
|---|---|---|
| level | 0.20 | Havuz ağırlığı / 4. B için öndeki boşluk / 3 ATR(15m). C için 2 + PRZ'deki havuz ağırlığı. |
| pattern | 0.20 | Dedektörün kalite değeri |
| orderflow | 0.25 | Teyit sayısı / olası teyit sayısı |
| context | 0.15 | A ve C: 24 saatlik 15m aralığındaki iskonto/prim derinliği. B: 15m verimlilik / 0.5. |
| geometry | 0.12 | TP1 1–2R arasında en iyi; düşük maliyet daha iyi |
| btc | 0.08 | BTC rejimi ve ani ters BTC hareketi |

## 6. Kalite kontrol: puan kartı (scorecard)

Puan kartı yalnızca dolan ve kapanmış işlemlerle kurulur (net R).

**Hücreler:**
- tüm v2
- motor:yön
- motor:yön | rejim (1h rejimi, 5 sınıf)
- motor:yön | coin

**Tahmin (empirical Bayes, k = 30 işlem):** her seviye bir üst seviyeye doğru büzülür.
- μ_kurulum = (Σr + 30·μ_tüm) / (n + 30)
- μ_rejim = (Σr + 30·μ_kurulum) / (n + 30)
- EV = μ_coin = (Σr + 30·μ_rejim) / (n + 30)

## 7. Seçim (yalnızca dev)

1. **Puanlama:** dev walk-forward test aylarındaki (2026-06…2026-11) her kurulum, ayın başında yalnızca o tarihten
   önce kapanmış dev işlemleriyle (2026-03'ten itibaren) kurulan puan kartıyla puanlanır.
2. **Eşik arama:** her motor:yön için şu ızgara taranır.
   - Skor eşiği: {0, 50, 55, 60, 65, 70}
   - EV eşiği: {yok, −0.10, −0.05, 0, +0.05}
3. **Seçim:** walk-forward işlemlerinde (sembol başına aynı anda tek sinyal) **≥ 60 dolum ve ortalama R > 0** olan
   çiftler arasından **toplam net R'si en yüksek** olan seçilir. Uygun çift yoksa motor:yön elenir.

## 8. Onay (saklı dönem; HEPSİ gerekli)

**Saklı dönemin puanlanması:** saklı dönem, dev döneminin tamamıyla kurulan puan kartıyla ve dev'de seçilen eşik
çiftiyle bir kez test edilir.

**Koşullar:**
1. ≥ 100 dolmuş ve kapanmış işlem
2. Ortalama net R > 0
3. Gün-kümeli bootstrap %95 GA alt sınırı > 0
4. İki yarının her birinde ortalama R > 0

**Onaydan sonra:**
- Onaylanan motor:yön'ler, eşikleriyle birlikte `V2_APPROVED`'a yazılır.
- Canlı motor yalnızca bunları Telegram'a gönderir; diğerleri SQLite'a gölge kayıt olarak yazılır.
- Canlı puan kartı dev + saklı dönemin bütün kapanmış işlemleriyle başlar ve canlıda kapanan v2 gölge işlemleriyle
  büyür (ileri test).

**Kota yok:** günde 25–30 sinyal bir hedef olarak raporlanır ama kota değildir. Raporda skor/EV eşiğine göre
"sinyal/gün ↔ sonuç" tablosu yalnızca bilgi için verilir; hiçbir karar bu tablodan alınmaz.

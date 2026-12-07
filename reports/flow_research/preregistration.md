# Akış motoru (order flow + pozisyonlanma + likidite) — ön kayıt

Bu dosya, saklı dönem sonuçları hesaplanmadan **önce** yazıldı ve commit edildi. Saklı dönem paneli bu commit'ten sonra
üretilecek. Aşağıdaki kurallar sonuç görüldükten sonra değiştirilmeyecek.

## Amaç

Kullanıcı 5m grafikte günde 30–40 sinyal istiyor. Önceki bütün 5m kurulum dedektörleri (18 dedektör, v2 konfluens
motorları, öğrenen kalite kapısı) maliyet sonrası negatif çıktı. Bu motor, formasyon yerine alıcı/satıcı akışından,
pozisyonlanmadan ve derinlikten doğrudan bir sonraki 1 saatin yönünü tahmin etmeyi dener.

## Kaynaklar (araştırma)

- arXiv 2608.21888 (15m kısa vadeli dönüş, Binance): AUC ≈ 0.53; dönüş taker akışıyla aynı yöndeki hareketlerden sonra
  güçlü; brüt ≈ 1.3 bp, maliyetin altında.
- arXiv 2602.00776: LOB/akış özellikleri saniye ufkunda bilgi taşıyor; 5m'ye doğrudan aktarılamaz.
- Quarter-hour etkisi (arXiv 2607.09426): işlem başına brüt ≈ 0.5 bp.
- GitHub: hftbacktest (order book imbalance), LickHunterPRO (likidasyonlara karşı işlem, VWAP ofseti), TradingView
  CVD/OI scriptleri. Hiçbirinde maliyet sonrası, saklı dönem kanıtı yok.

Beklenti: literatür 5m'de maliyeti aşan bir kenar göstermiyor. Bu test, akış + pozisyonlanma birleşiminin bunu
değiştirip değiştirmediğini ölçer.

## Veri (hepsi gerçek Binance arşivi, `data_cache`)

- 1m klines (taker alış hacmi, işlem sayısı) → 5m barlar. Eksik barlar doldurulmaz, NaN kalır.
- `metrics` (5m): OI, top trader hesap/pozisyon L/S oranı, global hesap L/S oranı.
  - **Zamanlama kontrolü** (`leak1m.py`): global hesap oranı satırı, damgasından 5–9 dakika sonraki fiyatla korelasyon
    taşıyor. Yani satır damga + 5 dakikada henüz kesinleşmemiş. Bu yüzden **bütün metrics satırları damga + 15
    dakikada biliniyor** sayılır (`METRICS_DELAY_MIN=10`).
  - Gecikmesiz panelde L/S özellikleri dev'de +78 bp/işlem gösteriyordu. Bu sızıntıdır ve kullanılmaz.
- `bookDepth` ±%1 kümülatif notional dengesizliği (30 sn). Zamanlama kontrolü (`leakdepth.py`): fotoğraftan 1 dakika
  sonrası ile korelasyon 0.000.
- Funding: son kesinleşmiş oran. BTC bağlamı: BTC 5m getirileri, beta ve artık getiri.

## Model (dev: 2026-03-01 → 2026-09-01, evren: günlük önceki gün hacmine göre ilk 20)

- Özellikler: `flowlab.SETS["all"]`, 41 özellik.
  - Fiyat: rn1/3/12/48 (ATR ve √k ile normalize).
  - Akış: taker delta (1/3/12 bar), CVD z-skoru, hacim z-skoru, ortalama işlem büyüklüğü z-skoru, emilim, fitiller.
  - Konum: VWAP sapması, 24 saatlik aralık içindeki konum.
  - OI: OI z-skoru (15m/1h), likidasyon vekili ve OI birikimi etkileşimleri.
  - Pozisyonlanma: L/S z-skorları ve 1 saatlik değişimleri, "smart" farkı.
  - Derinlik dengesizliği; funding; BTC getirileri, beta, artık getiri, BTC taker deltası; log ATR.
- Hedef: `clip(f12 / ATR, −8, 8)`, yani bir sonraki 60 dakikanın ATR cinsinden getirisi.
- Ridge regresyon, λ = 50. Özellikler %0.5 / %99.5'te kırpılır ve standartlaştırılır; NaN ortalama sayılır.
- Bütün dev satırlarıyla eğitilir: 1,059,661 satır. Katsayılar `model_dev.json` içinde.
  - sha256: `0e8df2300dd9fd993ef124947902e0d03aef8de7b9014237fa9ba5ecc19d087b`.

## Sinyal ve işlem kuralları (sabit)

- **Uygunluk:** ATR ≥ 40 bp. ATR, son 48 ve son 288 barın ortalama gerçek aralığının yarı yarıya karışımıdır.
  Bu şartın amacı, maliyetin R içindeki payını sınırlamaktır.
- **Yön:** tahminin işareti.
- **Oran kontrolü (nedensel):**
  - d günü için eşik, d−7 … d−1 günlerinin uygun satırlarındaki |tahmin| değerlerinin (1 − 120 / günlük uygun satır)
    kantilidir. İlk gün için dev sonu eşiği kullanılır: `thr0` = 0.1818.
  - Ham hedef 120/gün. Dev'de bu, gerçekleşen yaklaşık 29 sinyal/gün verdi.
- **Coin başına tek açık sinyal:** önceki sinyal kapanmadan aynı coine yeni sinyal yok.
- **Giriş:** 5m kapanışından sonraki ilk 1m açılışında piyasa emri. Taker 5 bp + kayma 2 bp + yarım spread 1 bp.
- **Stop:** giriş ∓ 3 × ATR. Stop dolumunda 3 bp kayma, taker ücret. Aynı 1m barda hem stop hem hedef varsa stop sayılır.
- **Hedef:** giriş ± 1.5 × stop mesafesi. Limit emir, maker 2 bp; fiyatın hedefi 1 bp geçmesi gerekir.
- **Zaman çıkışı:** 24 bar (120 dakika) sonra piyasa emri.
- **Funding:** gerçek uzlaşma anlarında uygulanır.
- **R:** net PnL / (stop mesafesi + giriş/çıkış ücreti + stop kayması).

## Dev sonuçları (bilgi amaçlı, seçim burada yapıldı)

Gerçekçi seçim (nedensel eşik, coin başına tek açık sinyal), aylık genişleyen walk-forward:

| Özellikler | Ham/gün | n/gün | Ort. R | %95 GA |
|---|---|---|---|---|
| all | 120 | 28.8 | −0.007 | [−0.034, +0.022] |
| all | 70 | 17.2 | −0.004 | [−0.038, +0.032] |
| all, ATR ≥ 25 bp | 120 | 31.0 | −0.038 | [−0.065, −0.010] |
| all, stop 2 ATR, hedef 1×, 12 bar | 120 | 40.0 | −0.026 | [−0.050, −0.001] |

Geçmişe bakarak günün en iyi 35 adayını seçmek (aynı coinde üst üste işlem) +0.05…+0.075R gösteriyordu. Bu, birkaç
çöken küçük coinde tekrar tekrar açılan pozisyondan geliyordu. Nedensel seçimle ortadan kalktı ve karar için
kullanılmadı.

## Saklı dönemler (hiç bakılmadı)

- H1: 2025-07-01 → 2026-01-01. Evren `reports/adaptive_research/y2025h2/universe.json`.
- H2: 2026-09-01 → 2026-12-01. Evren `reports/adaptive_research/y2026/universe.json`.
- Model yalnızca dev ile eğitildi ve sabit kalır.

## Kabul kuralı ("pozitif kanıt")

Hepsi birlikte sağlanmalı:
1. Birleşik saklı ortalama R > 0.
2. Gün kümelemeli bootstrap ile %95 GA alt sınırı > 0.
3. H1 ve H2'nin her birinde ortalama R > 0.
4. En az 1000 işlem.
5. Ortalama en az 25 sinyal/gün.

Sağlanmazsa "pozitif kanıt yok" yazılır. Canlıda sinyaller kullanıcı istediği için yine gönderilebilir, ama
**DENEYSEL** etiketi ve ölçülen saklı sonuçla. Kıyas için eski sistemin filtresiz sonucu −0.175R/işlemdir. Bu kıyas
karar için değil, bilgi içindir.

## Yeniden üretme

```
cd <çalışma klasörü>
METRICS_DELAY_MIN=10 python <repo>/tools/flow_research/panel.py <repo>/reports/adaptive_research/y2026/universe.json 2026-03-01 2026-09-01 dev_d10.npz
python <repo>/tools/flow_research/devgrid.py 120,40,3,1.5,24
python <repo>/tools/flow_research/devfinal.py
METRICS_DELAY_MIN=10 python <repo>/tools/flow_research/panel.py <repo>/reports/adaptive_research/y2025h2/universe.json 2025-07-01 2026-01-01 h1.npz
METRICS_DELAY_MIN=10 python <repo>/tools/flow_research/panel.py <repo>/reports/adaptive_research/y2026/universe.json 2026-09-01 2026-12-01 h2.npz
python <repo>/tools/flow_research/holdout.py <repo>/reports/flow_research/model_dev.json h1.npz h2.npz <repo>/reports/flow_research/results.json
```

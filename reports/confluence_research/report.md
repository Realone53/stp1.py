# Konfluens motorları (v2) araştırma raporu

Motorlar: **A** `lq_sweep_mss` (15m/1h/gün/hafta likidite havuzu süpürme + reclaim + 5m mikro BOS), **B** `tr_break_retest` (15m trend + 5m taban kırılımı + retest, hacim / taker / OI teyidi, sahte kırılım kontrolleri), **C** `h15_prz` (15m Bat / AB=CD PRZ + 5m mikro BOS). Kurallar ön-kayıtta (`preregistration.md`) sonuçlardan önce sabitlendi.

- Geliştirme (dev): **2026-03-01 → 2026-12-01**; walk-forward test ayları 2026-06-01 → 2026-12-01
- Saklı (holdout, 5m'de daha önce hiç kullanılmadı): **2025-07-01 → 2026-01-01**; yarılar 2025-07-01→2025-10-01 ve 2025-10-01→2026-01-01
- Evren: her gün önceki günün hacmine göre ilk 20 kripto USDT-M perpetual. Maliyetler: maker 2.0 bps, taker 5.0 bps, stop kayması 3 bps, spread 2 bps (arşivde spread yok: VARSAYIM), funding gerçek. Sonuçlar net R (tam stop = −1R).
- Kurulum sayısı: dev 5,118, saklı 3,479.

## Karar (saklı dönem, dev'de seçilen skor + EV eşiğiyle)

| Motor:yön | Min skor | Min EV | Dev WF dolum / ort. R | Saklı dolum | Kazanma | TP1 | Ort. R | %95 GA | 1. yarı | 2. yarı | Karar |
|---|---|---|---|---|---|---|---|---|---|---|---|
| lq_sweep_mss:LONG | 0 | +0.00 | 98 / +0.113 | 75 | 39% | 39% | -0.174 | [-0.441, +0.116] | -0.214 | -0.131 | ✗ only 75 holdout fills (< 100); holdout mean -0.174R <= 0; 95% CI includes zero; first half -0.214R; second half -0.131R |
| lq_sweep_mss:SHORT | 0 | -0.10 | 236 / +0.086 | 256 | 40% | 41% | -0.021 | [-0.191, +0.166] | -0.149 | +0.098 | ✗ holdout mean -0.021R <= 0; 95% CI includes zero; first half -0.149R |
| tr_break_retest:LONG | – | – | – | – | – | – | – | – | – | – | ✗ no score / EV threshold with >= 60 walk-forward fills and a positive mean R |
| tr_break_retest:SHORT | – | – | – | – | – | – | – | – | – | – | ✗ no score / EV threshold with >= 60 walk-forward fills and a positive mean R |
| h15_prz:LONG | – | – | – | – | – | – | – | – | – | – | ✗ no score / EV threshold with >= 60 walk-forward fills and a positive mean R |
| h15_prz:SHORT | – | – | – | – | – | – | – | – | – | – | ✗ no score / EV threshold with >= 60 walk-forward fills and a positive mean R |

**Hiçbir motor/yön ön-kayıtlı kabul kuralını geçemedi.** Canlı motor bunları Telegram'a işlem sinyali olarak göndermez (gölge kayıt olarak izler); `telegram.send_unapproved: true` ile uyarı etiketiyle gönderilebilir.

## Filtresiz sonuçlar (her kurulum, filtre yok)

| Motor:yön | Dev dolum | Dev kazanma | Dev ort. R | Saklı sinyal/gün | Saklı dolum oranı | Saklı dolum | Saklı kazanma | Saklı TP1 | Saklı ort. R | Saklı %95 GA | Sabit TP1 payı |
|---|---|---|---|---|---|---|---|---|---|---|---|
| lq_sweep_mss:LONG | 719 | 39% | -0.123 | 5.23 | 47% | 453 | 40% | 39% | -0.136 | [-0.254, -0.014] | 46% |
| lq_sweep_mss:SHORT | 446 | 43% | -0.001 | 3.85 | 45% | 322 | 39% | 40% | -0.037 | [-0.191, +0.133] | 47% |
| tr_break_retest:LONG | 67 | 46% | -0.095 | 0.46 | 69% | 59 | 32% | 32% | -0.335 | [-0.610, -0.055] | 4% |
| tr_break_retest:SHORT | 56 | 48% | +0.065 | 0.66 | 73% | 88 | 45% | 45% | -0.025 | [-0.291, +0.237] | 2% |
| h15_prz:LONG | 93 | 49% | +0.107 | 0.77 | 42% | 60 | 43% | 43% | +0.010 | [-0.316, +0.316] | 45% |
| h15_prz:SHORT | 50 | 32% | -0.339 | 0.40 | 36% | 26 | 31% | 27% | -0.419 | [-0.794, -0.096] | 42% |

## Sonuç nereden geliyor? (her dolan ve kapanan kurulum, filtre ve portföy sınırı yok)

'Komisyonsuz' = komisyon geri eklenmiş R (stop kayması ve spread varsayımı içinde kalır). 'MFE' = dolumdan sonra fiyatın lehte gittiği en uzak nokta (R). Hedefe uzaklık ile gerçek hareket karşılaştırılır.

| Dönem | Motor | Dolum | Net ort. R | Komisyonsuz | Komisyon + funding'siz | Medyan TP1 (R) | Medyan MFE (R) | MFE ≥ 1R | MFE ≥ TP1 | Tam stop | Dolum barında stop | Başa baş stop | Süre çıkışı |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| dev | lq_sweep_mss | 1184 | -0.078 | -0.021 | -0.024 | 1.20 | 0.84 | 46% | 40% | 60% | 0.3% | 26% | 7% |
| dev | tr_break_retest | 124 | -0.012 | +0.028 | +0.031 | 1.06 | 1.00 | 51% | 51% | 52% | 0.0% | 19% | 4% |
| dev | h15_prz | 153 | -0.079 | -0.019 | -0.026 | 1.30 | 1.11 | 54% | 42% | 58% | 0.0% | 32% | 2% |
| dev | ALL | 1461 | -0.072 | -0.017 | -0.020 | 1.20 | 0.88 | 47% | 41% | 59% | 0.2% | 26% | 6% |
| saklı | lq_sweep_mss | 793 | -0.101 | -0.039 | -0.038 | 1.20 | 0.85 | 45% | 40% | 60% | 0.4% | 26% | 6% |
| saklı | tr_break_retest | 150 | -0.129 | -0.082 | -0.084 | 1.11 | 0.74 | 41% | 42% | 59% | 0.7% | 17% | 7% |
| saklı | h15_prz | 93 | -0.149 | -0.079 | -0.081 | 1.20 | 0.97 | 49% | 38% | 61% | 3.2% | 25% | 3% |
| saklı | ALL | 1036 | -0.110 | -0.049 | -0.049 | 1.20 | 0.84 | 45% | 40% | 60% | 0.7% | 25% | 6% |

Okuma: komisyon geri eklendiğinde ortalama sıfıra yakın veya negatifse, girişlerin yön avantajı yoktur ve zarar maliyetten gelir. Sinyal sayısını artırmak bu durumda toplam zararı büyütür.

## Rejime göre (filtresiz; dolum / ort. R)

| Motor:yön | STRONG_UPTREND dev | STRONG_UPTREND saklı | WEAK_UPTREND dev | WEAK_UPTREND saklı | RANGE dev | RANGE saklı | WEAK_DOWNTREND dev | WEAK_DOWNTREND saklı | STRONG_DOWNTREND dev | STRONG_DOWNTREND saklı |
|---|---|---|---|---|---|---|---|---|---|---|
| lq_sweep_mss:LONG | 6 / -0.27 | 2 / -1.01 | 124 / +0.11 | 52 / -0.20 | 287 / -0.22 | 198 / -0.25 | 159 / -0.24 | 114 / +0.01 | 144 / +0.00 | 89 / -0.04 |
| lq_sweep_mss:SHORT | 126 / -0.25 | 82 / -0.05 | 130 / +0.13 | 88 / +0.03 | 157 / +0.12 | 121 / +0.06 | 33 / -0.14 | 31 / -0.66 | 0 / – | 1 / +1.95 |
| tr_break_retest:LONG | 25 / +0.27 | 25 / -0.45 | 24 / -0.34 | 19 / -0.39 | 18 / -0.27 | 15 / -0.07 | 0 / – | 0 / – | 0 / – | 0 / – |
| tr_break_retest:SHORT | 0 / – | 0 / – | 0 / – | 0 / – | 11 / -0.03 | 35 / -0.34 | 23 / +0.04 | 34 / +0.13 | 22 / +0.13 | 20 / +0.37 |
| h15_prz:LONG | 3 / +0.08 | 0 / – | 24 / +0.15 | 11 / +0.29 | 41 / -0.09 | 28 / -0.33 | 11 / +0.20 | 11 / +0.43 | 14 / +0.53 | 10 / +0.18 |
| h15_prz:SHORT | 13 / -0.49 | 6 / -0.73 | 10 / -0.70 | 5 / +0.18 | 20 / +0.09 | 11 / -0.47 | 5 / -0.66 | 4 / -0.58 | 2 / -1.00 | 0 / – |

## Birleşik sistem (saklı dönem, canlı portföy kurallarıyla)

Canlı kurallar: sembol başına tek sinyal, stop sonrası 30 dk bekleme, aynı anda en fazla 6 aktif sinyal ve yön başına 4. 'Limitsiz' satırlar bu iki sınırı kaldırır.

| Küme | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |
|---|---|---|---|---|---|---|---|---|---|
| Onaylananlar | 0.0 | – | 0 | – | – | – | – | +0.0 | 0.0 |
| Onaylananlar · limitsiz | 0.0 | – | 0 | – | – | – | – | +0.0 | 0.0 |
| Dev'de seçilen filtreler (onaysızlar dahil) | 3.9 | 46% | 329 | 40% | 40% | -0.065 | [-0.210, +0.081] | -21.2 | 38.7 |
| Dev'de seçilen filtreler (onaysızlar dahil) · limitsiz | 3.9 | 46% | 329 | 40% | 40% | -0.065 | [-0.210, +0.081] | -21.2 | 38.7 |
| Filtresiz | 10.8 | 49% | 969 | 40% | 39% | -0.110 | [-0.182, -0.034] | -106.5 | 111.9 |
| Filtresiz · limitsiz | 10.9 | 49% | 972 | 40% | 39% | -0.109 | [-0.183, -0.033] | -105.9 | 111.4 |

## Sinyal sayısı ↔ sonuç dengesi (bilgi amaçlı; hiçbir karar bu tablodan verilmedi)

Bütün motorlara aynı filtre uygulanır, portföy sınırı yok. 'EV' = puan kartının tahmini (dolan işlem başına net R).

| Min skor | Min EV | Dev WF sinyal/gün | Dev WF ort. R | Saklı sinyal/gün | Saklı dolum | Saklı kazanma | Saklı TP1 | Saklı ort. R | Saklı %95 GA | Saklı toplam R |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | yok | 10.4 | -0.094 | 10.9 | 972 | 40% | 39% | -0.109 | [-0.183, -0.033] | -105.9 |
| 0 | -0.10 | 6.1 | +0.016 | 6.4 | 573 | 40% | 40% | -0.088 | [-0.195, +0.012] | -50.4 |
| 0 | -0.05 | 4.7 | +0.039 | 5.8 | 530 | 40% | 40% | -0.082 | [-0.194, +0.025] | -43.7 |
| 0 | +0.00 | 3.3 | +0.009 | 4.3 | 385 | 39% | 39% | -0.082 | [-0.219, +0.061] | -31.6 |
| 0 | +0.05 | 2.3 | -0.004 | 3.2 | 268 | 42% | 42% | -0.006 | [-0.162, +0.162] | -1.7 |
| 50 | yok | 10.4 | -0.094 | 10.8 | 968 | 40% | 39% | -0.107 | [-0.182, -0.031] | -103.6 |
| 50 | -0.10 | 6.1 | +0.017 | 6.3 | 570 | 40% | 40% | -0.086 | [-0.195, +0.016] | -49.0 |
| 50 | -0.05 | 4.7 | +0.040 | 5.8 | 527 | 40% | 40% | -0.080 | [-0.196, +0.025] | -42.3 |
| 50 | +0.00 | 3.3 | +0.007 | 4.3 | 382 | 39% | 40% | -0.079 | [-0.213, +0.064] | -30.2 |
| 50 | +0.05 | 2.3 | -0.007 | 3.1 | 265 | 42% | 42% | -0.001 | [-0.167, +0.167] | -0.3 |
| 55 | yok | 10.0 | -0.102 | 10.3 | 927 | 39% | 39% | -0.119 | [-0.198, -0.039] | -110.0 |
| 55 | -0.10 | 5.9 | +0.002 | 6.0 | 547 | 40% | 40% | -0.098 | [-0.207, +0.014] | -53.6 |
| 55 | -0.05 | 4.5 | +0.014 | 5.5 | 504 | 39% | 40% | -0.094 | [-0.215, +0.029] | -47.6 |
| 55 | +0.00 | 3.2 | -0.031 | 4.0 | 366 | 38% | 39% | -0.099 | [-0.231, +0.045] | -36.2 |
| 55 | +0.05 | 2.2 | -0.024 | 3.0 | 252 | 40% | 41% | -0.030 | [-0.191, +0.133] | -7.6 |
| 60 | yok | 8.4 | -0.085 | 8.7 | 797 | 39% | 39% | -0.127 | [-0.212, -0.040] | -101.0 |
| 60 | -0.10 | 5.0 | +0.018 | 5.0 | 469 | 40% | 40% | -0.101 | [-0.219, +0.019] | -47.4 |
| 60 | -0.05 | 3.8 | +0.030 | 4.6 | 431 | 39% | 40% | -0.092 | [-0.217, +0.038] | -39.8 |
| 60 | +0.00 | 2.7 | -0.012 | 3.3 | 311 | 38% | 38% | -0.112 | [-0.261, +0.043] | -34.9 |
| 60 | +0.05 | 2.0 | -0.002 | 2.4 | 209 | 40% | 40% | -0.049 | [-0.221, +0.137] | -10.2 |
| 65 | yok | 6.1 | -0.094 | 6.1 | 577 | 40% | 40% | -0.113 | [-0.214, -0.006] | -64.9 |
| 65 | -0.10 | 3.6 | +0.027 | 3.6 | 351 | 42% | 42% | -0.082 | [-0.211, +0.052] | -28.7 |
| 65 | -0.05 | 2.9 | +0.036 | 3.3 | 323 | 42% | 42% | -0.064 | [-0.207, +0.083] | -20.6 |
| 65 | +0.00 | 2.1 | +0.019 | 2.4 | 229 | 41% | 41% | -0.073 | [-0.251, +0.107] | -16.8 |
| 65 | +0.05 | 1.5 | +0.045 | 1.6 | 142 | 44% | 45% | +0.014 | [-0.199, +0.256] | +2.0 |
| 70 | yok | 3.6 | -0.051 | 3.8 | 362 | 42% | 42% | -0.058 | [-0.180, +0.069] | -21.1 |
| 70 | -0.10 | 2.3 | +0.081 | 2.2 | 215 | 45% | 46% | -0.002 | [-0.164, +0.167] | -0.5 |
| 70 | -0.05 | 1.8 | +0.105 | 2.1 | 198 | 45% | 46% | +0.014 | [-0.162, +0.185] | +2.8 |
| 70 | +0.00 | 1.3 | +0.091 | 1.5 | 141 | 44% | 45% | +0.002 | [-0.213, +0.208] | +0.3 |
| 70 | +0.05 | 1.0 | +0.119 | 0.9 | 75 | 47% | 48% | +0.094 | [-0.175, +0.387] | +7.0 |

## Coin bazında (dev, ≥ 20 dolum; puan kartının coin hücreleri)

**En iyi:** ENAUSDT lq_sweep_mss:LONG n=22 +0.48R; NEARUSDT lq_sweep_mss:SHORT n=23 +0.28R; SOLUSDT lq_sweep_mss:SHORT n=29 +0.27R; SUIUSDT lq_sweep_mss:LONG n=21 +0.21R; DOGEUSDT lq_sweep_mss:LONG n=23 -0.01R; HYPEUSDT lq_sweep_mss:SHORT n=26 -0.09R; ZECUSDT lq_sweep_mss:LONG n=39 -0.14R; ZECUSDT lq_sweep_mss:SHORT n=21 -0.16R; 1000PEPEUSDT lq_sweep_mss:SHORT n=22 -0.21R; ADAUSDT lq_sweep_mss:LONG n=29 -0.22R

**En kötü:** SOLUSDT lq_sweep_mss:LONG n=28 -0.62R; XRPUSDT lq_sweep_mss:LONG n=24 -0.47R; ETHUSDT lq_sweep_mss:LONG n=21 -0.42R; HYPEUSDT lq_sweep_mss:LONG n=28 -0.35R; 1000PEPEUSDT lq_sweep_mss:LONG n=31 -0.33R; NEARUSDT lq_sweep_mss:LONG n=28 -0.31R; ADAUSDT lq_sweep_mss:LONG n=29 -0.22R; 1000PEPEUSDT lq_sweep_mss:SHORT n=22 -0.21R; ZECUSDT lq_sweep_mss:SHORT n=21 -0.16R; ZECUSDT lq_sweep_mss:LONG n=39 -0.14R

Toplam 16 coin hücresi ≥ 20 dolumlu. Küçük örnekte coin sonucu gürültülüdür; bu yüzden puan kartı coin sonucunu rejim ve kurulum ortalamasına doğru büzer (k = 30 işlem).

## Veri kalitesi

- dev: 672 iş; OI olan 672, bookDepth olan 672, funding olan 672; 1m bar 18,907,200, eksik 1m bar 0 (doldurulmadı; eksik barlı üst barlarda sinyal yok).
- holdout: 365 iş; OI olan 365, bookDepth olan 365, funding olan 365; 1m bar 11,256,420, eksik 1m bar 450 (doldurulmadı; eksik barlı üst barlarda sinyal yok).
- Order book teyidi arşivde ±%1 kümülatif derinlik dengesizliğidir (bookDepth, 30–60 sn). 2025 dosyalarında ±%0.2 seviyesi yok; v2 motorları bu yüzden her iki dönemde de ±%1'i kullanır. Gerçek L2 / spread geçmişi arşivde yok.
- Likidasyon akışı arşivde yok: 'OI düştü' teyidi pozisyon kapanmasını ölçer, likidasyonu tahmin etmez.


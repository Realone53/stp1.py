# Adaptif kalite kapısı: ileri test (walk-forward) raporu

Canlı yayın politikası olduğu gibi, geçmiş veride **gün gün** çalıştırıldı. Kapı başlangıçta hiçbir şey bilmez; her karardan önce yalnızca o ana kadar **kapanmış** işlemleri öğrenir. Kurallar ön-kayıtta (`preregistration.md`) sonuçlardan önce sabitlendi.

- Çalışma aralığı: 2025-07-01 → 2026-12-01 (ilk pencereden önceki süre öğrenme ısınmasıdır, sayılmaz).
- Değerlendirme pencereleri: **2025-H2** 2025-09-01 → 2026-01-01; **2026** 2026-03-01 → 2026-12-01.
- 18 dedektörün hepsi; her gün önceki günün hacmine göre ilk 20 kripto USDT-M perpetual. Kurulum: 185,280; gölge işlem (öğrenme verisi): 74,286.
- Kapı: beklenen net R (dolan işlem başına) ≥ +0.05R; yarı ömür 90 gün; büzülme k = 30; fren: son 40 gönderilen işlemin ortalaması < -0.15R ise eşik +0.05R, < -0.30R ise eşik +0.10R.
- Maliyetler ve sonuç birimi diğer raporlarla aynı: komisyon, kayma, spread varsayımı ve gerçek funding dahil net R (tam stop = −1R).

## Karar

**Pozitif kanıt yok** (mean -0.199R <= 0; 95% CI entirely below zero; 2025-H2 mean -0.272R; 2026 mean -0.177R). Kullanıcı sinyal istediği için canlı mesajlar yine gönderilir, ama **DENEYSEL** etiketi ve aşağıdaki ölçülmüş sayılarla.

## Gönderilen sinyaller (canlı portföy kurallarıyla)

| Pencere | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |
|---|---|---|---|---|---|---|---|---|---|
| 2025-H2 | 2.7 | 64% | 213 | 26% | 26% | -0.272 | [-0.439, -0.113] | -58.0 | 58.0 |
| 2026 | 4.1 | 61% | 677 | 26% | 26% | -0.177 | [-0.298, -0.056] | -119.5 | 119.5 |
| toplam | 3.6 | 61% | 890 | 26% | 26% | -0.199 | [-0.305, -0.099] | -177.5 | 177.5 |

## Karşılaştırma: kapı olmadan (her kurulum, aynı portföy kuralları)

| Pencere | Sinyal/gün | Dolum oranı | Dolum | Kazanma | TP1 | Ort. R | %95 GA | Toplam R | Maks. DD (R) |
|---|---|---|---|---|---|---|---|---|---|
| 2025-H2 | 115.9 | 65% | 9210 | 28% | 28% | -0.189 | [-0.220, -0.158] | -1744.1 | 1750.9 |
| 2026 | 119.8 | 65% | 21304 | 28% | 28% | -0.169 | [-0.188, -0.149] | -3593.9 | 3600.2 |
| toplam | 118.6 | 65% | 30514 | 28% | 28% | -0.175 | [-0.192, -0.157] | -5338.0 | 5346.8 |

## Aylık

| Ay | Kapı: sinyal/gün | Kapı: dolum | Kapı: kazanma | Kapı: ort. R | Kapı: toplam R | Kapısız: ort. R |
|---|---|---|---|---|---|---|
| 2025-09 | 1.7 | 40 | 18% | -0.550 | -22.0 | -0.251 |
| 2025-10 | 1.1 | 22 | 27% | +0.030 | +0.7 | -0.165 |
| 2025-11 | 6.2 | 115 | 29% | -0.196 | -22.6 | -0.169 |
| 2025-12 | 2.0 | 36 | 25% | -0.390 | -14.1 | -0.185 |
| 2026-03 | 0.7 | 18 | 22% | -0.527 | -9.5 | -0.158 |
| 2026-04 | 2.3 | 41 | 22% | -0.400 | -16.4 | -0.140 |
| 2026-05 | 1.3 | 19 | 11% | -0.763 | -14.5 | -0.142 |
| 2026-06 | 3.6 | 68 | 24% | -0.351 | -23.8 | -0.162 |
| 2026-07 | 3.8 | 76 | 26% | -0.147 | -11.1 | -0.151 |
| 2026-08 | 9.2 | 168 | 32% | -0.018 | -3.0 | -0.202 |
| 2026-09 | 1.2 | 20 | 25% | -0.243 | -4.9 | -0.193 |
| 2026-10 | 8.0 | 154 | 25% | -0.013 | -2.0 | -0.207 |
| 2026-11 | 6.3 | 113 | 25% | -0.303 | -34.2 | -0.163 |

## Kalibrasyon: tahmin sonucu öngörüyor mu?

Değerlendirme pencerelerindeki her gölge işlem, karar anındaki tahmine göre gruplandı. Tahmin işe yarıyorsa gerçekleşen ortalama R soldan sağa artmalıdır.

| Tahmini beklenti | İşlem | Gerçekleşen ort. R | Kazanma | %95 GA |
|---|---|---|---|---|
| [−∞, -0.20) | 26532 | -0.169 | 27% | [-0.190, -0.147] |
| [-0.20, -0.10) | 21040 | -0.159 | 30% | [-0.180, -0.139] |
| [-0.10, +0.00) | 12103 | -0.121 | 32% | [-0.147, -0.094] |
| [+0.00, +0.05) | 2686 | -0.177 | 30% | [-0.235, -0.116] |
| [+0.05, +0.10) | 1489 | -0.137 | 30% | [-0.204, -0.063] |
| [+0.10, +0.15) | 695 | -0.186 | 26% | [-0.304, -0.070] |
| [+0.15, +∞) | 632 | -0.167 | 25% | [-0.290, -0.033] |

## Gönderilenler: strateji ve kalite notu

| Strateji:yön | Sinyal | Dolum | Kazanma | Ort. R | Toplam R |
|---|---|---|---|---|---|
| sweep_reclaim:LONG | 487 | 318 | 25% | -0.056 | -17.8 |
| sweep_reclaim:SHORT | 245 | 173 | 25% | -0.176 | -30.5 |
| fvg_retest:SHORT | 230 | 98 | 28% | -0.314 | -30.8 |
| fvg_retest:LONG | 117 | 50 | 20% | -0.191 | -9.5 |
| lq_sweep_mss:SHORT | 66 | 37 | 35% | -0.279 | -10.3 |
| supply_demand:LONG | 64 | 44 | 14% | -0.453 | -19.9 |
| failed_break:SHORT | 60 | 50 | 36% | -0.276 | -13.8 |
| failed_break:LONG | 35 | 24 | 17% | -0.482 | -11.6 |
| lq_sweep_mss:LONG | 35 | 25 | 36% | -0.104 | -2.6 |
| h15_prz:LONG | 18 | 10 | 20% | -0.664 | -6.6 |
| tr_break_retest:SHORT | 18 | 11 | 36% | -0.259 | -2.9 |
| harmonic_abcd:LONG | 15 | 8 | 25% | -0.596 | -4.8 |
| head_shoulders:LONG | 15 | 12 | 42% | -0.177 | -2.1 |
| liquidation_flush:SHORT | 11 | 7 | 29% | -0.346 | -2.4 |
| flag_pennant:LONG | 11 | 8 | 38% | +0.024 | +0.2 |
| liquidation_flush:LONG | 5 | 1 | 0% | -1.000 | -1.0 |
| breakout_retest:SHORT | 4 | 3 | 33% | -0.527 | -1.6 |
| head_shoulders:SHORT | 4 | 3 | 0% | -1.000 | -3.0 |
| breakout_retest:LONG | 3 | 3 | 33% | -0.481 | -1.4 |
| supply_demand:SHORT | 3 | 2 | 0% | -1.000 | -2.0 |
| compression_expansion:SHORT | 1 | 1 | 0% | -1.000 | -1.0 |
| flag_pennant:SHORT | 1 | 1 | 0% | -1.000 | -1.0 |
| double_top_bottom:LONG | 1 | 1 | 0% | -1.002 | -1.0 |

| Not | Sinyal | Dolum | Kazanma | Ort. R | %95 GA |
|---|---|---|---|---|---|
| A | 925 | 566 | 26% | -0.171 | [-0.303, -0.035] |
| B | 263 | 173 | 24% | -0.276 | [-0.489, -0.047] |
| C | 261 | 151 | 29% | -0.219 | [-0.391, -0.051] |

Fren: seviye 0: 611 sinyal, seviye 1: 323 sinyal, seviye 2: 515 sinyal (karar anındaki seviye).

## Duyarlılık (bilgi amaçlı; canlı varsayılan yukarıdaki ön-kayıtlı ayardır)

| Varyant | Sinyal/gün | Dolum | Kazanma | Ort. R | %95 GA | 2025-H2 ort. R | 2026 ort. R |
|---|---|---|---|---|---|---|---|
| ev_min 0.00 | 8.8 | 2116 | 29% | -0.171 | [-0.236, -0.108] | -0.239 | -0.151 |
| ev_min 0.10 | 1.6 | 389 | 24% | -0.188 | [-0.361, -0.007] | -0.543 | -0.139 |
| ev_min 0.15 | 0.9 | 224 | 28% | +0.012 | [-0.237, +0.283] | -0.600 | +0.062 |
| fren kapalı | 10.3 | 2476 | 28% | -0.183 | [-0.242, -0.119] | -0.258 | -0.156 |
| yarı ömür 60 gün | 3.3 | 811 | 25% | -0.256 | [-0.361, -0.145] | -0.354 | -0.229 |
| yarı ömür 180 gün | 3.9 | 921 | 27% | -0.198 | [-0.298, -0.097] | -0.253 | -0.180 |
| unutma yok | 5.0 | 1204 | 28% | -0.162 | [-0.257, -0.076] | -0.263 | -0.136 |
| büzülme k=60 | 0.7 | 181 | 29% | +0.077 | [-0.223, +0.374] | -1.000 | +0.107 |

## Veri kalitesi

- y2025h2: 365 iş; OI olan 365, bookDepth olan 365, funding olan 365; 1m bar 11,256,420, eksik 1m bar 450 (doldurulmadı).
- y2026: 672 iş; OI olan 672, bookDepth olan 672, funding olan 672; 1m bar 18,907,200, eksik 1m bar 0 (doldurulmadı).
- Arşivde spread geçmişi ve likidasyon akışı yok; derinlik teyidi ±%1 kümülatif dengesizliktir.


# STP5M araştırma raporu: her strateji tek başına, geliştirme / saklı dönem

- Geliştirme (seçim) dönemi: **2026-03-01 → 2026-08-01** (bitiş hariç)
- Saklı (out-of-sample) dönem: **2026-08-01 → 2026-12-01**; yarılar 2026-08-01→2026-10-01 ve 2026-10-01→2026-12-01
- Walk-forward: 2026-06-01 tarihinden itibaren aylık, genişleyen (anchored) eğitim penceresi
- Evren: her gün, bir önceki günün USDT hacmine göre ilk 20 kripto USDT-M perpetual (listeleme ≥ 14 gün; hisse/ETF/emtia perp'leri hariç). Isınma: 8 gün.
- Maliyetler: maker 2.0 bps, taker 5.0 bps, stop kayması 3 bps, limit dolumu için fiyatın emri 1 bps geçmesi şartı, varsayılan spread 2 bps (2026 spread arşivi yok: VARSAYIM). Funding gerçek arşiv verisi.
- R birimi: tam stopun maliyetler dahil gerçek kaybı (tam stop = −1R). Bütün sonuçlar ücretler dahil nettir.
- Toplam kurulum (setup): 109,966; iş (sembol × dönem): 672

## Ön-kayıtlı kabul kuralı

Geliştirme döneminde: rejim başına ≥ 30 dolum ve ortalama R > 0 olan rejimler seçilir; ardından [0.0, 50.0, 55.0, 60.0, 65.0, 70.0, 75.0] eşiklerinden, ≥ 60 dolumla ortalama R'yi en yükselten skor eşiği seçilir. Saklı dönemde onay için HEPSİ gerekir: ≥ 100 dolum, ortalama R > 0, gün-kümeli %95 güven aralığının alt sınırı > 0, iki yarının ikisi de > 0 ve walk-forward OOS ortalaması > 0.

## Karar tablosu (saklı dönem, seçilen rejim + skor filtresiyle)

| Strateji:yön | Seçilen rejimler | Min skor | Dolum | Kazanma | Ort. R | %95 GA | 1. yarı | 2. yarı | WF OOS | Karar |
|---|---|---|---|---|---|---|---|---|---|---|
| sweep_reclaim:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| sweep_reclaim:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| failed_break:LONG | – | – | – | – | – | – | – | – | -0.183 (124) | ✗ no regime with >= 30 dev fills and positive mean R |
| failed_break:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| breakout_retest:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| breakout_retest:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| compression_expansion:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| compression_expansion:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| flag_pennant:LONG | WEAK_UPTREND | 65 | 75 | 32% | -0.262 | [-0.499, +0.010] | -0.261 | -0.265 | -0.192 (96) | ✗ only 75 out-of-sample fills (< 100); out-of-sample mean -0.262R <= 0; 95% CI includes zero; first half -0.261R; second half -0.265R; walk-forward OOS -0.192R |
| flag_pennant:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| double_top_bottom:LONG | – | – | – | – | – | – | – | – | -0.082 (28) | ✗ no score threshold with >= 60 dev fills and positive mean R |
| double_top_bottom:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| head_shoulders:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| head_shoulders:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| fvg_retest:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| fvg_retest:SHORT | STRONG_UPTREND | 0 | 225 | 27% | -0.123 | [-0.342, +0.137] | -0.127 | -0.111 | -0.153 (177) | ✗ out-of-sample mean -0.123R <= 0; 95% CI includes zero; first half -0.127R; second half -0.111R; walk-forward OOS -0.153R |
| supply_demand:LONG | – | – | – | – | – | – | – | – | -0.144 (55) | ✗ no score threshold with >= 60 dev fills and positive mean R |
| supply_demand:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_bat:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_bat:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_abcd:LONG | RANGE | 0 | 80 | 36% | -0.187 | [-0.451, +0.081] | -0.212 | -0.152 | -0.072 (90) | ✗ only 80 out-of-sample fills (< 100); out-of-sample mean -0.187R <= 0; 95% CI includes zero; first half -0.212R; second half -0.152R; walk-forward OOS -0.072R |
| harmonic_abcd:SHORT | – | – | – | – | – | – | – | – | -0.136 (25) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_gartley:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_gartley:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_butterfly_crab:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| harmonic_butterfly_crab:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| liquidation_flush:LONG | WEAK_UPTREND | 60 | 43 | 37% | -0.161 | [-0.531, +0.250] | -0.059 | -0.279 | -0.185 (19) | ✗ only 43 out-of-sample fills (< 100); out-of-sample mean -0.161R <= 0; 95% CI includes zero; first half -0.059R; second half -0.279R; walk-forward OOS -0.185R |
| liquidation_flush:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| htf_pullback:LONG | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |
| htf_pullback:SHORT | – | – | – | – | – | – | – | – | – (0) | ✗ no regime with >= 30 dev fills and positive mean R |

**Hiçbir strateji/yön ön-kayıtlı kabul kuralını geçemedi.** Canlı motor varsayılan ayarla Telegram'a işlem sinyali göndermez; bütün kurulumlar yalnızca SQLite'a 'gölge' (shadow) kayıt olarak yazılır ve sonuçları izlenir.

## Filtresiz temel sonuçlar (her kurulum, skor/rejim filtresi yok)

| Strateji:yön | Kurulum | Geliştirme dolum | Geliştirme ort. R | Saklı dolum | Saklı kazanma | Saklı ort. R | Saklı %95 GA | Saklı sinyal/gün |
|---|---|---|---|---|---|---|---|---|
| sweep_reclaim:LONG | 33428 | 7937 | -0.192 | 6238 | 23% | -0.221 | [-0.272, -0.164] | 72.59 |
| sweep_reclaim:SHORT | 28614 | 6782 | -0.163 | 5249 | 24% | -0.158 | [-0.210, -0.098] | 63.09 |
| failed_break:LONG | 4173 | 1504 | -0.126 | 1246 | 34% | -0.159 | [-0.238, -0.073] | 14.05 |
| failed_break:SHORT | 4312 | 1491 | -0.078 | 1184 | 39% | -0.073 | [-0.152, +0.005] | 13.75 |
| breakout_retest:LONG | 1664 | 514 | -0.164 | 392 | 40% | -0.146 | [-0.265, -0.025] | 4.07 |
| breakout_retest:SHORT | 1219 | 381 | -0.163 | 328 | 38% | -0.210 | [-0.329, -0.082] | 3.44 |
| compression_expansion:LONG | 255 | 67 | -0.233 | 62 | 35% | -0.200 | [-0.477, +0.107] | 0.75 |
| compression_expansion:SHORT | 172 | 37 | -0.338 | 34 | 47% | +0.010 | [-0.409, +0.435] | 0.61 |
| flag_pennant:LONG | 1499 | 486 | -0.155 | 464 | 39% | -0.096 | [-0.214, +0.034] | 4.99 |
| flag_pennant:SHORT | 1884 | 610 | -0.120 | 533 | 42% | -0.120 | [-0.215, -0.026] | 6.16 |
| double_top_bottom:LONG | 287 | 125 | +0.050 | 81 | 54% | -0.019 | [-0.220, +0.192] | 0.82 |
| double_top_bottom:SHORT | 197 | 66 | -0.145 | 66 | 53% | -0.041 | [-0.266, +0.193] | 0.69 |
| head_shoulders:LONG | 291 | 110 | -0.103 | 81 | 41% | +0.005 | [-0.288, +0.335] | 0.92 |
| head_shoulders:SHORT | 225 | 79 | -0.024 | 42 | 52% | +0.138 | [-0.250, +0.541] | 0.65 |
| fvg_retest:LONG | 10227 | 1697 | -0.118 | 1305 | 31% | -0.126 | [-0.217, -0.031] | 21.05 |
| fvg_retest:SHORT | 10046 | 1608 | -0.078 | 1255 | 32% | -0.092 | [-0.183, -0.002] | 22.52 |
| supply_demand:LONG | 3904 | 163 | -0.072 | 135 | 23% | -0.083 | [-0.360, +0.229] | 1.86 |
| supply_demand:SHORT | 3319 | 96 | -0.094 | 66 | 26% | -0.131 | [-0.491, +0.262] | 1.16 |
| harmonic_bat:LONG | 33 | 3 | +0.119 | 10 | 20% | -0.416 | [-1.002, +0.528] | 0.14 |
| harmonic_bat:SHORT | 27 | 6 | -0.127 | 5 | 20% | -0.687 | – | 0.11 |
| harmonic_abcd:LONG | 1006 | 259 | -0.091 | 214 | 40% | -0.093 | [-0.283, +0.088] | 3.43 |
| harmonic_abcd:SHORT | 698 | 178 | -0.153 | 109 | 39% | -0.178 | [-0.372, +0.025] | 2.19 |
| harmonic_gartley:LONG | 70 | 19 | +0.224 | 9 | 33% | -0.458 | – | 0.25 |
| harmonic_gartley:SHORT | 50 | 10 | -0.558 | 12 | 25% | -0.517 | [-1.003, +0.048] | 0.16 |
| harmonic_butterfly_crab:LONG | 74 | 13 | +0.162 | 13 | 15% | -0.657 | [-1.000, -0.168] | 0.20 |
| harmonic_butterfly_crab:SHORT | 36 | 6 | -0.137 | 2 | 0% | -1.000 | – | 0.09 |
| liquidation_flush:LONG | 1356 | 232 | -0.145 | 167 | 30% | -0.300 | [-0.475, -0.106] | 3.61 |
| liquidation_flush:SHORT | 682 | 102 | -0.176 | 65 | 26% | -0.401 | [-0.657, -0.088] | 1.33 |
| htf_pullback:LONG | 139 | 67 | -0.348 | 31 | 42% | -0.048 | [-0.421, +0.324] | 0.34 |
| htf_pullback:SHORT | 79 | 26 | -0.131 | 28 | 50% | -0.028 | [-0.362, +0.407] | 0.34 |

## Rejime göre (filtresiz; dolum / ort. R)

| Strateji:yön | STRONG_UPTREND geliştirme | STRONG_UPTREND saklı | WEAK_UPTREND geliştirme | WEAK_UPTREND saklı | RANGE geliştirme | RANGE saklı | WEAK_DOWNTREND geliştirme | WEAK_DOWNTREND saklı | STRONG_DOWNTREND geliştirme | STRONG_DOWNTREND saklı |
|---|---|---|---|---|---|---|---|---|---|---|
| sweep_reclaim:LONG | 839 / -0.12 | 700 / -0.20 | 1906 / -0.21 | 1374 / -0.23 | 3117 / -0.19 | 2404 / -0.19 | 1241 / -0.28 | 946 / -0.24 | 1085 / -0.19 | 1024 / -0.26 |
| sweep_reclaim:SHORT | 1204 / -0.26 | 1009 / -0.27 | 1831 / -0.18 | 1326 / -0.18 | 2438 / -0.13 | 1753 / -0.12 | 870 / -0.11 | 695 / -0.15 | 609 / -0.13 | 586 / -0.11 |
| failed_break:LONG | 115 / -0.20 | 97 / -0.05 | 292 / -0.16 | 235 / -0.24 | 578 / -0.13 | 447 / -0.08 | 298 / -0.10 | 252 / -0.26 | 224 / -0.07 | 218 / -0.16 |
| failed_break:SHORT | 294 / -0.17 | 222 / -0.17 | 385 / -0.09 | 259 / -0.06 | 522 / -0.03 | 414 / -0.04 | 177 / -0.06 | 184 / -0.17 | 120 / -0.02 | 107 / +0.16 |
| breakout_retest:LONG | 78 / -0.12 | 68 / -0.07 | 115 / -0.22 | 74 / -0.27 | 164 / -0.18 | 126 / -0.14 | 94 / -0.16 | 80 / -0.21 | 73 / -0.09 | 47 / -0.00 |
| breakout_retest:SHORT | 48 / -0.05 | 34 / -0.31 | 81 / -0.18 | 59 / -0.16 | 138 / -0.21 | 109 / -0.39 | 62 / -0.18 | 72 / +0.06 | 57 / -0.12 | 58 / -0.19 |
| compression_expansion:LONG | 3 / +0.04 | 7 / -0.35 | 11 / +0.24 | 11 / -0.47 | 30 / -0.44 | 22 / +0.01 | 8 / -0.09 | 10 / -0.32 | 15 / -0.28 | 12 / -0.14 |
| compression_expansion:SHORT | 2 / -1.00 | 8 / -0.00 | 11 / +0.18 | 8 / +0.44 | 17 / -0.49 | 7 / -0.59 | 4 / -0.27 | 5 / -0.04 | 3 / -1.00 | 6 / +0.20 |
| flag_pennant:LONG | 55 / -0.17 | 59 / +0.06 | 98 / +0.08 | 92 / -0.22 | 173 / -0.20 | 161 / -0.07 | 87 / -0.14 | 73 / -0.13 | 74 / -0.39 | 80 / -0.10 |
| flag_pennant:SHORT | 78 / -0.09 | 64 / -0.11 | 136 / -0.17 | 131 / +0.02 | 232 / -0.15 | 182 / -0.13 | 97 / -0.12 | 81 / -0.35 | 74 / -0.02 | 83 / -0.12 |
| double_top_bottom:LONG | 19 / -0.13 | 12 / +0.29 | 30 / +0.07 | 9 / -0.05 | 48 / +0.12 | 32 / +0.00 | 16 / +0.12 | 5 / -0.71 | 13 / -0.02 | 23 / -0.05 |
| double_top_bottom:SHORT | 9 / -0.27 | 17 / +0.12 | 15 / -0.31 | 11 / -0.06 | 24 / -0.17 | 19 / -0.22 | 10 / +0.13 | 10 / -0.07 | 8 / +0.03 | 9 / +0.09 |
| head_shoulders:LONG | 19 / -0.23 | 7 / -0.07 | 20 / +0.16 | 21 / +0.11 | 40 / -0.37 | 27 / -0.09 | 19 / +0.26 | 10 / -0.44 | 12 / -0.04 | 16 / +0.34 |
| head_shoulders:SHORT | 15 / -0.07 | 7 / +0.15 | 26 / +0.19 | 11 / +0.63 | 18 / -0.04 | 11 / +0.16 | 6 / +0.12 | 5 / -0.71 | 15 / -0.46 | 8 / -0.05 |
| fvg_retest:LONG | 191 / -0.04 | 160 / -0.08 | 334 / -0.08 | 221 / -0.05 | 601 / -0.16 | 489 / -0.21 | 295 / -0.18 | 203 / +0.02 | 302 / -0.11 | 241 / -0.18 |
| fvg_retest:SHORT | 292 / +0.07 | 225 / -0.12 | 380 / -0.11 | 283 / +0.01 | 588 / -0.12 | 446 / -0.12 | 193 / -0.15 | 165 / -0.10 | 180 / -0.08 | 148 / -0.15 |
| supply_demand:LONG | 6 / -1.00 | 5 / +0.66 | 22 / -0.78 | 12 / +0.76 | 68 / -0.13 | 50 / -0.22 | 27 / -0.10 | 21 / -0.15 | 41 / +0.53 | 49 / -0.00 |
| supply_demand:SHORT | 21 / -0.07 | 11 / -1.01 | 25 / -0.03 | 17 / +0.41 | 27 / -0.26 | 24 / +0.07 | 11 / +0.66 | 9 / -0.45 | 12 / -0.58 | 5 / -0.42 |
| harmonic_bat:LONG | 0 / – | 0 / – | 0 / – | 2 / -1.00 | 2 / +0.68 | 2 / -1.00 | 0 / – | 3 / +0.19 | 1 / -1.00 | 3 / -0.24 |
| harmonic_bat:SHORT | 0 / – | 2 / -1.00 | 1 / -1.00 | 1 / -1.00 | 2 / -0.29 | 1 / -1.00 | 2 / +0.91 | 1 / +0.57 | 1 / -1.00 | 0 / – |
| harmonic_abcd:LONG | 21 / +0.40 | 19 / +0.08 | 42 / -0.52 | 47 / -0.05 | 107 / +0.08 | 80 / -0.19 | 44 / -0.20 | 30 / +0.21 | 45 / -0.22 | 38 / -0.28 |
| harmonic_abcd:SHORT | 25 / -0.01 | 22 / -0.40 | 49 / -0.04 | 31 / +0.17 | 69 / -0.46 | 34 / -0.31 | 27 / +0.11 | 13 / -0.10 | 8 / +0.50 | 9 / -0.43 |
| harmonic_gartley:LONG | 2 / -0.18 | 4 / -0.18 | 5 / +0.78 | 1 / -1.00 | 4 / -0.32 | 3 / -0.46 | 2 / +1.76 | 0 / – | 6 / -0.25 | 1 / -1.00 |
| harmonic_gartley:SHORT | 1 / -1.00 | 4 / -0.32 | 3 / -1.00 | 2 / -1.00 | 3 / -0.24 | 4 / -0.62 | 2 / -1.00 | 2 / -0.20 | 1 / +1.12 | 0 / – |
| harmonic_butterfly_crab:LONG | 2 / -0.16 | 2 / -1.00 | 3 / +1.41 | 0 / – | 5 / -0.34 | 6 / -1.00 | 0 / – | 4 / +0.11 | 3 / -0.02 | 1 / -0.98 |
| harmonic_butterfly_crab:SHORT | 1 / -1.00 | 1 / -1.00 | 1 / -1.00 | 1 / -1.00 | 2 / +0.20 | 0 / – | 1 / -1.00 | 0 / – | 1 / +1.77 | 0 / – |
| liquidation_flush:LONG | 61 / -0.19 | 36 / -0.22 | 65 / +0.01 | 43 / -0.16 | 74 / -0.14 | 62 / -0.41 | 21 / -0.55 | 11 / -0.49 | 12 / +0.04 | 15 / -0.28 |
| liquidation_flush:SHORT | 23 / -0.29 | 18 / -0.87 | 21 / -0.19 | 9 / -0.82 | 31 / -0.30 | 18 / +0.06 | 17 / -0.04 | 10 / -0.29 | 11 / +0.15 | 10 / -0.12 |
| htf_pullback:LONG | 29 / -0.55 | 11 / +0.30 | 39 / -0.15 | 20 / -0.24 | 0 / – | 0 / – | 0 / – | 0 / – | 0 / – | 0 / – |
| htf_pullback:SHORT | 0 / – | 0 / – | 0 / – | 0 / – | 0 / – | 0 / – | 15 / -0.01 | 18 / +0.03 | 11 / -0.29 | 10 / -0.12 |

## Birleşik sistem (saklı dönem, canlı motorun portföy kurallarıyla)

Kurallar: sembol başına tek aday/sinyal, aynı barda en yüksek skor önce, stop sonrası 30 dk bekleme, yayın anında en fazla 6 aktif sinyal ve yön başına 4.

| Küme | Sinyal | Sinyal/gün | Dolum oranı | Dolum | Kazanma | Ort. R | %95 GA | Toplam R | Maks. DD (R) |
|---|---|---|---|---|---|---|---|---|---|
| Onaylananlar | 0 | 0.0 | – | 0 | – | – | – | +0.0 | 0.0 |
| Filtresiz (her strateji) | 14671 | 120.3 | 65% | 9561 | 27% | -0.189 | [-0.219, -0.160] | -1810.4 | 1822.9 |

Hedeflenen 25–40 sinyal/gün bir kota değildir: sistem yalnızca kanıtı olan kurulumları gönderir. Onaylı kümede gerçekleşen: **0.0 sinyal/gün**.

## Planlayıcının reddettiği kurulumlar (tüm dönem)

| Dedektör | kabul | stop geçersiz | stop çok geniş | maliyet yüksek | hedef yok | TP1 yetersiz |
|---|---|---|---|---|---|---|
| sweep_reclaim | 62042 | 0 | 39 | 105919 | 0 | 8011 |
| failed_break | 8485 | 0 | 1 | 7186 | 0 | 3952 |
| breakout_retest | 2883 | 0 | 18 | 2179 | 0 | 20778 |
| compression_expansion | 427 | 0 | 6 | 491 | 0 | 1115 |
| flag_pennant | 3383 | 0 | 41 | 5076 | 0 | 11478 |
| double_top_bottom | 484 | 0 | 557 | 3029 | 0 | 12969 |
| fvg_retest | 20273 | 0 | 97 | 26663 | 0 | 14898 |
| supply_demand | 7223 | 0 | 55 | 11166 | 0 | 3739 |
| harmonic_abcd | 1704 | 0 | 7 | 2703 | 0 | 3164 |
| harmonic_gartley | 120 | 0 | 0 | 223 | 0 | 221 |
| liquidation_flush | 2038 | 0 | 3 | 2726 | 0 | 5630 |
| htf_pullback | 218 | 0 | 2132 | 165 | 9 | 3433 |
| head_shoulders | 516 | 0 | 40 | 807 | 0 | 2722 |
| harmonic_bat | 60 | 0 | 0 | 80 | 0 | 86 |
| harmonic_butterfly_crab | 110 | 0 | 0 | 74 | 0 | 47 |

## Veri kalitesi

- İş sayısı 672; açık pozisyon (OI) verisi olan: 672, bookDepth olan: 672, funding olan: 672.
- 1m bar: 18,907,200; eksik 1m bar (boşluk): 0. Eksik barlar doldurulmaz; eksik bar içeren 5m/15m/1h barları 'tamamlanmamış' sayılır ve dedektörler bu barlarda sinyal üretmez.
- Arşivde olmayan veriler: 2026 bookTicker (spread geçmişi) ve likidasyon akışı. Spread sabit varsayımdır; likidasyon temelli kurulum açık pozisyon düşüşü + fiyat hareketiyle ölçülür, gerçek likidasyon verisi kullanılmaz.
- bookDepth 30 sn'lik ±%0.2 / ±%1 kümülatif derinliktir (gerçek L2 değil). Duvar/spoofing tespiti geçmişte ölçülemez; yalnızca canlıda bilgi olarak gösterilir ve skora girmez.


# Seviyeden giriş: sonuç raporu

Kurallar: `preregistration.md` (commit a78ff5f, hiçbir sonuçtan önce). Kod: `tools/levels/levels.py`.
Geliştirme sonuçları ve seçim: `dev/` (commit 0669ce2, 2024 verisi görülmeden önce).

## Soru

Kullanıcının gözlemi: short sinyalinden sonra fiyat çoğu zaman önce yukarı gidiyor. Bu yüzden piyasa fiyatından girmek
yerine direnç veya likidite seviyesinde limit emirle beklemek, gerçekçi hedeflerle birlikte daha iyi sonuç verebilir.

Aynı canlı sinyaller (günde ~34) kullanıldı. Yalnızca giriş ve çıkış değişti.

## 1. Gözlem doğru: fiyat önce sinyalin aleyhine gidiyor

Piyasa girişinden sonra fiyatın sinyalin aleyhine en fazla ne kadar gittiği (işlem süresince, ATR cinsinden):

| Dönem | Medyan | ≥ 0.5 ATR aleyhe | ≥ 1 ATR aleyhe | ≥ 2 ATR aleyhe |
|---|---|---|---|---|
| dev 2026-03→08 | 1.56 | %81 | %65 | %41 |
| H1 2025-07→12 | 1.64 | %83 | %67 | %42 |
| H2 2026-09→11 | 1.65 | %81 | %66 | %43 |
| H0 2025-01→06 | 1.72 | %83 | %68 | %44 |

Sinyallerin üçte ikisinde fiyat önce en az 1 ATR ters yöne gidiyor. Kullanıcının gördüğü şey ölçümle doğrulanıyor.

## 2. Ama seviyede beklemek sonucu iyileştirmiyor

İşlem başına ortalama net R (maliyetler, funding ve kayma dahil):

| Varyant | dev | H1 | H2 | H0 | sinyal/gün | dolan/gün |
|---|---|---|---|---|---|---|
| M: piyasa, hedef 1.5× (canlı varsayılan) | +0.015 | −0.017 | −0.032 | −0.040 | 34 | 34 |
| M05: piyasa, hedef 0.5× (kullanıcının ayarı) | −0.001 | −0.014 | −0.017 | −0.032 | 43 | 43 |
| A1: limit 1 ATR ileride | +0.016 | −0.014 | −0.023 | −0.061 | 33 | 20 |
| A1_05 | −0.000 | −0.006 | −0.028 | −0.046 | 38 | 23 |
| L1: limit en yakın salınım seviyesinde | +0.024 | −0.026 | −0.012 | −0.057 | 29 | 19 |
| L1_05 | −0.011 | −0.022 | −0.014 | −0.038 | 33 | 22 |
| L2: limit 24 saatlik tepe/dipte (likidite) | −0.071 | −0.051 | −0.101 | −0.193 | 5 | 3 |
| L2_05 | −0.047 | −0.056 | −0.047 | −0.093 | 6 | 4 |
| L1s: salınım seviyesi, dar stop, hedef sinyal fiyatı | −0.063 | −0.084 | −0.099 | −0.098 | 48 | 32 |
| L2s: 24 saatlik seviye, dar stop, hedef sinyal fiyatı | −0.132 | −0.053 | −0.094 | −0.240 | 7 | 5 |

Seçim kuralı: dört dönemin her birinde hem M'yi hem M05'i geçmek. Hiçbir varyant geçemedi. En iyisi L1, dört dönemin
yalnızca ikisinde geçti. **Seçim: yok.**

Öne çıkanlar:

- **24 saatlik tepe/dip (likidite seviyesi) en kötüsü.** Bu seviyelerde stop oranı %47–58. Likidite seviyesi çoğu
  zaman süpürülüyor ve dar stop orada tutunamıyor.
- **Dar stoplu yapısal kurgular (L1s, L2s) her dönemde açıkça negatif:** −0.05 ile −0.24R arası. Kazanma oranı %60
  olsa bile ortalama negatif.

## 3. Neden: ters seçim

Limit emir, en çok fiyat sinyalin aleyhine gittiğinde doluyor. Aynı sinyallerde piyasa girişinin sonucu, seviye
emrinin dolup dolmamasına göre ayrıldığında:

| Dönem | L1 doldu: piyasa girişi R | L1 dolmadı: piyasa girişi R | L1 dolma oranı |
|---|---|---|---|
| dev | −0.21 | +0.45 | %63 |
| H1 | −0.26 | +0.42 | %67 |
| H2 | −0.25 | +0.41 | %66 |
| H0 | −0.27 | +0.38 | %66 |

Yorum:

- Dolmayan emirler, fiyatın hemen doğru yöne gittiği en iyi işlemler. Seviyede bekleyen bu işlemleri kaçırıyor.
- Dolan emirler zayıf sinyaller. Daha iyi fiyat (yaklaşık 1 ATR, 3 ATR'lik stopta ~0.3R) bu kaybı ancak dengeliyor,
  geçemiyor.
- Ters gidişin kendisi bilgi taşıyor: fiyat sinyalin aleyhine gidiyorsa sinyal büyük olasılıkla yanlış.

## 4. Son test: 2024-07 → 2024-12 (hiç kullanılmamış dönem, bir kez)

Seçim olmadığı için karar kuralı yalnızca canlı modeli (M, M05) ölçtü. Bu, canlı modelin **ikinci bağımsız testi**.

| | sinyal/gün | işlem | kazanma | ort. R | %95 GA |
|---|---|---|---|---|---|
| M: canlı varsayılan (hedef 1.5×) | 48.8 | 8978 | %45.5 | **−0.059** | [−0.085, −0.033] |
| M05: kullanıcının ayarı (hedef 0.5×) | 58.6 | 10777 | %61.5 | **−0.049** | [−0.065, −0.033] |

Diğer varyantlar (yalnızca açıklayıcı, karar vermez):

| Varyant | ort. R | %95 GA |
|---|---|---|
| A1 | −0.046 | [−0.078, −0.015] |
| A1_05 | −0.038 | [−0.061, −0.015] |
| L1 | −0.049 | [−0.081, −0.017] |
| L1_05 | −0.036 | [−0.059, −0.013] |
| L2 | −0.114 | [−0.201, −0.015] |
| L2_05 | −0.095 | [−0.152, −0.034] |
| L1s | −0.106 | [−0.126, −0.087] |
| L2s | −0.240 | [−0.308, −0.171] |

Notlar:

- Bu dönemde L1_05 ve A1_05, piyasa girişinden daha az negatif. Ama H0 ve H1'de bu sıralama tutmadı, bu yüzden kural
  onları seçmedi. Hepsinin güven aralığı tamamen sıfırın altında.
- Fiyatın aleyhe gidişi bu dönemde daha da büyük: medyan 1.87 ATR. Sinyallerin %71'inde fiyat önce en az 1 ATR ters
  yöne gitti.
- Ters seçim aynı: L1 dolduğunda piyasa girişi −0.28R, dolmadığında +0.40R.

## 5. Sonuç

- **Seviyeden giriş benimsenmedi.** Canlı kod girişte değişmedi.
- Kullanıcının gözlemi doğru: fiyat çoğu sinyalde önce ters yöne gidiyor. Ama bu, girişin kötü yerde olmasından çok
  sinyalin kendisinin zayıf olduğunu gösteriyor. Ters giden sinyaller büyük ölçüde kaybeden sinyaller.
- Canlı akış modeli artık üç farklı dönemde, hepsi eğitim dışında, maliyet sonrası negatif:

  | Dönem | ort. R | %95 GA |
  |---|---|---|
  | saklı test 2025-07→12 + 2026-09→11 | −0.022 | [−0.044, −0.001] |
  | bağımsız 2025-01→06 | −0.040 | [−0.068, −0.009] |
  | bağımsız 2024-07→12 | −0.059 | [−0.085, −0.033] |

- Giriş tekniği, kenarı olmayan bir sinyali kârlı yapamaz. **Kâr kanıtı yok.**
- Canlı mesajlar ve günlük rapor artık 2024 sonucunu da gösteriyor (`FLOW_EVIDENCE`, testlerle).

Dosyalar: `dev/` (geliştirme), `final/` (son test: `final.json`, `results_y24.json`, `describe_y24.json`).

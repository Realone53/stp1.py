# Akış motoru: saklı dönem sonucu

Ön kayıt: [`preregistration.md`](preregistration.md), commit `906150d`. Model ve kurallar saklı dönem görülmeden sabitlendi.
Sayısal çıktılar:
- `results.json`: ön kayıtlı çalıştırma, kaydedildiği haliyle (hatalı panellerle, aşağıya bakın).
- `results_fixed.json`: aynı model ve kurallar, hatası düzeltilmiş panellerle. Oran 120 ve 160, net ve maliyetsiz (brüt).

## Karar: pozitif kanıt yok

Düzeltmeden önce de sonra da kabul kuralının üç şartı tutmuyor. Canlıda kullanılan oran (160) için düzeltilmiş sonuç:

| Dönem | İşlem | Sinyal/gün | Kazanma | Ort. R | %95 GA (gün kümeli) | Ort. bp (eşit tutar) |
|---|---|---|---|---|---|---|
| H1: 2025-07 → 2025-12 | 6,318 | 34.3 | %47.7 | −0.017 | [−0.045, +0.009] | −2.7 |
| H2: 2026-09 → 2026-11 | 3,071 | 33.7 | %47.5 | −0.032 | [−0.067, +0.003] | −11.3 |
| **Birleşik** | **9,389** | **34.1** | **%47.6** | **−0.022** | **[−0.044, −0.001]** | |

**Kabul kuralı** (aynı kural, iki çalıştırma):

| Şart | Ön kayıtlı (oran 120, hatalı panel) | Düzeltilmiş, oran 120 | Düzeltilmiş, oran 160 |
|---|---|---|---|
| Birleşik ortalama > 0 | ✗ −0.028 | ✗ −0.032 | ✗ −0.022 |
| GA alt sınırı > 0 | ✗ −0.050 | ✗ −0.057 | ✗ −0.044 |
| İki dönemin her biri > 0 | ✗ −0.023 / −0.038 | ✗ −0.030 / −0.038 | ✗ −0.017 / −0.032 |
| ≥ 1000 işlem | ✓ 7,255 | ✓ 7,247 | ✓ 9,389 |
| ≥ 25 sinyal/gün | ✓ 26.4 | ✓ 26.4 | ✓ 34.1 |

**Aylık R** (düzeltilmiş, oran 160)

| Ay | 2025-07 | 2025-08 | 2025-09 | 2025-10 | 2025-11 | 2025-12 | 2026-09 | 2026-10 | 2026-11 |
|---|---|---|---|---|---|---|---|---|---|
| İşlem | 1,159 | 1,124 | 1,071 | 1,081 | 1,013 | 870 | 910 | 1,142 | 1,019 |
| Ort. R | −0.047 | −0.037 | +0.007 | −0.023 | −0.017 | +0.023 | +0.006 | −0.040 | −0.059 |

9 ayın 3'ü artıda. Son iki ay (2026-10, 2026-11) en kötüler.

**Çıkışlar** (düzeltilmiş, oran 160)
- H1: %31 stop, %16 hedef, %53 süre doldu. H2: %34 stop, %15 hedef, %50 süre doldu.
- İşlemlerin yaklaşık dörtte biri long.
- Long/short sonucu dönemden döneme ters dönüyor: H1'de long +0.017, short −0.028; H2'de long −0.066, short −0.020.
  Tutarlı bir yön avantajı yok.

## Bulunan hata ve düzeltme (saklı dönem görüldükten sonra)

Canlı kodun testlerini yazarken, sentetik veride sayısal taşma uyarısı çıktı. İzi araştırma paneline gitti:

- `log(0) = −∞` değeri, kayan ortalamaların kümülatif toplamına giriyordu. `nan_to_num` bunu −1.8e308'e çeviriyordu.
  O noktadan sonraki **bütün** pencereler bozuluyordu.
- Tetikleyenler:
  - En az 15 dakikalık işlem verisi boşluğu (`volz3`). Arşivde 2025-08-29 06:30'da bütün coinlerde böyle bir boşluk var.
  - Açık pozisyon (OI) değerinin 0 gelmesi (`doiz3`, `doiz12`).
- Etkilenen satırlar:

  | Panel | `volz3` | `doiz3`/`doiz12` |
  |---|---|---|
  | Dev (modelin eğitildiği) | ~%0 | %0.08 |
  | H1 saklı dönem | %39 | %49 |
  | H2 saklı dönem | %0 | %33 |

Yapılanlar:
- `panel.py` ve canlı `stp5m.py`: sıfır veya negatif değerin logaritması artık "eksik" sayılıyor. Kayan toplamlar
  sonsuz değerleri 0 sayıyor.
- Saklı dönem panelleri yeniden kuruldu. Model, kurallar ve maliyetler değişmedi; yalnızca özellikler doğru hesaplandı.
- Dev paneli neredeyse aynı kaldığı için model yeniden eğitilmedi.
- `tests/test_stp5m_flow.py`, eski kodun bu durumda bozulduğunu ve yeni kodun bozulmadığını kontrol ediyor.

Bu düzeltme saklı dönem görüldükten sonra yapıldı. Bu yüzden ön kayıtlı sonuç silinmedi, düzeltilmiş sonuç onun
yanında veriliyor. Karar değişmedi.

## Sonuç nereden geliyor?

Aynı işlemler komisyon, kayma ve spread sıfır alınarak tekrar simüle edildi (`results_fixed.json`, `*_gross`):

| Oran | Brüt ort. R | %95 GA | Brüt kazanma | H1 | H2 |
|---|---|---|---|---|---|
| 120 | +0.012 | [−0.014, +0.037] | %49.2 | +0.015 | +0.004 |
| 160 | +0.025 | [+0.002, +0.047] | %49.8 | +0.030 | +0.014 |

- Modelin yön bilgisi gerçek ama çok küçük. Oran 160'ta maliyetsiz GA sıfırın üstünde kalıyor; bu, akış verisinde
  bir şey olduğunu gösteriyor.
- Maliyet işlem başına yaklaşık 0.047R: taker giriş, stop ve süre çıkışında taker, 1 bp yarım spread, 2–3 bp kayma.
  Maliyet, brüt avantajın yaklaşık 2 katı. Bu yüzden net sonuç eksi.
- Literatürle uyumlu. Binance verisiyle yapılan 15m çalışmada (arXiv 2608.21888) brüt kenar ≈ 1.3 bp, maliyet 5 bp+.
- Maliyetsiz sonuç işlem yapılabilir bir sonuç değildir. Gerçek hesapta bu maliyetler ödenir.

## Ne öğrenildi

1. **Arşiv `metrics` zamanlaması.** Global hesap L/S satırı, damgasından 5–9 dakika sonraki fiyat hareketini taşıyor
   (`leak1m.py`).
   - Gecikmesiz kullanıldığında dev'de "+78 bp/işlem" gibi sahte bir kenar üretti.
   - Bütün metrics satırları damga + 15 dakikada biliniyor sayıldı. Canlı motor da aynısını yapar.
2. **Seçim yöntemi.** Geçmişe bakarak günün en iyi 35 adayını seçmek dev'de +0.05…+0.075R gösterdi. Bu sonuç, çöken
   birkaç küçük coinde üst üste açılan pozisyonlardan geliyordu. Nedensel eşik ve coin başına tek açık sinyal ile
   −0.01R'ye indi.
3. **Eksik veri.** Tek bir `log(0)` aylarca veriyi bozabiliyor. Her yeni özellik için boşluk ve sıfır testi gerekli.
4. **Eski sistemle karşılaştırma.** Akış motoru, eski 18 dedektörlü sistemden belirgin şekilde daha az kötü:
   - eski sistem filtresiz −0.175R, kalite kapısıyla −0.199R;
   - akış motoru −0.022R.
   Ama hâlâ sıfırın altında. Günde 34 sinyal × −0.022R ≈ günde −0.75R. Yani işlem başı %1 riskle günde yaklaşık
   %−0.75 beklenir.

## Stoptan sonra aynı coine yeniden giriş (2026-12-08, canlı gözlemden sonra)

İlk canlı gecede, 01:20–03:55 UTC arasında birkaç küçük coin sert yükseldi: STRK ~%14, POWER 35 dakikada ~%25,
EVAA ~%8, BLESS ~%8, CKB ~%5. Model bu coinlerde üst üste SHORT verdi ve her stoptan hemen sonra aynı coine yeniden
girdi (STRK 5, CKB 4, POWER 3, EVAA 3 kez). Bu sürede kapanan 11 işlem toplam −7.7R oldu; öncesindeki 14 işlem
+3.5R idi. Logda hata veya veri sorunu yok; girişler mesajdaki fiyatlarla aynı.

Soru: stoptan sonra o coini bir süre beklemek sonucu düzeltir mi? `cooldown.py`, önce dev döneminde, sonra saklı
dönemde (daha önce görülmüş; yalnızca kontrol). Ücret, kayma ve funding dahil:

| Kural | Dev 2026-03..08 | H1 2025-07..12 | H2 2026-09..11 | Sinyal/gün (H1) |
|---|---|---|---|---|
| Canlı kural (yalnızca açık sinyal varken bekle) | −0.010 | −0.017 | −0.032 | 34.4 |
| Stoptan sonra 1 saat aynı yön yok | −0.012 | −0.029 | −0.026 | 28.6 |
| 2 saat | −0.009 | −0.030 | −0.027 | 27.0 |
| 4 saat | −0.008 | −0.028 | −0.025 | 24.7 |
| 8 saat | +0.002 | −0.025 | −0.033 | 22.6 |
| 24 saat | −0.006 | −0.017 | −0.031 | 18.1 |
| Coin başına günde en çok 2 | +0.002 | −0.007 | −0.040 | 15.9 |

- Hiçbir kural iki saklı dönemde birden iyileşme vermiyor. Farklar güven aralıklarının (±0.03R) çok içinde.
- Bekleme, sinyal sayısını 30'un altına indiriyor.
- Karar: canlı kural değiştirilmedi.
- Bu tür kayıp kümeleri saklı testte de var. 3 saatlik bir dilimde −5R veya daha kötüsü yaklaşık 2.6 günde bir,
  −8R veya daha kötüsü yaklaşık 10 günde bir görüldü.

## Daha yakın hedef, piyasa önü hedef (2026-12-08, canlı gözlemden sonra)

Gözlem: hedefler uzak; işlemlerin yaklaşık yarısı 2 saat dolunca kapanıyor, bir kısmı kârda. Soru: hedefi yaklaştırmak
veya 24 saatlik VWAP'ın önüne koymak sonucu iyileştirir mi? `exits.py`. Sinyaller aynı, yalnızca çıkış değişiyor;
coin başına tek açık sinyal kuralı her çıkışın kendi kapanış zamanıyla uygulanır. Ücret, kayma ve funding dahil.

Karar kuralı, çalıştırmadan önce yazıldı: bir çıkış ancak dev, H1 ve H2'nin üçünde de canlı çıkıştan iyiyse önerilir.

Ortalama net R; kazanan oranı, çıkış payları ve sinyal/gün H1 içindir:

| Çıkış | Dev | H1 | H2 | Kazanan | Hedef/stop/süre (H1) | Sinyal/gün |
|---|---|---|---|---|---|---|
| Canlı: stop 3 ATR, hedef 1.5× stop, 2 saat | −0.010 | −0.017 | −0.032 | %48 | %16 / %31 / %53 | 34.4 |
| Hedef 1.0× | −0.009 | −0.018 | −0.023 | %51 | %31 / %30 / %39 | 36.2 |
| Hedef 0.75× | −0.014 | −0.014 | −0.020 | %55 | %44 / %28 / %28 | 38.3 |
| Hedef 0.5× | −0.017 | −0.014 | −0.017 | %64 | %59 / %24 / %16 | 42.9 |
| Hedef 0.33× | −0.013 | −0.022 | −0.021 | %72 | %71 / %20 / %9 | 49.9 |
| Hedef 0.25× | −0.011 | −0.022 | −0.025 | %77 | %77 / %16 / %6 | 56.1 |
| Stop 2 ATR, hedef 1.0× | −0.030 | −0.025 | −0.031 | %51 | %45 / %41 / %14 | 45.4 |
| Stop 2 ATR, hedef 0.5× | −0.027 | −0.030 | −0.037 | %67 | %66 / %30 / %4 | 57.4 |
| Hedef 0.5×, 1 saat | −0.022 | −0.020 | −0.024 | %58 | %48 / %17 / %35 | 48.2 |
| VWAP'ın 0.1 ATR önü (0.2–1.5× stop arası, değilse 0.5×) | −0.016 | −0.015 | −0.017 | %63 | %57 / %25 / %18 | 42.4 |

Aynı işlemler, yalnızca çıkış farklı (canlı çıkışın işlemleri; seçim gürültüsü yok), çıkış eksi canlı, gün kümeli
%95 aralık:

| Çıkış | Dev | H1 | H2 |
|---|---|---|---|
| Hedef 1.0× | −0.002 [−0.013, +0.009] | −0.002 [−0.012, +0.009] | +0.014 [+0.002, +0.028] |
| Hedef 0.75× | −0.003 [−0.016, +0.010] | +0.001 [−0.015, +0.017] | +0.020 [+0.000, +0.041] |
| Hedef 0.5× | −0.005 [−0.024, +0.012] | −0.002 [−0.024, +0.018] | +0.024 [+0.003, +0.044] |
| VWAP önü | −0.002 [−0.019, +0.015] | −0.001 [−0.022, +0.018] | +0.021 [−0.000, +0.042] |
| Stop 2 ATR, hedef 0.5× | −0.020 [−0.041, +0.000] | −0.020 [−0.045, +0.004] | −0.000 [−0.026, +0.027] |

- Hiçbir çıkış kararı geçmedi. Yakın hedefler dev ve H1'de canlı çıkışla aynı veya biraz kötü, yalnızca H2'de
  (2026-09..11) daha iyi. Karar: canlı çıkış değiştirilmedi.
- Yakın hedef kazanma oranını yükseltir (%48 → %64), ortalamayı değiştirmez. Saklı dönemde 0.5× hedefle: işlemlerin
  %7.8'i stop yerine hedefte kapanır (+1077R), %15.6'sı 1.5× yerine 0.5×'te kapanır (−1397R), %35.7'si süre dolmadan
  önce hedefte kapanır (+379R). Toplam fark işlem başına +0.006R; gürültü düzeyinde.
- Stopu 2 ATR'ye çekmek her dönemde kötü: daha çok stop, maliyet aynı.
- Yakın hedef coini daha erken serbest bırakır; sinyal sayısı günde 34'ten 43'e çıkar.

## Canlıdaki karşılığı

- `stp5m.py` akış motoru bu modelin aynısını kullanır: dev ile eğitilmiş `model_dev.json`, ham oran 160, ATR ≥ 40 bp,
  stop 3 ATR, hedef 1.5× stop, 2 saat. Özellik hesabı düzeltilmiş panel koduyla birebir aynıdır (testle kontrol edilir).
- Sinyaller Telegram'a **🧪 DENEYSEL · AKIŞ** başlığı ve bu sonuçla gider.
- Her sinyal canlıda takip edilir; kapanınca net R yazılır ve günlük raporda toplanır.
- Doğrulanamayan nokta: Binance bu araştırma ortamından API'ye erişimi engelliyor (HTTP 451). Canlı API'deki
  `/futures/data/*` zaman damgasının arşivdeki `create_time` ile aynı olduğu varsayıldı. Canlı yol yalnızca sahte
  borsayla uçtan uca test edildi.

## Yeniden üretme

```
cd <çalışma klasörü>
METRICS_DELAY_MIN=10 python <repo>/tools/flow_research/panel.py <repo>/reports/adaptive_research/y2025h2/universe.json 2025-07-01 2026-01-01 h1.npz
METRICS_DELAY_MIN=10 python <repo>/tools/flow_research/panel.py <repo>/reports/adaptive_research/y2026/universe.json 2026-09-01 2026-12-01 h2.npz
python <repo>/tools/flow_research/rerun_fixed.py <repo>/reports/flow_research/model_dev.json h1.npz h2.npz <repo>/reports/flow_research/results_fixed.json
python <repo>/tools/flow_research/exits.py dev <dev.npz klasörü>    # çıkış çalışması; sonuç results_exits.json
python <repo>/tools/flow_research/exits.py ho <h1.npz ve h2.npz klasörü>
```

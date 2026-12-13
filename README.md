# QSE — Binance USDT-M Futures 5m Quant Signal Engine

Binance USDT-M perpetual piyasasında **dinamik TOP-20** evreni sürekli tarayan, 5 dakikalık grafikte
LONG/SHORT işlem planları (giriş bölgesi, yapısal stop, likidite/yapı tabanlı hedefler, maliyet-sonrası
R/R ve beklenti) üreten ve yalnızca **işlem yapılabilir** sinyalleri Telegram'a gönderen çok katmanlı bir
analiz platformu.

> **Sistem emir göndermez.** Sinyal üretimi ile emir iletimi tamamen ayrıdır; bu depoda Binance'e emir
> gönderen bir execution modülü **yoktur** ve API anahtarı gerektirmez (yalnızca halka açık piyasa verisi).

> **Performans iddiası yoktur.** Başarı oranı, beklenti ve tüm metrikler yalnızca `backtest` komutu ile
> gerçek arşiv verisinden ölçülür ve `reports/` altında raporlanır. Bu depodaki ölçülmüş sonuçlar ve
> yorumları için bkz. [Performans ölçüm raporu](#performans-ölçüm-raporu).

> **Yeni: `stp5m.py`.** Sıfırdan yazılmış, bağımsız 5m motoru. Ön-kayıtlı geçmiş testte 30 strateji/yön
> çiftinin hiçbiri onay kuralını geçemedi. Sonra eklenen v2 konfluens motorları (15m likidite süpürme + reclaim
> + mikro BOS, 15m trend kırılım/retest + order flow, 15m Bat/AB=CD PRZ) da 2025-H2 saklı testinde 6 çiftin
> hiçbirinde onay alamadı: filtresiz 10.8 sinyal/gün, ortalama −0.110R. Varsayılan yayın politikası artık
> geçmiş sonuçlardan öğrenen bir kalite kapısıdır ve **sinyal gönderir**. Ama ileri testi zararda: 3.6 sinyal/gün,
> %26 kazanma, ort. −0.199R/işlem. Bu yüzden her mesaj "🧪 DENEYSEL" etiketi ve bu sayılarla gelir.
> Ayrıntı: [STP5M](#stp5m-stp5mpy-sıfırdan-yazılmış-5m-sinyal-motoru).

---

## İçindekiler

1. [STP5M: sıfırdan yazılmış 5m sinyal motoru (`stp5m.py`), v2 konfluens motorları ve ölçülen sonuçları](#stp5m-stp5mpy-sıfırdan-yazılmış-5m-sinyal-motoru)
2. [Mimari ve veri akışı](#mimari-ve-veri-akışı)
3. [Veri kaynakları: gerçek / yaklaşık / tahmini / harici](#veri-kaynakları)
4. [Modüller](#modüller)
5. [Karar motoru](#karar-motoru)
6. [Sinyal yaşam döngüsü](#sinyal-yaşam-döngüsü)
7. [Telegram mesajı](#telegram-mesajı)
8. [Kurulum ve çalıştırma](#kurulum-ve-çalıştırma)
9. [Backtest metodolojisi](#backtest-metodolojisi)
10. [Öğrenme, kalibrasyon, drift ve rollback](#öğrenme-kalibrasyon-drift-ve-rollback)
11. [Test sonuçları](#test-sonuçları)
12. [5m strateji spesifikasyonu: mimari ve eksikler](#5m-strateji-spesifikasyonu-mimari-ve-eksikler)
13. [Performans ölçüm raporu](#performans-ölçüm-raporu)
14. [Bilinen sınırlamalar](#bilinen-sınırlamalar)

---

## STP5M (`stp5m.py`): sıfırdan yazılmış 5m sinyal motoru

`stp5m.py`, `qse/` paketinden ve `stp1.py`'den **bağımsız** tek dosyalık yeni motordur. Eski kurallar kopyalanmadı. Her strateji ayrı bir dedektördür ve geçmişte tek başına, rejime ve yöne göre test edilir. Stratejiler otomatik olarak birleştirilmez. Geçmiş testi geçemeyen bir strateji/yön canlıda **Telegram'a işlem sinyali olarak gönderilmez**; yalnızca SQLite'a "gölge" (shadow) kayıt olarak yazılır ve canlı sonucu izlenir.

> **Emir yok.** Dosyada Binance'e emir gönderen, kaldıraç değiştiren veya hesap okuyan **hiçbir kod yoktur**. Testte bu kontrol edilir: `test_no_order_placing_code`. Yalnızca halka açık piyasa verisi kullanılır. API anahtarı gerekmez ve hiçbir isteğe eklenmez.

### En güncel: destek/direnç ve likidite seviyesinden giriş — benimsenmedi, kâr kanıtı yok (2026-12-08)

Kullanıcının isteği: girişler canlı sinyal anında piyasa fiyatından değil, önemli bölgelerden verilsin (short için
direnç veya üstteki likidite), hedefler de buna göre gerçekçi olsun. Aynı canlı sinyaller kullanıldı; yalnızca giriş
ve çıkış değişti. Kurallar sonuçlardan önce commit edildi. Son kontrol, hiç kullanılmamış 2024-07 → 2024-12 döneminde
bir kez yapıldı.

- Rapor: [`reports/levels_research/report.md`](reports/levels_research/report.md)
- Ön-kayıt: [`preregistration.md`](reports/levels_research/preregistration.md)
- Kod: `tools/levels/`

| İşlem başına net R | dev | H1 | H2 | H0 | **2024-H2** |
|---|---|---|---|---|---|
| Piyasa girişi, hedef 1.5× (canlı varsayılan) | +0.015 | −0.017 | −0.032 | −0.040 | **−0.059** |
| Piyasa girişi, hedef 0.5× | −0.001 | −0.014 | −0.017 | −0.032 | **−0.049** |
| Limit, en yakın salınım seviyesinde (hedef 1.5×) | +0.024 | −0.026 | −0.012 | −0.057 | −0.049 |
| Limit, en yakın salınım seviyesinde (hedef 0.5×) | −0.011 | −0.022 | −0.014 | −0.038 | −0.036 |
| Limit, 24 saatlik tepe/dip (likidite) | −0.071 | −0.051 | −0.101 | −0.193 | −0.114 |
| Seviye + dar stop, hedef sinyal fiyatı | −0.063 | −0.084 | −0.099 | −0.098 | −0.106 |

- **Gözlem doğru.** Piyasa girişinden sonra fiyat sinyallerin üçte ikisinde önce en az 1 ATR ters yöne gidiyor.
- **Ama seviyede beklemek iyileştirmiyor (ters seçim).** Limit emir en çok zayıf sinyallerde doluyor.
  - Seviye emri dolduğunda, aynı sinyalde piyasa girişi ortalama −0.21…−0.28R.
  - Dolmadığında +0.38…+0.45R. Fiyat hemen doğru yöne gittiği için en iyi işlemler kaçıyor.
- **Seçim yok.** Hiçbir varyant dört dönemin her birinde iki piyasa girişini de geçemedi. Canlı giriş değişmedi.
- **Canlı modelin ikinci bağımsız testi de negatif:** 2024-07→12'de −0.059R [−0.085, −0.033] (0.5× hedef: −0.049R).
  Mesajlar ve günlük rapor bu sonucu da gösterir.

### Önceki: formasyonlar + akış modeli birleşimi — kâr kanıtı yok, canlı sistem değişmedi (2026-12-08)

Kullanıcının isteği: etkili formasyonları akış (alıcı/satıcı, pozisyonlanma) modeliyle birleştirmek. Ön-kayıt
sonuçlardan önce yapıldı. Hiç kullanılmamış bir dönem (2025-01 → 2025-06, H0) son kontrol için ayrıldı.

- Rapor: [`reports/combo_research/report.md`](reports/combo_research/report.md)
- Ön-kayıt: [`preregistration.md`](reports/combo_research/preregistration.md)
- Kod: `tools/combo/`

| Varyant (işlem başına net R) | dev | H1 | H2 | **H0** |
|---|---|---|---|---|
| Akış modeli (ridge) | −0.024 | −0.033 | −0.044 | **−0.018** |
| Akış + formasyon özellikleri | −0.024 | −0.031 | −0.026 | **−0.026** |
| Karar ağaçları (numpy, telefonda çalışabilir) | −0.037 | −0.040 | −0.052 | **−0.051** |
| Akış + aynı yönde formasyon şartı | −0.043 | −0.046 | −0.031 | **−0.031** |
| Tüm formasyonlar (kendi giriş/stop/hedefleri) | −0.162 | −0.174 | −0.173 | **−0.176** |
| Akış verisiyle meta-etiketli formasyonlar | −0.089 | −0.096 | −0.106 | **−0.092** |
| **Canlı model, hiç değiştirilmeden** | – | – | – | **−0.040** [−0.068, −0.009] |

- **Seçim.** Seçim kuralını yalnızca "akış + formasyon özellikleri" geçti.
- **Kontrol.** H0'da bu varyant temelden kötü çıktı (P(daha iyi) = 0.15, eşik 0.90). Karar: değişiklik yok.
- **Formasyonlar.** Dört dönemin dördünde −0.16…−0.18R. Meta-etiketleme bu kaybı yarıya indiriyor, ama pozitife
  çevirmiyor.
- **Canlı modelin ilk bağımsız testi negatif.**
  - Varsayılan çıkış: −0.040R/işlem, günde ~−1.4R.
  - 0.5× hedef: −0.032R.
  - Telegram mesajı, rapor ve `report` komutu bu sonucu da gösterir.

### En güncel: AKIŞ motoru — alıcı/satıcı akışı ve pozisyonlanmadan günde ~34 sinyal (varsayılan yayıncı)

İstek: 5m grafikte günde 30–40 deterministik sinyal, alıcı/satıcı yoğunluğu ve likiditeye dayalı. Formasyon
dedektörleri bu sayıya ancak çok kötü sonuçla (−0.18R/işlem) ulaşabildiği için yeni bir motor kuruldu ve
saklı dönemde ölçüldü. Ön kayıt: [`preregistration.md`](reports/flow_research/preregistration.md) (commit `906150d`).
Rapor: [`report.md`](reports/flow_research/report.md).

**Araştırma.** GitHub ve makaleler tarandı: order-flow imbalance, CVD, taker delta, OI değişimi, büyük hesap
L/S oranları ve emir defteri dengesizliği. 5m'de maliyet sonrası kâr gösteren kanıt bulunamadı. Bulunanların çoğu
brüt kenar 1–2 bp, maliyet 5 bp+ düzeyinde.

**Motor** (`stp5m.py`, `FlowSettings`)
1. **43 model girdisi**, hepsi gerçek Binance verisinden:
   - 1m kline: taker alış hacmi, işlem sayısı, CVD, hacim z-skoru, emilim, fitil, VWAP uzaklığı, 24s aralık konumu.
   - BTC'ye göre artık getiri ve beta.
   - `/futures/data`: OI değişimi; büyük hesap ve genel hesap L/S oranları.
   - Emir defteri: ±%1 bant dengesizliği.
   - Funding.
2. **Model:** ridge regresyon. Hedef, sonraki 1 saatlik hareketin ATR cinsinden değeri. Yalnızca 2026-03 → 2026-08
   verisiyle eğitildi; katsayılar dosyaya gömülü (`FLOW_MODEL`).
3. **Eşik (nedensel):** her gün, önceki 7 günün tahmin dağılımından, günde ~160 ham aday verecek şekilde hesaplanır.
   - ATR ≥ 40 bp şartı.
   - Coin başına tek açık sinyal.
   - Sonuç: günde ~34 sinyal.
4. **İşlem:** 5m kapanışında piyasa girişi; stop 3 ATR; hedef 1.5× stop (limit); 2 saat dolunca çıkış.
5. **Hız:** akış motorunun kendi kuyruğu var ve formasyon analizinden önce çalışır. BTC'nin barı geç gelse bile hiçbir coin kuyruğu bekletmez (test: `test_btc_arriving_last_does_not_stall_the_round`).
6. **Takip:** sinyal canlıda 1m barlarla takip edilir. Kapanınca net R (ücret, kayma, spread, funding dahil) yanıt
   olarak gönderilir. Günlük raporda toplanır. Yeniden başlatmada kaçan barlar REST'ten işlenir.

**Ölçülen sonuç** (saklı dönem: 2025-07 → 2025-12 ve 2026-09 → 2026-11; ücret, kayma, spread, funding dahil; gün kümeli %95 GA)

| | İşlem | Sinyal/gün | Kazanma | Ort. R | %95 GA |
|---|---|---|---|---|---|
| Ön kayıtlı kural (oran 120), kaydedildiği haliyle | 7,255 | 26.4 | %47.5 | −0.028 | [−0.050, −0.006] |
| Aynı kural, özellik hatası düzeltilmiş | 7,247 | 26.4 | %47.3 | −0.032 | [−0.057, −0.008] |
| **Canlı ayar (oran 160), düzeltilmiş** | **9,389** | **34.1** | **%47.6** | **−0.022** | **[−0.044, −0.001]** |
| Canlı ayar, maliyetsiz (yalnızca teşhis) | 9,371 | 34.1 | %49.8 | +0.025 | [+0.002, +0.047] |
| Karşılaştırma: eski dedektörler, kapısız | 30,514 | 118.6 | %28 | −0.175 | [−0.192, −0.157] |

- **Karar: pozitif kanıt yok.** Net ortalama sıfırın altında, iki saklı dönem de eksi.
- Maliyetsiz sonuç artıda: akışta küçük bir yön bilgisi var. Ama maliyet (~0.047R/işlem) bunun yaklaşık 2 katı.
- Eski dedektörlerden çok daha az kötü (−0.02R'ye karşı −0.18R), ama yine de zarar. Günde 34 × −0.022R ≈ günde −0.75R.
- **Bulunan iki hata:**
  - **Zamanlama sızıntısı.** Arşivdeki L/S satırları damgalarından 5–9 dk sonrasını biliyordu. Dev'de sahte +78 bp
    kenar üretti. Bütün metrics satırları damga + 15 dk'da biliniyor sayıldı.
  - **log(0) hatası.** Veri boşluğu veya 0 OI, sonraki bütün kayan değerleri bozuyordu (2025-H2 satırlarının
    %39–49'u). Panelde ve canlı kodda düzeltildi, saklı test yeniden çalıştırıldı. Ön kayıtlı sonuç da tabloda.

**Telegram mesajı (biçim örneği, değerler örnektir)**

```
🧪 DENEYSEL · AKIŞ · bugün #7
🔴 SOLUSDT SHORT · 5m · 14:35 UTC
Giriş: piyasa ≈ 142.31 (fiyat 142.13–142.49 dışına çıktıysa girme)
Stop: 144.10 (3.0 ATR · %1.26)
Hedef: 139.62 (1.5× stop · %1.89)
Süre: hedef/stop olmazsa 16:35 UTC'de piyasadan çık (120 dk)
Model: 1 saatte beklenen hareket -0.31 ATR (%-0.13) · eşik 0.17 ATR (×1.8)
Alıcı/satıcı akışı ve pozisyonlanma (bu yöne en çok iten):
• Taker alış-satış farkı (15 dk): %-21
• Büyük hesap - genel hesap L/S farkı: -1.4σ
Seviyeler: 24s tepe 145.00 · 24s dip 139.50 · VWAP 141.20
Saklı test (...): 34 sinyal/gün · %48 kazanma · ort. -0.022R/işlem → kâr kanıtı yok
```

Kapanış yanıtı: `✅ SOLUSDT SHORT kapandı (hedef): net +1.43R ...`

**Ayarlar** (`stp5m_config.json`; token, chat ID ve diğer ayarlar korunur)
- Hazır dosya: [`stp5m_config.example.json`](stp5m_config.example.json). Telefonda `stp5m.py`'nin yanına `stp5m_config.json` adıyla koyun. Token ve chat ID bu dosyada **yoktur**; `secrets.json`/`.env`'den okunmaya devam eder.
- Açılış mesajının son satırı hangi ayarların geçerli olduğunu gösterir: `ayar dosyası: stp5m_config.json okundu · varsayılandan farklı: …`. Dosya yanlış adla kaydedildiyse (ör. `.py`) `ayar dosyası yok … varsayılan ayarlar` yazar. Token, chat ID ve anahtarlar bu satırda hiçbir zaman gösterilmez. Aynı satır `python stp5m.py check` çıktısında da var.
- `{"flow": {"per_day_raw": 160}}`: ham aday oranı. 120 → ~26/gün, 160 → ~34/gün.
- `{"flow": {"publish": false}}`: sinyaller yalnızca SQLite'a yazılır, Telegram'a gitmez.
- `{"flow": {"enabled": false}}`: akış motoru kapalı.
- Diğerleri: `atr_min_bps` (40), `stop_atr` (3.0), `target_x` (1.5), `hold_bars` (24 × 5m), `metrics_delay_min` (15).
- Çıkış çalışması (`tools/flow_research/exits.py`, rapor: [`reports/flow_research/report.md`](reports/flow_research/report.md)):
  aynı sinyallerde daha yakın hedefler, VWAP önü hedef ve 2 ATR stop denendi. Hiçbiri varsayılandan dev, H1 ve H2'nin
  üçünde birden iyi değil; varsayılan değişmedi. `target_x` 0.5 kazanma oranını %48'den %64'e, sinyal sayısını günde
  ~34'ten ~43'e çıkarır; ortalama saklı testte −0.015R (varsayılan −0.022R; fark gürültü düzeyinde, dev döneminde
  tersi). Mesaj, rapor ve açılış satırı test edilmiş bir çıkış ayarında o ayarın sonucunu, test edilmemiş bir ayarda
  "test edilmedi" notunu gösterir. Çalışırken hedef değiştirilirse `report` iki ayarın sonuçlarını ayrı yazar.
- Formasyon dedektörleri artık varsayılan olarak **gölgede**: kayıt tutulur, Telegram'a gitmez
  (`quality.policy = "shadow"`). Eski davranış için `{"quality": {"policy": "adaptive"}}`. Config dosyanızda
  `policy` açıkça yazılıysa o değer geçerli kalır.

**Yeniden üretmek**

```
METRICS_DELAY_MIN=10 python tools/flow_research/panel.py reports/adaptive_research/y2026/universe.json 2026-03-01 2026-09-01 dev_d10.npz
python tools/flow_research/devfinal.py          # dev modeli -> model_dev.json
METRICS_DELAY_MIN=10 python tools/flow_research/panel.py reports/adaptive_research/y2025h2/universe.json 2025-07-01 2026-01-01 h1.npz
METRICS_DELAY_MIN=10 python tools/flow_research/panel.py reports/adaptive_research/y2026/universe.json 2026-09-01 2026-12-01 h2.npz
python tools/flow_research/rerun_fixed.py reports/flow_research/model_dev.json h1.npz h2.npz reports/flow_research/results_fixed.json
```

Veri `data_cache/` içindeki Binance arşivinden gelir (`STP_CACHE` ile değiştirilebilir). Her panel ~20 sn sürer.

### Önceki: yayın politikası = öğrenen kalite kapısı — ölçülmüş sonuç (artık varsayılan değil)


Bu politika `{"quality": {"policy": "adaptive"}}` ile açılır. Hangi kurulumun gideceğine, geçmiş sonuçlardan öğrenen deterministik bir kalite kapısı karar verir. Kurallar, değerlendirme çalıştırılmadan önce commit edildi (`c103f3f`): [`preregistration.md`](reports/adaptive_research/preregistration.md). Rapor [`report.md`](reports/adaptive_research/report.md) dosyasındadır.

**Zincir**
1. **18 dedektör** her 5m kapanışında çalışır: BOS/CHoCH/MSS, likidite süpürme + reclaim, kırılım + retest, başarısız kırılım, arz/talep, FVG, bayrak/flama, ikili tepe/dip, OBO, harmonikler, likidasyon süpürmesi, 1h trend geri çekilmesi ve v2'nin 3 motoru.
2. **Planlayıcı** giriş bölgesini, yapısal stopu ve TP1–TP3'ü sabit yüzdeyle değil, ATR, yapı ve likidite seviyelerinden hesaplar. Maliyet sonrası R/R kapısını geçemeyen kurulum atılır.
3. **Puan kartı** (`AdaptiveScorecard`), gönderilsin gönderilmesin her kurulumu gölge işlem olarak izler.
   - Kapanan her işlemin net R'sini kurulum → rejim → coin hiyerarşisine ekler.
   - Küçük örnekleri bir üst seviyeye doğru büzer (k = 30).
   - Eski sonuçları unutur: 90 gün önceki işlem yarı ağırlıktadır.
4. **Kapı** (`QualityGate`): tahmini beklenti (dolan işlem başına net R) ≥ +0.05R ise sinyal gönderilir. Aynı barda birden fazla aday varsa en yüksek beklentili seçilir. Not: A ≥ +0.15R, B ≥ +0.10R, C diğerleri.
5. **Fren (otomatik müdahale):** son 40 gönderilen işlemin ortalaması −0.15R'nin altına inerse eşik +0.10R'ye, −0.30R'nin altına inerse +0.15R'ye yükselir. Sonuçlar düzelince eşik kendiliğinden iner.
6. **Telegram mesajı:** kalite notu, politikanın ölçülmüş geçmişi ve puan kartının bu kurulum, bu rejim ve bu coin için bildiği. Her gün 00:05 UTC'de dünün ve son 30 günün sonuçları ile kapının durumu (eşik, fren) ayrıca gönderilir.

**Ölçülen sonuç** (canlı kuralların gün gün tekrarı; kapı boş hafızayla başlar ve yalnızca o ana kadar kapanmış işlemleri bilir; 2025-09 → 2025-12 ve 2026-03 → 2026-11, ücretler dahil)

| | Sinyal/gün | Dolum | Kazanma | Ort. R | %95 GA | Toplam R |
|---|---|---|---|---|---|---|
| Kalite kapısı | 3.6 | 890 | %26 | −0.199 | [−0.305, −0.099] | −177.5 |
| Kapı yok (her kurulum) | 118.6 | 30,514 | %28 | −0.175 | [−0.192, −0.157] | −5,338 |

- **Kapı sinyal sayısını 33 kat azaltıyor, ama işlem başına sonucu iyileştirmiyor.**
- **Kalibrasyon:** tahmin kovaları (−0.20R'nin altından +0.15R'nin üstüne kadar) gerçekleşen ortalamada hep −0.12…−0.19R veriyor. Bir kurulumun, rejimin veya coinin geçmiş sonucu gelecekteki sonucunu öngörmüyor.
- **Duyarlılık** (bilgi amaçlı): yalnızca eşik +0.15R ve k = 60 varyantları pozitif (+0.01 ve +0.08R). Ama ikisinde de 2025-H2 derin negatif, güven aralıkları sıfırı içeriyor ve günde 1'den az sinyal var. Sonuçtan sonra seçmek veri gözetlemesi olur; seçilmedi.
- **Karar:** ön-kayıtlı "pozitif kanıt" şartı sağlanmadı. Sinyaller kullanıcı istediği için gönderilir, ama başlıkta **🧪 DENEYSEL · KALİTE X** ve şu satırla: "ileri test: 3.6 sinyal/gün · %26 kazanma · ort. −0.20R/işlem → geçmişte zarar ettirdi, kanıt yok".
- **Canlı başlangıç:** gömülü puan kartıyla (2026-12-01 itibarıyla) yalnızca birkaç strateji/rejim hücresi eşiği geçiyor. Bunlar lq_sweep_mss SHORT (aralık ve zayıf yükseliş), failed_break SHORT (güçlü düşüş) ve head_shoulders SHORT (zayıf yükseliş). Günde az sinyal beklenir.

**Ayar** (`stp5m_config.json`; token, chat ID ve diğer ayarlar korunur)
- `{"quality": {"policy": "shadow"}}`: varsayılan; dedektörler yalnızca gölge kayıt, sinyalleri akış motoru gönderir.
- `{"quality": {"policy": "adaptive"}}`: kalite kapısı.
- `{"quality": {"policy": "approved"}}`: yalnızca araştırma onayı alan stratejiler. Şu an hiçbiri yok, yani Telegram'a işlem sinyali gitmez.
- `{"quality": {"policy": "all"}}`: planlayıcıyı geçen her kurulum, günde yaklaşık 120 sinyal.
- Adaptif politikada `telegram.send_unapproved` kullanılmaz.

**Yeniden üretmek:** `python stp5m.py adaptive --cache data_cache --workers 4 [--write-scorecard]`. Veri önbellekteyken kayıtlar yaklaşık 4–5 dakikada üretilir; tekrar ve rapor yaklaşık 40 saniye sürer.

### v2 konfluens motorları (likidite süpürme, trend kırılım/retest, 15m PRZ) — ölçülmüş sonuç

Bu bölüm, 15m bağlam + 5m tetik + order flow teyidi üzerine kurulan üç yeni motoru ve ölçülen sonuçlarını özetler. Kurallar ve kabul kuralı sonuçlar hesaplanmadan önce yazıldı ve commit edildi (`b30e309`): [`preregistration.md`](reports/confluence_research/preregistration.md). Tam rapor [`report.md`](reports/confluence_research/report.md), sayısal özet `results.json` dosyasındadır.

**Motorlar** (`stp5m.py`, `V2_NAMES`)

| Motor | Rol | Kural özeti |
|---|---|---|
| A `lq_sweep_mss` | ana | 15m/1h/gün/hafta likidite havuzu (ağırlık ≥ 1.5) 0.05–1.5 ATR süpürülür → en geç 2 barda reclaim → 9 bar içinde 5m mikro BOS. Long yalnızca 15m 24 saatlik aralığın alt yarısında, short üst yarısında. 6 order flow teyidinden en az 2'si gerekir. Limit giriş ters bacağın %50'sinde, stop süpürme ucunun ötesinde. |
| B `tr_break_retest` | ana | 15m trend (yön + yapı + ER ≥ 0.2, 1h ters değil) → 24 barlık 5m taban → gövdeli, hacimli kırılım (taker delta ≥ %8). Sahte kırılım kontrolleri: fitil ≤ %35, BTC ters yönde ivmelenmiyor, OI düşmüyor, 1 ATR15 içinde karşı havuz yok. Limit giriş kırılan kenarın retestinde. |
| C `h15_prz` | yardımcı | 15m Bat / AB=CD PRZ (genişlik ≤ 2.5 ATR15) → fiyat PRZ'ye gelir → 12 bar içinde 5m mikro BOS ve en az 1 order flow teyidi. Limit PRZ içinde, stop D'nin ötesinde. |

**Destek katmanları**
- **Likidite haritası:** eşit tepe/dipler, önceki swingler, PDH/PDL, Asya seansı ve önceki hafta seviyeleri; havuzlar kümelenip ağırlıklandırılır.
- **Order flow teyidi:** hacim z-skoru, emilim, CVD uyumsuzluğu, BOS barı taker delta, OI düşüşü, ±%1 derinlik dengesizliği. Verisi olmayan teyit hiçbir zaman "var" sayılmaz.
- **Hedefler:** yalnızca motorun kendi likidite ve formasyon hedefleri kullanılır. İlk likidite 2R'den uzaksa 1.2R net sabit kısmi TP1 eklenir.
- **Kalite kontrol:** puan kartı (empirical Bayes, k = 30). Kurulum → rejim → coin hiyerarşisinde dolan işlem başına net R'yi tahmin eder.

**Saklı dönem kararı** (2025-07-01 → 2026-01-01; bu dönem 5m'de hiç kullanılmamıştı)

| Motor:yön | Dev'de seçilen eşik | Saklı dolum | Kazanma | Ort. R | %95 GA | Karar |
|---|---|---|---|---|---|---|
| lq_sweep_mss:LONG | skor 0, EV ≥ 0 | 75 | %39 | −0.174 | [−0.441, +0.116] | ✗ < 100 dolum, ortalama ≤ 0, iki yarı da negatif |
| lq_sweep_mss:SHORT | skor 0, EV ≥ −0.10 | 256 | %40 | −0.021 | [−0.191, +0.166] | ✗ ortalama ≤ 0, 1. yarı −0.149R |
| tr_break_retest:LONG | — | 59* | %32 | −0.335 | [−0.610, −0.055] | ✗ dev walk-forward'da pozitif eşik yok |
| tr_break_retest:SHORT | — | 88* | %45 | −0.025 | [−0.291, +0.237] | ✗ dev walk-forward'da pozitif eşik yok |
| h15_prz:LONG | — | 60* | %43 | +0.010 | [−0.316, +0.316] | ✗ dev walk-forward'da pozitif eşik yok |
| h15_prz:SHORT | — | 26* | %31 | −0.419 | [−0.794, −0.096] | ✗ dev walk-forward'da pozitif eşik yok |

\* filtresiz saklı sonuç (bilgi amaçlı).

**Hiçbir motor/yön ön-kayıtlı kabul kuralını geçemedi.** Kabul için gerekenler: ≥ 100 saklı dolum, ortalama > 0, %95 GA alt sınırı > 0 ve her iki yarının da pozitif olması.

**Sinyal sayısı ve beklenti.** Üç motor birlikte, filtresiz, canlı portföy kurallarıyla, saklı dönemde:
- **10.8 sinyal/gün**; dolum oranı %49; 969 dolum; kazanma %40.
- Ortalama **−0.110R**, %95 GA [−0.182, −0.034], toplam −106.5R.
- Karşılaştırma: eski 15 stratejili sistem aynı ölçümle, kendi saklı döneminde (2026-08 → 2026-11), 120 sinyal/gün ve −0.189R veriyordu. V2 daha seçici ve daha az kötü, ama beklentisi hâlâ negatif.
- 25–30 sinyal/gün hedefine bu kurallarla ulaşılmıyor. Ulaşılsa da ölçülen beklenti negatif olduğu için daha fazla sinyal daha fazla zarar demektir.

**Sonuç nereden geliyor?** Her dolan ve kapanan kurulum, filtresiz:

| | Dev (1,461 dolum) | Saklı (1,036 dolum) | Eski 15 strateji (2026-03 → 2026-12, 56,324 dolum) |
|---|---|---|---|
| Net ortalama | −0.072R | −0.110R | −0.169R |
| Komisyon geri eklenince | −0.017R | −0.049R | −0.102R |
| Medyan TP1 uzaklığı | 1.20R | 1.20R | 2.29R |
| Medyan lehte hareket (MFE) | 0.88R | 0.84R | 0.80R |
| Dolum barında stop | %0.2 | %0.7 | %7.8 |
| Tam stop / başa baş stop | %59 / %26 | %60 / %25 | — |

Okuma:
- V2, eski sistemin iki plan hatasını düzeltti: hedefler gerçekçi (TP1 1.2R) ve limit girişler artık dolum barında stop olmuyor.
- Ama komisyon geri eklendiğinde bile ortalama sıfır veya altında. Yani girişlerin **yön avantajı yok**; zarar, işlem başına yaklaşık 0.06R'lik maliyetten geliyor.
- Bunu filtre ayarlamakla çözmek için saklı veriyi kullanmak gerekir, bu da testi geçersiz kılar. Bu yüzden yapılmadı.

**Bilgi amaçlı denge tablosu.** Raporda her skor/EV eşiği için sinyal/gün ve sonuç listelenir; hiçbir karar bu tablodan verilmedi.
- En sıkı eşik (skor ≥ 70, EV ≥ +0.05): 0.9 sinyal/gün, 75 saklı dolum, +0.094R, %95 GA [−0.175, +0.387].
- Bu sonuç istatistiksel olarak sıfırdan ayırt edilemez ve dev'de seçilen eşik değildir. Kanıt sayılmaz; yalnızca canlı gölge kayıtla izlenecek bir hipotezdir.

**Canlı davranış**
- `V2_APPROVED` boştur. `V2_EVIDENCE` her çiftin saklı kanıtını ve neden reddedildiğini, `V2_SCORECARD` ise dev + saklı dönemin 2,497 kapanmış işleminden kurulan puan kartını içerir.
- Canlı motor v2 kurulumlarını SQLite'a gölge kayıt olarak yazar. Kapanan her gölge işlem puan kartına eklenir; böylece kalite tahmini canlı veriyle güncellenir.
- `telegram.send_unapproved: true` ise v2 sinyalleri "ONAYSIZ" etiketiyle gelir. Mesajda şunlar yer alır:
  - konfluens kanıtları,
  - order flow teyit sayısı,
  - kalite kontrol satırları: bu kurulum, bu rejim, bu coin ve tahmini beklenti.
- Tahmini beklenti negatifse mesaj bunu açıkça gösterir.

**Yeniden üretmek:** `python stp5m.py confluence --cache data_cache --workers 4`
- Veriyi Binance arşivinden indirir ve iki dönemi test eder.
- 4 çekirdekte, veri önbellekteyken yaklaşık 3–4 dakika sürer.
- Aynı veriyle iki çalıştırmanın `results.json` dosyaları yalnızca zaman damgasında farklıdır.
- `--write-approvals` kanıt bloğunu dosyaya yazar.

**Veri sınırları**
- Derinlik teyidi ±%1 kümülatif dengesizliktir; 2025 arşivinde ±%0.2 seviyesi yok.
- Arşivde spread geçmişi yok: 2 bps varsayılır.
- Likidasyon akışı yok: "OI düştü" teyidi pozisyon kapanmasını ölçer.
- Saklı dönemde 450 eksik 1m bar var. Bunlar doldurulmadı; o barlarda sinyal üretilmez.

### 15 strateji (v1): ölçülmüş sonuç, hiçbiri onaylanmadı

Test kuralları sonuçlar hesaplanmadan önce yazıldı ve commit edildi: [`preregistration.md`](reports/stp5m_research/preregistration.md). Tam rapor [`report.md`](reports/stp5m_research/report.md) dosyasında, sayısal özet `results.json` dosyasındadır.

**Kapsam**
- Dönem 2026-03-01 → 2026-12-01'dir. Evren her gün, önceki günün hacmine göre ilk 20 semboldür; toplam 342 sembol en az bir gün evrene girdi.
- 18.9 milyon 1m bar işlendi; eksik bar 0'dır.
- OI, bookDepth ve funding verisi 672 işin hepsinde vardı.
- Toplam 109,966 kurulum oluştu.

**Geliştirme dönemi (Mart–Temmuz).** 30 strateji/yön çiftinin 26'sı burada elendi: hiçbir rejimde ≥ 30 dolum ve pozitif ortalama R yoktu.

**Saklı dönem (Ağustos–Kasım).** Seçimi geçen 4 çiftin hepsi negatif çıktı:

| Çift | Seçilen rejim / min skor | Saklı dolum | Ort. R | %95 GA | Walk-forward OOS |
|---|---|---|---|---|---|
| fvg_retest:SHORT | STRONG_UPTREND / 0 | 225 | −0.123 | [−0.342, +0.137] | −0.153 |
| harmonic_abcd:LONG | RANGE / 0 | 80 | −0.187 | [−0.451, +0.081] | −0.072 |
| flag_pennant:LONG | WEAK_UPTREND / 65 | 75 | −0.262 | [−0.499, +0.010] | −0.192 |
| liquidation_flush:LONG | WEAK_UPTREND / 60 | 43 | −0.161 | [−0.531, +0.250] | −0.185 |

**Filtresiz sistem (yalnızca bilgi amaçlı).** Her strateji açık, canlı portföy kurallarıyla, saklı dönemde:
- 120.3 sinyal/gün; dolum oranı %65; 9,561 dolum; kazanma %27.
- Ortalama **−0.189R**, %95 GA [−0.219, −0.160], toplam −1,810R.
- 25–40 sinyal/gün hedefi sayı olarak aşılıyor, ama bu sinyallerin ölçülen beklentisi negatif.

**Kasım 2026 `backtest` komutu.** Bu ay saklı dönemin parçasıdır, yani bağımsız bir kanıt değildir. Sonuç: filtresiz 121.8 sinyal/gün, ortalama −0.142R, GA [−0.202, −0.082]. Rapor: `reports/stp5m_backtest/backtest-2026-11-01-2026-11-30.md`.

**Neden negatif?** Tüm dönem ve tüm stratejiler birlikte, 56,324 kapanmış dolum:
- Ortalama net sonuç −0.169R. Komisyon geri eklendiğinde bile −0.102R kalıyor. Yani zararın kaynağı yalnızca maliyet değil; limit girişlerin yön avantajı yok.
- "Dolum barında stop" varsayımı dolumların %7.8'ini etkiliyor. Bu dolumlar tamamen çıkarılsa bile ortalama −0.099R (iyimser sınır). Sonucu bar içi varsayım belirlemiyor.
- TP1'in medyan uzaklığı 2.29R. Buna karşılık, dolumdan sonra fiyatın lehte gittiği en uzak noktanın medyanı 0.80R.
- Dolumların yalnızca %44.5'i +1R'ye, %27.3'ü TP1'e ulaşıyor. Limit dolduktan sonra fiyat çoğunlukla aynı yönde devam ediyor, yani limit emirler ters seçime uğruyor.

**Sonuç ve varsayılan davranış**
- `APPROVED` boştur. `STRATEGY_EVIDENCE`, her çiftin saklı dönem kanıtını ve neden reddedildiğini içerir.
- Canlı motor varsayılan ayarla **Telegram'a işlem sinyali göndermez**. Her kurulumu SQLite'a gölge kayıt olarak yazar ve sonucunu izler (`python stp5m.py report`).
- `telegram.send_unapproved=true` yapılırsa sinyaller "ONAYSIZ" uyarısıyla gelir. Bu sinyallerin ölçülen beklentisi negatiftir; işlem için kullanılmamalıdır.
- Bu depoda maliyet sonrası pozitif ölçülen tek kural hâlâ `stp1.py`'nin 4 saatlik swing SHORT modudur; bkz. [4 saatlik swing modu](#en-güncel-4-saatlik-swing-modu-1h4h-araştırması-20242026--önce-bunu-okuyun). O kuralda da yön seçimi 2025–2026 sonuçları görüldükten sonra yapıldı ve tek bağımsız testinde (2024) sonuç düzdü.

### Mimari

```
Binance REST (geçmiş, snapshot, OI, funding, evren)        Binance WS /market: kline_1m (+ isteğe bağlı aggTrade)
            │                                               Binance WS /public: depth@500ms
            ▼                                                           │
  SymState: 1m tampon → 5m/15m/1h toplama  ◄────────────────────────────┘   (eksik dakika → REST ile tamamlanır)
            │  yerel emir defteri (snapshot + diff, U/u/pu kontrolü, boşlukta yeniden senkron)
            ▼
  Features (her değer yalnızca o barın KAPANIŞINDA bilinen veriyle): ATR/EMA/VWAP, swing'ler (3 bar sonra teyitli),
  HH/HL/LH/LL, BOS / CHoCH / MSS, rejim (1h EMA20/50 + yapı + verimlilik), volatilite durumu, oturum seviyeleri,
  taker delta (kline taker-buy, gerçek), OI değişimi / z-skoru, defter dengesizliği ±%0.2 / ±%1, funding, BTC bağlamı
            ▼
  15 bağımsız dedektör → TradePlanner (LIMIT giriş bölgesi + ideal giriş, yapısal stop + spread/kayma/vol tamponu,
  TP1 = en yakın likidite, TP2/TP3 = sonraki yapısal seviyeler, maliyet sonrası net R/R; TP1 < 0.8R ise RED)
            ▼
  score_plan (strateji başına 0–100 skor) → approval_for (araştırmanın APPROVED kararı: rejim + min skor)
            ▼
  SignalMachine (canlı ve backtest AYNI kurallar) → SQLite (önce yazılır) → Telegram (yalnızca onaylı, yayınlanmış LIMIT)
```

**Durumlar:** RAW_CANDIDATE → SETUP_DETECTED → PENDING_RETEST → ARMED_ENTRY_ZONE → (MICRO_CONFIRM) → LIMIT_ENTRY_SIGNAL (Telegram) → ENTRY_FILLED → MANAGED_TRADE (TP1 sonrası, stop başabaşa) → CLOSED. Ayrıca CANCELLED ve EXPIRED vardır. İzin verilmeyen geçiş hata verir.

**Girişte kovalama yok.** Limit, fiyat bölgeye 1.2 ATR'den fazla yaklaşmadan yayınlanmaz. Fiyat TP1 yolunun %80'ini dolum olmadan katederse sinyal iptal edilir. Fiyat tespit anında zaten oradaysa sinyal hiç yayınlanmaz.

**Dolum.** Fiyat limiti 1 bps **geçmeden** dolmuş sayılmaz.

**Bar içi sıralama.**
- Stop ve TP aynı bardaysa önce stop sayılır.
- Dolum barında TP sayılmaz.
- TP1'den sonra stop bir sonraki bardan itibaren başabaşa (+ücret) çekilir.
- Funding gerçek uzlaşma saatlerinde uygulanır (1 saat, 4 saat veya 8 saat).

**Portföy kuralları (canlı ve geçmiş testte aynı):**
- sembol başına tek sinyal
- aynı barda en yüksek skor önce
- stop-loss sonrası 30 dk bekleme
- yayın anında en fazla 6 aktif sinyal ve yön başına 4

### 15 strateji (dedektör)

| Dedektör | Aile | Ne arar |
|---|---|---|
| `sweep_reclaim` | dönüş | Önemli seviyenin (swing, önceki gün, Asya seansı) altı/üstü süpürülür, kapanış geri içeride |
| `failed_break` | dönüş | Seviyeyi kıran mum bir sonraki kapanışta geri döner |
| `breakout_retest` | devam | BOS + kırılan seviyeye geri test |
| `compression_expansion` | devam | Sıkışma → genişleme mumu → ilk geri çekilme |
| `flag_pennant` | devam | Güçlü itki + dar bayrak/flama + kırılım |
| `double_top_bottom` | dönüş | İkili tepe/dip + boyun çizgisi kırılımı |
| `head_shoulders` | dönüş | OBO / ters OBO + boyun çizgisi |
| `fvg_retest` | devam | Yön değiştiren itkinin bıraktığı FVG'ye geri dönüş |
| `supply_demand` | dönüş | Taban → sert çıkış bölgesine ilk dönüş |
| `harmonic_bat` | dönüş | Bat / Alt Bat: XABCD Fibonacci oranları açıkça kontrol edilir, PRZ, D teyit edilmeden sinyal yok |
| `harmonic_abcd` | dönüş | AB=CD (oran + zaman simetrisi) |
| `harmonic_gartley` | dönüş | Gartley |
| `harmonic_butterfly_crab` | dönüş | Butterfly / Crab (uzatmalı D) |
| `liquidation_flush` | dönüş | OI sert düşüşü + aşırı fiyat hareketi + toparlanma. Gerçek likidasyon verisi yoktur; OI'ye dayanır. |
| `htf_pullback` | devam | 1h trend yönünde 5m geri çekilme + yapı teyidi |

Harmonikler ve pivotlar **yeniden çizmez**. Bir pivot ancak sağındaki 3 bar kapandıktan sonra bilinir. Formasyon için hiçbir başarı oranı yazılmamıştır; mesajdaki karne satırı yalnızca ölçülen geçmiş testten gelir.

### Veri gereksinimleri: gerçek, yaklaşık, olmayan

| Veri | Canlı | Geçmiş test (data.binance.vision) | Not |
|---|---|---|---|
| 1m kline + taker-buy hacmi | WS `kline_1m` + REST | aylık/günlük klines | Gerçek. Order flow (delta) bar düzeyinde buradan gelir. |
| 5m / 15m / 1h | REST geçmiş + 1m'den toplama | 1m'den toplama | Eksik 1m içeren üst bar "tamamlanmamış" sayılır ve sinyal üretmez. |
| Emir defteri (L2) | WS diff depth + REST snapshot | **yok**. Yalnızca 30 sn'lik ±%0.2/±%1 kümülatif derinlik (bookDepth). | Dengesizlik iki tarafta da var. **Duvar ve spoofing yalnızca canlıda** ölçülür, bilgi amaçlıdır ve skora girmez. |
| Spread | Canlı defterden | **yok** (2026 bookTicker arşivi 404) | Geçmiş testte sabit 2 bps varsayılır. |
| Açık pozisyon (OI) | REST `openInterestHist` 5m | günlük metrics 5m | T damgalı değer T+5 dk'da bilinmiş sayılır. |
| Funding | REST premiumIndex + fundingRate | aylık fundingRate | Gerçek uzlaşma saatleri kullanılır. |
| Likidasyon | – | **yok** (liquidationSnapshot 404) | Kullanılmaz; uydurulmaz. |
| Tick büyüklüğü | exchangeInfo | yok, fiyatlardan tahmin edilir | |

**Eksik veri tahminle doldurulmaz.** OI, derinlik veya spread yoksa ilgili skor bileşeni sabit "bilinmiyor" değerini alır ve mesajda "Eksik veri (tahminle doldurulmadı)" satırında gösterilir. Canlıda defter senkron değilse o sembolde yeni kurulum üretilmez.

### API kısıtları ve bilinen engeller

- **REST:** IP başına 2400 ağırlık/dk sınırı vardır. Motor 1800'de durur, `X-MBX-USED-WEIGHT-1M` başlığını izler, 429/418'de `Retry-After` kadar bekler. 451/403 (bölge engeli) ölümcül hatadır; motor açık bir mesajla durur.
- **WebSocket:** Binance 2026'da yolları ayırdı: `wss://fstream.binance.com/public` (depth) ve `/market` (kline, aggTrade). Eski `/ws` ve `/stream` yolları kullanılmaz.
  - Bağlantı 24 saatte kapatılır; motor 23. saatte kendisi yeniden bağlanır.
  - 30 sn mesaj gelmezse bağlantı "bayat" sayılır ve yeniden kurulur.
  - Kopmada emir defterleri yeniden senkronlanır, kaçan 1m barlar REST'ten tamamlanır.
- **Telegram:** sohbet başına ≥ 1.1 sn ve dakikada ≤ 18 mesaj gönderilir. 429'da `retry_after` beklenir. HTML hatasında mesaj düz metin olarak yine gönderilir.
- **Bu geliştirme ortamı Binance API'sine erişemiyor (HTTP 451).** Canlı yol bu yüzden gerçek Binance'e karşı çalıştırılamadı. Yalnızca yerel sahte sunucularla test edildi (aşağıda). Geçmiş test verisi `data.binance.vision` arşivinden geldi; o erişilebilir.

### Kullanıcının dolduracağı ayarlar

Kimlik bilgileri program dosyasına yazılmaz. Şu sırayla okunur; ilk bulunan geçerlidir:
1. Ortam değişkeni.
2. Betiğin yanındaki **`secrets.json`** (başka bir yol için `--secrets DOSYA`).
3. Betiğin yanındaki `.env`.

İsimler `stp1.py` ile aynıdır; mevcut `.env` aynen çalışır. Örnek `secrets.json` ([`secrets.example.json`](secrets.example.json)):

```json
{"TELEGRAM_BOT_TOKEN": "123456:ABC...", "TELEGRAM_CHAT_ID": "-100123456789"}
```

`secrets.json` içindeki tanımadığı anahtarlar (ör. `BINANCE_API_SECRET`) ortama yüklenmez ve kullanılmaz. `secrets.json` ve `.env` git'e eklenmez (`.gitignore`).

| Değişken | Gerekli mi | Açıklama |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` (veya `QSE_TELEGRAM_BOT_TOKEN`) | sinyal almak için evet | BotFather token'ı |
| `TELEGRAM_CHAT_ID` (veya `QSE_TELEGRAM_CHAT_ID`) | sinyal almak için evet | Kanal/grup/kişi id |
| `TELEGRAM_ADMIN_CHAT_ID` (veya `QSE_…`) | hayır | Başlangıç/hata bildirimleri |
| `BINANCE_API_KEY` (veya `QSE_…`) | **hayır** | Kullanılmaz, gönderilmez |

`python stp5m.py setup` token'ı ve chat id'yi bilgilerin zaten durduğu dosyaya yazar: `secrets.json` varsa oraya, yoksa `.env`'e. Mevcut değişken adınızı (QSE_ veya düz) korur, diğer anahtarlara/satırlara dokunmaz ve dosya iznini 600 yapar. Loglarda token maskelenir. Ağ hatalarında URL'deki bot token'ı `bot***` olarak gizlenir.

`python stp5m.py check` (menüde 6) şunları gösterir; mesaj göndermez:
- Her bilginin hangi dosyadan geldiği (değerler maskeli).
- Bot token'ının geçerli olup olmadığı (`getMe`).
- Sohbetin bulunup bulunmadığı ve botun oraya yazıp yazamayacağı (`getChat`, `getChatMember`).
- Binance halka açık API'sine erişim.

`check --send-test` (menüde 7) ayrıca tek bir test mesajı gönderir.

Diğer ayarlar `stp5m_config.json` ile değiştirilir. Örnek:

```json
{"universe": {"top_n": 20, "max_spread_bps": 8},
 "engine": {"max_active": 6, "max_per_direction": 4, "use_trades": false},
 "telegram": {"send_unapproved": false, "send_updates": true}}
```

`telegram.send_unapproved=true` yapılırsa onaysız stratejiler de "⚠️ ONAYSIZ STRATEJİ" uyarısıyla gönderilir. Varsayılan `false`'tur, çünkü kanıtı olmayan sinyal işlem sinyali değildir.

### Komutlar

```bash
python stp5m.py                 # menü (Android / Pydroid 3)
python stp5m.py live            # canlı motor
python stp5m.py setup           # Telegram ayarı (secrets.json varsa oraya, yoksa .env'e)
python stp5m.py check           # ayar kontrolü: kaynaklar (maskeli), bot, sohbet, Binance erişimi; --send-test
python stp5m.py report          # canlı sonuçlar: önce akış sinyalleri (yön, çıkış nedeni, son 14 gün), sonra dedektörler; gün-kümeli GA ile
python stp5m.py selftest        # 12 yerleşik kontrol, ağ gerekmez
python stp5m.py research --start 2026-03-01 --split 2026-08-01 --end 2026-11-30 [--write-approvals]
python stp5m.py backtest --start 2026-10-01 --end 2026-11-30 [--strategy fvg_retest,sweep_reclaim]
python stp5m.py confluence --cache data_cache --workers 4 [--write-approvals]   # v2 motorları: dev walk-forward + 2025-H2 saklı test
python stp5m.py adaptive --cache data_cache --workers 4 [--write-scorecard]     # kalite kapısının ileri testi
# akış motoru araştırması: tools/flow_research/ (yukarıdaki "Yeniden üretmek")
```

Gereksinim: Python ≥ 3.10 ve `numpy`. `certifi` isteğe bağlıdır; Android'de TLS sertifikaları için önerilir.

### Testler (bu ortamda çalıştırıldı)

`python stp5m.py selftest`: 12/12 GEÇTİ. `pytest tests/test_stp5m.py`: 31/31 GEÇTİ. `pytest tests/test_stp5m_v2.py`: 18/18 GEÇTİ. `pytest tests/test_stp5m_adaptive.py`: 14/14 GEÇTİ. `pytest tests/test_stp5m_flow.py`: 25/25 GEÇTİ. Depodaki diğer testler: 86/86 GEÇTİ (toplam 174).

| Kontrol | Ne doğrular |
|---|---|
| Gelecek verisi yok | Özellikler ve 15 dedektör, verinin bir önekinde hesaplandığında tam veriyle aynı sonucu verir. |
| Planlayıcı değişmezleri | Stop yapısal noktanın ötesindedir; maliyet kapısı ve TP1 net R/R uygulanır; hedefler sıralıdır; tam stop tam olarak −1R'dir. |
| Durum makinesi = backtest simülatörü | Rastgele 5100 senaryoda olay tabanlı makine ile vektörel simülatör birebir aynı durum, neden, zaman ve R'yi verir. |
| Durum geçişleri | Geçersiz geçiş reddedilir; mikro teyit zaman aşımı ve kaçış iptali çalışır. |
| Metrikler | Bilinen örnekte ortalama R, PF, en büyük düşüş ve gün-kümeli bootstrap güven aralığı doğru çıkar. |
| Telegram formatı | Zorunlu alanların hepsi vardır; HTML dengelidir; mesaj 4096 karakterin altındadır. |
| SQLite yeniden başlatma | Sinyal ve plan veritabanından eksiksiz geri gelir; gönderim defteri yeniden gönderimi engeller. |
| Emir defteri | Snapshot + diff akışı doğru birleşir; U/u/pu boşluğunda yeniden senkron olur; bant kapsanmıyorsa değer "bilinmiyor" döner. |
| WebSocket | Yerel sunucuya karşı: el sıkışma, ping/pong, parçalı 64-bit çerçeveler, sunucu kapatması ve bayat bağlantı sonrası yeniden bağlanma. |
| REST | 429 Retry-After beklemesi, 5xx yeniden denemesi, ağırlık başlığı, dakikalık bütçe, 451'in ölümcül sayılması. |
| Telegram teslimi | Kuyruk, 429 retry_after, yanıt zinciri, HTML'den düz metne geri dönüş, hata mesajlarında token'ın gizlenmesi. |
| Arşiv → araştırma hattı | Çevrimdışı: zip → 1m/OI/funding → özellikler → simülasyon → kaldığı yerden devam → analiz/rapor. |
| Canlı motor uçtan uca (pytest) | Sahte Binance/Telegram ile şu zincir doğrulanır: WS kline + depth → 5m analiz → yayın → dolum → WS kopması ve yeniden bağlanma → motor işlemin ortasında durur → yeniden başlatmada kapalıyken oluşan barlar REST'ten işlenir (TP1, başabaş stop). Sonuçta tam 5 mesaj gider ve hiçbiri tekrar edilmez. |
| Boşluk doldurma + gölge (pytest) | WS'de kaybolan 1m bar REST'ten alınır. Onaysız kurulum yalnızca gölge kayıt olur, Telegram'a gitmez. |
| v2 motorları (pytest) | A/B/C dedektörleri toplu ve bar-bar modda aynı sonucu verir; verinin önekinde aynı kurulumlar çıkar (gelecek verisi yok); likidite havuzları süpürülmemiş ve sıralıdır; TP1 sınırı, skor bileşenleri, puan kartı büzülmesi, walk-forward'un yalnızca geçmişi kullanması, kabul kuralı, kanıt bloğunun yeniden yazılması ve mesaj satırları. |
| Kalite kapısı (pytest) | Unutma (yarı ömür) ve büzülme matematiği; kapı ve fren seviyeleri; ileri test tekrarında her kararın yalnızca o andan önce kapanmış işlemleri kullanması; fren sonrası daha az gönderim; kanıt bloğunun yazılıp geri okunması; canlı motorda kapıdan geçen kurulumun "DENEYSEL · KALİTE" başlığıyla gönderilmesi; kapanan gölge işlemden öğrenme, gönderilen işlemden fren; günlük raporun günde bir kez gitmesi; SQLite'tan yeniden başlatma. |
| Akış motoru (pytest) | Canlı özellikler, model girdileri ve tahminler araştırma koduyla (`tools/flow_research`) sayısal olarak aynı; veri boşluğu ve 0 OI sonraki satırları bozmaz; günlük eşik kuralı araştırmayla aynı; 1m takip ile araştırma simülatörü 4 rastgele senaryoda 300+ işlemde aynı çıkış nedeni, süre ve net R'yi verir; giriş dakikası yoksa iptal; mesajlar ve günlük rapor; canlı motor uçtan uca: sahte Binance (OI/L-S istatistikleri dahil) → sinyal → coin başına tek açık sinyal → yeniden başlatmada kapalıyken vurulan stop → tek kapanış yanıtı, yayın tekrar edilmez. |
| Güvenlik (pytest) | Emir/hesap kodu yoktur; `.env` diğer satırları ve değişken adlarını korur; kimlik bilgileri işçi süreçlere ve raporlara girmez. |
| secrets.json (pytest) | Okuma sırası ortam > secrets.json > .env; `BINANCE_API_SECRET` gibi bilinmeyen anahtarlar yüklenmez; `setup` diğer anahtarları ve isimleri korur; `check` değerleri yalnızca maskeli gösterir, sahte Telegram API'sine karşı yalnızca okuma çağrıları yapar, `--send-test` tek mesaj gönderir. |

---

## Mimari ve veri akışı

```
                 ┌──────────────────────── Binance USDT-M (yalnızca public) ───────────────────────┐
                 │ REST fapi (exchangeInfo, klines, depth, tickers, OI/LS)   WS /market  WS /public │
                 └───────────────┬───────────────────────────────────────────────┬────────────────┘
                     weight limiter + /futures/data limiter          routed streams (kline, aggTrade,
                     retry/backoff, 429/418, circuit breaker         markPrice, ticker, forceOrder |
                                 │                                    depth, bookTicker), reconnect,
                                 ▼                                    heartbeat, stale, resubscribe
                       ┌────────────────────┐   gap → REST backfill   ┌───────────────────────────┐
                       │ MarketDataEngine   │◄────────────────────────┤ WSManager                 │
                       │ SymbolData x N     │   seq gap → book resync └───────────────────────────┘
                       │ BarSeries 1m..4h   │  (ring buffer + artımlı indikatörler)
                       │ FlowAggregator     │  (aggTrade → 1m flow bar + footprint)
                       │ LocalOrderBook+Wall│  (U/u/pu doğrulama, duvar takibi)
                       └─────────┬──────────┘
            Scanner (TOP-N, histerezis) │ her 5m kapanış (+1m/HTF bekleme)
                                 ▼
 ┌──────────────────────────── ContextBuilder (live = backtest) ─────────────────────────────┐
 │ Structure(5m int/ext,15m,1h,4h) · Liquidity · OrderFlow · VolumeProfile · Levels/S&R ·     │
 │ Patterns · Regime · MTF · MarketRisk(BTC/ETH şok, funding, OI, L/S, likidasyon, takvim)   │
 └─────────────────────────────────────────┬─────────────────────────────────────────────────┘
                                           ▼
 ┌──────────────────────────────── SignalPipeline ───────────────────────────────────────────┐
 │ LONG engine ║ SHORT engine (12 strateji, rejim uyumu) → 1m mikro teyit                     │
 │ → Entry → Stop → TakeProfit → Risk (ücret, slipaj, funding, EV, olasılık modeli)           │
 │ → Evidence (strateji + bağlam + yürütme + R/R) → Scorer (dedupe, korelasyon kontrolü)      │
 │ → Adaptif eşik → Fatal gate'ler → LONG/SHORT çakışma çözümü → sıralı TradePlan'lar         │
 └─────────────────────────────────────────┬─────────────────────────────────────────────────┘
                                           ▼
 SignalManager: dedup/replace · ters sinyal · Portfolio (korelasyon, limitler, günlük zarar,
 ardışık kayıp) · yayın (yalnızca işlem yapılabilir) · tick bazlı takip · SQLite (atomik) ·
 Telegram (gönder/düzenle/yanıtla) · drift monitörü → model rollback · HealthMonitor (/health)
```

Aynı `ContextBuilder → SignalPipeline → SignalTracker` zinciri **hem canlıda hem backtest'te** kullanılır;
backtest yalnızca veriyi zaman sırasıyla besler (lookahead yok).

## Veri kaynakları

Kodlamaya başlamadan önce yapılan teknik doğrulama sonucu (ayrıca her `Evidence` nesnesi `DataQuality`
etiketi taşır, mesajlarda ve skorlamada bu ayrım korunur):

| Veri | Kaynak | Niteliği |
|---|---|---|
| OHLCV + **taker buy volume** | REST `/fapi/v1/klines`, WS `kline_*` | **Gerçek** (borsa toplulaştırmalı) |
| Bar delta / CVD (kline) | `2·takerBuy − volume` | **Gerçek, bar çözünürlüğü** (`REAL_BAR`) — OHLCV tahmini *değildir* |
| Agresif alım/satım, büyük işlemler, footprint | WS `aggTrade` (canlı) / arşiv `aggTrades` | **Gerçek tick** (`REAL_TICK`); aggTrade id boşluğu ⇒ bar `incomplete` |
| L2 emir defteri | WS `depth@100ms` + REST snapshot | **Gerçek ama niyet** (`REAL_BOOK`), gerçekleşmiş işlem değildir |
| Duvar (wall) çekilme/yığılma/tüketilme | L2 + işlem fiyatlarından türetilir | Türetilmiş |
| Spoofing | çekilen duvar sezgisi | **Yalnızca şüphe**; manipülasyon tespiti olarak sunulmaz |
| Book ticker / spread | WS `bookTicker` | Gerçek |
| Mark price, funding, sonraki funding | WS `!markPrice@arr@1s` | Gerçek |
| Open interest, top/global L/S | REST `/futures/data/*` (5m) / arşiv `metrics` | Gerçek, 5 dk çözünürlük |
| Likidasyonlar | WS `!forceOrder@arr` | **Gerçek ama örneklenmiş** (`SAMPLED`: sembol başına saniyede en büyük 1 emir) |
| Likidasyon kümeleri (heatmap) | OI artışı × varsayılan kaldıraç dağılımı | **Tahmini** (`ESTIMATED`), hedef adayı olarak düşük ağırlık |
| Volume profile | canlı: footprint'ten; backtest: 1m bar aralığına dağıtım | Gerçek / **yaklaşık** (`APPROX`) |
| Tarihsel L2 | arşiv `bookDepth` (±1..5% derinlik) | **Kaba** (`COARSE_BOOK`); duvar türetilemez |
| Makro ekonomik olaylar | Binance sağlamaz | **Harici**: kullanıcı takvimi `config/events.yaml` |
| Bakım / API kesintisi | exchangeInfo `status`, WS/REST sağlığı | Gerçek / türetilmiş (degraded mode) |

WebSocket uç noktaları (Binance 2026-04-23'te eski `/ws` ve `/stream` yollarını kapattı):
`wss://fstream.binance.com/public/stream?streams=…` (depth, bookTicker) ve
`wss://fstream.binance.com/market/stream?streams=…` (aggTrade, kline, markPrice, ticker, forceOrder).
Bağlantı başına ≤200 stream (Binance sınırı 1024), saniyede ≤4 kontrol mesajı (sınır 10), 23 saatte bir
proaktif yeniden bağlanma (24 saat sınırı).

## Modüller

| # | Modül | Dosya |
|---|---|---|
| 1 | Exchange Manager (REST, weight limiter, retry, circuit breaker) | `qse/exchange/rest.py`, `limits.py` |
| 2 | Market Data Engine | `qse/data/market_data.py` |
| 3 | WebSocket Manager (routed, multiplex, reconnect, stale, resubscribe) | `qse/exchange/ws.py` |
| 4 | Data Normalization | `qse/data/normalize.py`, `bars.py`, `flow.py` |
| 5 | Market Structure Engine | `qse/analysis/structure.py`, `swings.py` |
| 6 | Liquidity Engine | `qse/analysis/liquidity.py` |
| 7 | Order Flow Engine | `qse/analysis/order_flow.py`, `qse/data/order_book.py` |
| 8 | Volume Profile Engine | `qse/analysis/volume_profile.py` |
| 9 | Technical Analysis Engine (artımlı) | `qse/analysis/indicators.py` |
| 10 | Pattern Recognition Engine | `qse/analysis/patterns.py` |
| 11 | Market Regime Engine | `qse/analysis/regime.py` |
| 12 | Multi-Timeframe Engine | `qse/analysis/mtf.py` |
| 13 | Strategy Engine (LONG ║ SHORT) | `qse/strategy/engines.py`, `library.py`, `base.py` |
| 14 | Entry Optimization Engine | `qse/planning/entry.py` |
| 15 | Stop Loss Engine | `qse/planning/stop.py` |
| 16 | Take Profit Engine | `qse/planning/targets.py` |
| 17 | Risk Engine (maliyet, EV, olasılık) | `qse/planning/risk.py`, `costs.py` |
| 18 | Scoring Engine + Fatal gates + Adaptif eşik | `qse/scoring/*` |
| 19 | Signal State Manager | `qse/signals/state.py`, `lifecycle.py`, `manager.py` |
| 20 | Portfolio Correlation Manager | `qse/signals/portfolio.py` |
| 21 | Telegram Manager | `qse/notify/telegram.py`, `formatter.py` |
| 22 | Database Manager (SQLite WAL, atomik) | `qse/storage/database.py`, `serde.py` |
| 23 | Backtest Engine (+ walk-forward) | `qse/backtest/*` |
| 24 | Performance Analytics | `qse/analytics/*` |
| 25 | Health Monitoring | `qse/monitoring/health.py` |
| 26 | Configuration Manager | `qse/config.py` |
| + | 1m mikro teyit, piyasa riski, öğrenme/kalibrasyon/drift | `analysis/microstructure.py`, `analysis/market_risk.py`, `qse/learning/*` |

## Karar motoru

**Analiz.** Kırılımlar kapanış bazlıdır (fitil = sweep, kırılım değil) ve kırılan seviyeye uzaklık, gövde,
RVOL, gerçek taker delta, takip (follow-through), başarısızlık ve retest davranışıyla derecelendirilir.
BOS/CHoCH/MSS iç ve dış yapıda ayrı; range, sıkışma/genişleme, failed breakout, reclaim, acceptance/
rejection, trend yorgunluğu (RSI/CVD diverjansı, küçülen itki bacakları) hesaplanır. Likidite: swing/EQH/
EQL/PDH/PDL/seans/HTF havuzları, sweep (+reclaim, failed sweep), inducement, FVG/IFVG, likidite boşluğu,
tahmini likidasyon kümeleri. S/R motoru tüm kaynakları bölgelere kümeler; güç: kaynak çeşitliliği (kategori
başına azalan getiri), zaman dilimi, tepki sayısı ve büyüklüğü, güncellik, kırılım-retest polarite dönüşümü.

**12 strateji (her yön için bağımsız örnek):** liquidity sweep + reclaim / failed breakdown, CHoCH/MSS
retrace, breakout retest, trend pullback (EMA/VWAP, HL/LH), FVG continuation, absorption/exhaustion,
range reversal, compression/squeeze breakout, bull/bear flag-pennant, VWAP reclaim/rejection,
demand/supply (OB, breaker), formasyon kırılımları (double top/bottom, H&S, wedge, triangle, channel,
rounded, trendline). Her strateji kendi POI'sini, yapısal iptal seviyesini, tetikleyicisini, teyit
politikasını (REQUIRED/PREFERRED/NONE) ve geçerlilik süresini tanımlar. Rejim uyum tablosu stratejiyi
rejime göre ağırlıklandırır; güçlü trendde karşı-trend işlemler yapısal kayma (CHoCH/MSS) olmadan elenir.

**Giriş:** POI → konflüans ile daraltma (≤0.6 ATR) → stile göre tercih edilen fiyat (seviye önü, FVG CE,
OB proksimal, en güçlü konflüans) → canlı L2 duvarının önüne konumlama → alternatif (daha derin) giriş →
yürütme tipi. İlk engel yetersiz alan bırakıyorsa daha derin giriş denenir. Fiyat kaçtıysa sinyal
**yayınlanmaz**, retest beklenir.
**Stop:** yapısal iptal seviyesi + gürültü tamponu (ATR, medyan fitil, spread, stop slipajı); bitişik
S/R bölgesinin, likidite havuzunun ve yuvarlak sayının ötesine itilir; gürültü tabanından dar olamaz;
izin verilen azami mesafeyi aşan yapısal stop **işlemi reddeder** (stop genişletilip kötü R/R gizlenmez).
**Hedefler:** önündeki likidite havuzları, sert S/R bölgeleri (yapı/hacim/OB/likidite kategorisi), hedef
ipuçları (ölçülen hareket, range kenarı), tahmini likidasyon kümeleri. TP1 güçlü bir engelin *önüne*
konur, asla arkasına konmaz; erişim olasılığı (yansıma ilkesi, ATR-sigma, rejim kayması, aradaki engeller,
mıknatıs etkisi) hesaplanır; 1–3 hedef, zorla üçüncü hedef üretilmez.
**Risk:** maker/taker ücret, giriş/stop slipajı, funding → brüt/net R/R, TP1 net getiri, kısmi çıkışlı
EV (TP1→BE, TP2→TP1), PF tahmini, pozisyon büyüklüğü etkisi.

**Skor (0–100):** ağırlıklar Structure 20, Liquidity 15, Order Flow 20, Volume 10, MTF 10, Entry 10,
Momentum 5, R/R 10. Aynı bilgi (aynı `key`) bir kez sayılır, aynı ham özelliği kullanan kanıtlar
geometrik indirimle sayılır, korele grup çiftleri (structure/momentum, order_flow/volume) kısmen
indirgenir, tick verisi yoksa order-flow grubu tavanlanır. Her sinyalde katkı veren ve zayıflatan kanıtlar
listelenir. Notlar: A+ ≥82, A ≥72, B ≥ adaptif eşik (taban 60), C ≥50, altı REJECT. C/REJECT asla
gönderilmez.
**Fatal gate'ler (telafi edilemez):** veri boşluğu/bayatlığı, spread/hacim, imkânsız giriş, TP1 net R/R ve
net getiri tabanı, maliyet katı, yapısal stop yokluğu, makro olay, borsa/veri bozulması, aşırı BTC şoku
(korelasyonlu altcoinlerde), fiyatın stop ötesinde veya TP1'de olması. Kalibre olasılık modeli varken EV
de bir gate'tir.

## Sinyal yaşam döngüsü

`RAW_CANDIDATE → ANALYZING → SETUP_VALIDATED → ENTRY_ARMED → ENTRY_TRIGGERED → ENTRY_FILLED → TP1_HIT →
TP2_HIT → TP3_HIT/CLOSED`, alternatifler `INVALIDATED, EXPIRED, CANCELLED, MISSED, STOPPED, PARTIAL_EXIT`.
Geçişler doğrulanır (izinsiz geçiş = hata), her geçiş olay olarak SQLite'a atomik yazılır.

Spesifikasyondaki durum adlarının karşılığı (mevcut adlar, veritabanı ve restore uyumu için değiştirilmedi):

| Spesifikasyon | Bu sistemde |
|---|---|
| SETUP_DETECTED | `ANALYZING` → `SETUP_VALIDATED` (yayınlanmaz) |
| ARMED_ENTRY_ZONE | `ENTRY_ARMED` (fiyat bölgeye yaklaştı, Telegram'a gider) |
| LIMIT_ENTRY_SIGNAL | `ENTRY_TRIGGERED` (gerekli 1m teyit geldi) |
| ENTRY FILLED | `ENTRY_FILLED` (limitte trade-through şartıyla) |
| MANAGED_TRADE / TP1–TP3 | `TP1_HIT`, `TP2_HIT`, `TP3_HIT`, `PARTIAL_EXIT`, `CLOSED` |
| SL / INVALIDATED | `STOPPED`, `INVALIDATED`, `EXPIRED`, `CANCELLED`, `MISSED` |

- Kurulum doğrulanır ama **yayınlanmaz**; fiyat girişe yaklaşınca (arm mesafesi), limit seviyesinde değilken
  (anlık ters seçilim dolumu yok), retest gerekliliği yoksa ve gerekiyorsa 1m teyit (azami bekleme süreli)
  geldiğinde yayınlanır.
- 5m kapanışta yapısal iptal, ters MSS, rejim değişimi (uyum <0.3) bekleyen sinyali iptal eder; dolmuş
  pozisyonda ters MSS kârda %50 azaltma + BE, zararda çıkış.
- Aynı sembol/yönde daha güçlü kurulum (marj ≥8) dolmamış sinyalin yerini alır; ters yönde daha güçlü
  kurulum dolmamış sinyali iptal eder, dolmuş pozisyonu (A/A+) kapatır. Telegram mesajı **düzenlenir** ve
  önemli olaylar yanıt olarak bildirilir.
- Yeniden başlatmada aktif sinyaller DB'den geri yüklenir; sembolü TOP-20'den düşse bile takibi sürer.

## Telegram mesajı

```
🚀 QUANT SIGNAL — LONG
Symbol: #BTCUSDT          Timeframe: 5m
Market Regime: BULLISH TREND
Strategy: LIQUIDITY SWEEP + RECLAIM + MSS
Backtest record (dönem, tek başına test, maliyet dahil): n işlem · kazanç % · ort. R [GA] → PROVEN / NOT PROVEN
Quality Score: 74/100 (A)
Confidence: CALIBRATED (n=812, P(TP1)=55%)   |  veya: PRIOR — uncalibrated
📍 ENTRY PLAN  Preferred / Zone / Alternative / Execution / Trigger / Valid Until
🛑 STOP LOSS   fiyat (%, ATR) · Structural Invalidation · Basis · Sizing
🎯 TAKE PROFIT TP1..TP3 (%, brüt R, gerekçe) · Net R/R · Exits · Expected Value
📊 MARKET EVIDENCE / ⚖️ RISKS / ⚠️ INVALIDATION · Signal ID · Generated At
```
Gerçek arşiv verisinden pipeline'ın ürettiği bir örnek: [`docs/sample_signal.txt`](docs/sample_signal.txt); biçim testleri `tests/test_notify_storage.py`. Model kalibre değilken EV
gösterilmez ("n/a until the model is calibrated") ve güven "PRIOR — uncalibrated" yazılır.

Ek satırlar (2026-12):
- **Strateji karnesi**: her mesajda o stratejinin tek başına 4 aylık backtest sonucu (`qse/notify/strategy_record.py`,
  `tools/strategy_study.py --write-record` ile üretilir, elle yazılmaz). Ön-kayıtlı kriteri geçmeyen ya da hiç
  ölçülmemiş strateji başlıkta `⚠️ UNPROVEN STRATEGY … observation only` uyarısı alır.
- **Gözlem sinyalleri gönderilmez (2026-12-07).** "observation only, not a trade candidate" etiketi alan bir 5m
  sinyali Telegram'a gitmez: stratejisi ön-kayıtlı testi geçmemişse (UNPROVEN) ya da kalibre modelde EV < 0 ise
  (NEGATIVE EXPECTED VALUE). Böyle sinyaller yalnızca takip edilir ve SQLite'a gölge kayıt olarak yazılır.
  - Karar ve mesajdaki uyarılar aynı kuraldan gelir (`observation_reasons`).
  - Bu kural `planning.risk.min_ev_r` ile EV filtresi kapatılmış olsa bile geçerlidir.
  - Yine de görmek isteyen `telegram.send_observations: true` yapar; sinyaller o zaman uyarılarla gelir.
  - Bugünkü karneye göre hiçbir 5m strateji kanıtlı değildir, bu yüzden varsayılan ayarla 5m sinyali
    **gönderilmez**. Telegram'a yalnızca 4h swing sinyalleri gider.
- `telegram.unproven_policy`: yalnızca `send_observations: true` iken anlamlıdır. `mark` kanıtsız stratejiyi uyarıyla
  gönderir, `suppress` onu yine göndermez.
- **Max leverage satırı**: likidasyon fiyatının stoptan önce gelmemesi için izole marjinde kullanılabilecek en yüksek
  kaldıraç.
  - Hesap: likidasyon mesafesi yaklaşık 1/kaldıraç − bakım marjı. Bu mesafe, giriş bölgesinin en kötü
    ucundan ölçülen stop mesafesinin en az 1,5 katı olmalıdır.
  - Ayarlar: `planning.risk.maintenance_margin_rate`, `liquidation_buffer`, üst sınır `max_leverage_display`.
  - Pozisyon riske göre boyutlanırsa (risk ÷ stop mesafesi) stopta kaybedilen tutar kaldıraçtan bağımsızdır.
    Fazla kaldıraç yalnızca stoptan önce likidasyon riskini ekler.
- **Book at publication**: yayın anındaki gerçek en iyi bid/ask ve spread (yalnız ≤15 sn tazeyse; yoksa satır hiç
  yazılmaz, uydurulmaz).

## Kurulum ve çalıştırma

Gereksinim: Python ≥ 3.11 (3.11 ve 3.13 ile test edildi) + `numpy`; Binance'e erişimi olan bir ağ (bazı
bölgeler/bulut IP'leri HTTP 451 alır). Geliştirme/test için `pip install -r requirements-dev.txt`.

```bash
pip install -r requirements.txt
cp .env.example .env                       # TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
cp config/config.example.yaml config/config.yaml   # isteğe bağlı; varsayılanlar koddadır
cp config/events.example.yaml config/events.yaml   # makro olay takvimi

# 1) Gerçek arşiv verisiyle backtest + walk-forward + kalibrasyon (önerilen ilk adım)
python main.py backtest --start 2026-10-01 --end 2026-11-25 --out reports/run1
#    --symbols BTCUSDT,ETHUSDT,...  ile sabit evren; varsayılan: hayatta kalma yanlılığı kontrollü arşiv TOP havuzu

# 2) Canlı motor (yalnızca sinyal; emir göndermez)
python main.py --config config/config.yaml live
#    sağlık:  curl http://127.0.0.1:8787/health

# Diğer
python main.py scan                         # tek seferlik TOP-N taraması
python main.py swing-scan                   # tek seferlik 4h swing taraması (sinyaller + izleme listesi)
python main.py report --records reports/run1/records.jsonl.gz --start ... --end ... --out reports/run1b
python main.py model list | rollback | activate <version> | prior
pytest -q                                   # testler
```

Kimlik bilgileri `.env` yerine çalışma klasöründeki `secrets.json` dosyasında da tutulabilir
(örnek: [`secrets.example.json`](secrets.example.json)). Okuma sırası: ortam değişkeni > `secrets.json` > `.env`.
Config dosyasına yazılmış bir değer hepsinden önce gelir. `secrets.json` içindeki tanımadığı anahtarlar
(ör. `BINANCE_API_SECRET`) yüklenmez. Menüdeki **Telegram ayarları**, `secrets.json` varsa yeni değerleri oraya yazar.
Mevcut bir projeden geçiş yapıyorsanız API anahtarlarınızı, token ve chat ID'lerinizi `.env` içinde tutun;
motor bunları **değiştirmez**, diske geri yazmaz ve loglarda maskeler (`safe_dump`, log maskesi).
Önerilen işletim: systemd/pm2 altında `Restart=always`; WAL modlu SQLite `data/qse.sqlite3`; dönen loglar
`logs/qse.log`. Telegram yalnızca geçerli sinyalleri alır; operasyon uyarıları için ayrı `TELEGRAM_ADMIN_CHAT_ID`
kullanılabilir.

### Tek dosya sürümü (`stp1.py`) — bilgisayar ve Android (Pydroid 3)

Sistemin tamamı tek bir dosya olarak da gelir: [`stp1.py`](stp1.py) (~13.7k satır). Paketle aynı kod ve
komutlar; **zorunlu tek bağımlılık `numpy`** (pydantic/aiohttp gerekmez; `websockets`, `PyYAML`, `certifi`,
`orjson` yüklüyse otomatik kullanılır, yoksa yerleşik standart kütüphane karşılıkları devreye girer).
Doğrulanmış kalibrasyon modeli dosyanın **içine gömülüdür**. Argümansız çalıştırılırsa Türkçe menü açılır.

**Android / Pydroid 3:**
1. Play Store'dan **Pydroid 3**'ü kurun. Menü → **Pip** → `numpy` yazıp kurun (önerilen ekler: `websockets`,
   `certifi`).
2. `stp1.py`'yi telefonda bir klasöre koyun (ör. `Documents/qse/`) ve Pydroid'de açıp **▶ Çalıştır**'a basın.
3. Token ve chat id'yi iki yoldan biriyle verin:
   - `secrets.json` dosyasını `stp1.py` ile aynı klasöre koyun. Menü üst satırında "Telegram: ayarlı (secrets.json)" görünür.
   - Ya da menüden **3) Telegram ayarları**'nı seçip bot token'ını girin. Chat ID otomatik bulunur ve değerler kaydedilir:
     `secrets.json` varsa oraya, yoksa `.env`'e. Ardından test mesajı gönderilir.
4. **2) Bağlantı testi** ile Binance erişimini ve TOP-20 listesini doğrulayın, sonra **1) Canlı motor**.
5. Android'de Pydroid için pil optimizasyonunu kapatın ve ekranı açık tutun; aksi halde sistem uygulamayı
   arka planda durdurabilir. Telefonda backtest tek çekirdekte sıralı çalışır (Android'de multiprocessing yok).

**Hareketli coinler (en çok yükselen / düşen) ve mobil mod:**
- Tarayıcı, kaliteli TOP-N listesine **ek olarak** 24 saatte en çok yükselen/düşen coinlerden `movers_n`
  (varsayılan 8) tanesini de analiz eder. Şartlar: |24s değişim| ≥ `movers_min_change_pct` (%5), 24s hacim
  ≥ `movers_min_quote_volume` (20M USDT), spread ≤ `movers_max_spread_bps` (12 bps), ±%0.5 bant derinliği
  ≥ `movers_min_book_depth_usd` (25k), 15m ATR% ≤ `movers_max_atr_pct_15m` (12) ve en az 3 günlük listeleme.
  Bu coinler aynı analiz/skor/kapı zincirinden geçer (yalnızca likidite kapısı mover eşiklerini kullanır);
  Telegram mesajında **"⚡ TOP MOVER: 24h +x% — high volatility"** uyarısı çıkar. Yönü `movers_direction`
  (`both` / `gainers` / `losers`) ile seçin, `movers_n: 0` kapatır. Tarama çıktısında `MOVERS (24h)` ve
  alınmayanlar nedenleriyle (`Movers not taken`) listelenir.
- Bu grup backtest'te **doğrulanmamıştır** (backtest evreni günlük TOP-N'dir). Aşırı yükselmiş coinlerde
  ani geri dönüş ve kayma riski yüksektir; pozisyonu küçük tutun.
- Telefonda (`binance.lite_streams: auto` → Android'de açık) sembol başına `bookTicker` akışı açılmaz, en
  iyi alış/satış yerel L2 defterinden alınır ve derinlik farkları 500 ms'de bir gelir: veri trafiği ve
  işlemci yükü belirgin azalır, daha fazla sembol izlenebilir.

**Bilgisayar:**

```bash
pip install numpy websockets certifi        # yalnızca numpy zorunlu
python stp1.py                               # menü (Telegram kurulumu, canlı motor, tarama, backtest)
python stp1.py live | scan | swing-scan | setup | test-telegram | model list
python stp1.py backtest --start 2026-10-01 --end 2026-11-25 --out reports/run1
```

Program dosyanın bulunduğu klasörde çalışır (`--home` ile değiştirilebilir): `.env`, `config/`, `models/`
oradan okunur; `data/` (SQLite), `logs/`, `reports/`, `data_cache/` oraya yazılır. Telefonda kısa bir backtest
çalıştırmak gömülü modeli **değiştirmez** (daha az veriyle eğitilmiş model otomatik aktive edilmez).

`stp1.py` **otomatik üretilir**; doğruluk kaynağı `qse/` paketidir. Pakette değişiklik yaptıktan sonra
`python tools/build_single_file.py` ile yeniden üretin (`--check` eski kalmışsa hata verir). Testler tek
dosyanın güncel olduğunu, gerçek veride paketle **birebir aynı** planları ürettiğini, kendi başına (boş
klasörde, gömülü modelle) çalıştığını, CLI'nin, kalıcılığın ve yerleşik WebSocket istemcisiyle canlı uçtan uca
akışın çalıştığını doğrular; test paketi ayrıca **Python 3.11 + numpy 1.26, pydantic/aiohttp/websockets/
PyYAML olmadan** da koşturuldu (Pydroid koşulları).

## Backtest metodolojisi

- **Veri:** data.binance.vision (gerçek Binance arşivi): 1m/5m/15m/1h/4h kline (yerel, yeniden
  örnekleme yok), 5m metrics (OI, L/S), funding, isteğe bağlı bookDepth.
- **Lookahead yok:** barlar kapanış zamanı sırasıyla oynatılır; HTF barı yalnızca kapandıktan sonra
  görünür; metrics bir periyot gecikmeli serbest bırakılır; günlük TOP-N **önceki günün** istatistiklerinden.
- **Survivorship:** havuz, S3 listesindeki *tüm* sembollerden (sonradan delist olanlar dahil) önceki ayın
  hacmine göre seçilir.
- **Gerçekçi dolum:** LIMIT için 1 tick / 0.5 bps **trade-through** şartı; yayın anında limit seviyesine
  dayanmış fiyatla yayın yapılmaz; MARKET bir sonraki 1m açılış + slipaj.
- **Maliyetler:** maker %0.02, taker %0.05, stop slipajı (ATR1m tabanlı), giriş slipajı, funding
  (mevcutsa).
- **Aynı mumda TP ve SL:** 1m alt zaman dilimiyle çözülür; 1m barda da belirsizse iki yol da simüle edilir,
  **kötü olan** sonuç alınır.
- **Faz 2 (portföy):** eşik, aynı sembol dedup, ters sinyal, cooldown, eşzamanlı sinyal limiti,
  korelasyon ağırlıklı maruziyet, günlük zarar limiti, ardışık kayıp kısıtlaması.
- **Walk-forward:** 10 gün eğitim / 5 gün test kayan pencereler; eşik, min net R/R ve EV gate'i eğitimde
  (asgari işlem sayısıyla, `beklenti·√n` amacıyla) seçilir, test penceresinde değiştirilmeden uygulanır;
  **yalnızca OOS sonuçları** sistemin beklenen performansı olarak raporlanır. Kalibrasyon modeli de
  yalnızca eğitim penceresinde *kapanmış* sonuçlarla eğitilir ve OOS'ta prior'ı geçemezse kullanılmaz.

## Öğrenme, kalibrasyon, drift ve rollback

- Meta-model: L2 düzenlemeli lojistik regresyon; hedef "TP1 stoptan önce"; yapısal prior
  (`R/(R+D)`, kayma yok) offset olarak girer, model yalnızca **prior üzerindeki kaldıracı** öğrenir.
  TP2|TP1, TP3|TP2 için strateji bazında Beta-binomial büzülmeli kaldıraçlar.
- Versiyonlama: `models/calibration-<ver>.json` + `models/registry.json`; doğrulama (Brier/AUC, holdout)
  geçmezse model **aktive edilmez**. `python main.py model rollback` ile geri alma.
- Canlı drift: strateji başına ve global tek-yönlü CUSUM (`p_tahmin − y`); alarm ⇒ otomatik rollback +
  ops uyarısı. Yetersiz örneklemle karar verilmez (`min_samples`).
- Adaptif eşik: rejim/volatilite ayarı, yön ofseti, günlük sinyal hedefi (25–40) bandına göre ±3 puanı
  aşmayan frekans ayarı, ardışık kayıp kısıtlaması. Parametreler başarısız işlem sonrası rastgele değişmez.

## Test sonuçları

`pytest -q` — bkz. aşağıdaki son çalıştırma özeti (bu bölüm her sürümde güncellenir).

```
$ pytest -q
.....................................................................    [100%]
69 passed in 62.35s          (Python 3.13, 4 vCPU; Python 3.11 + yalnızca numpy: 64 passed, 2 skipped — pandas gerektiren karşılaştırmalar)
```

Kapsam: indikatörlerin pandas referansıyla birebir doğrulanması; bar tamponu (boşluk/sıra/geçersiz bar
reddi, mutlak indeksler, lookahead-free HTF erişimi); swing/BOS/CHoCH/sweep/FVG sentetik senaryolar;
order book snapshot+diff senkronu, `pu` uyuşmazlığında resync, duvarın çekilmesi/tüketilmesi; aggTrade
akışı ile vektörize üretici eşitliği ve id boşluğu tespiti; durum makinesi (trade-through dolum, BE,
belirsiz barda kötü yol, MISSED, EXPIRED, short ayna, yayın kuralları); skor dedupe/korelasyon; EV;
lojistik model; CUSUM; gerçek veride pipeline değişmezleri (stop iptal seviyesinin ötesinde, hedef sırası,
net<brüt R/R, TP1 sert engelin ötesinde değil); Telegram biçimi ve HTML kaçışı; SQLite kalıcılık +
yeniden başlatma kurtarma; Faz 2 portföy kuralları; **canlı uçtan uca test**: yerel sahte Binance
(gerçek arşiv kline'larını REST + yönlendirmeli WS üzerinden oynatır, sıra boşluğu enjekte eder) ve sahte
Telegram ile `LiveApp`'in tam çalıştırılması; **4h swing modu**: canlı kuralın araştırma koduyla aynı mumlarda
aynı stopla tetiklenmesi, TP1 → başa baş → TP2 / önce stop / boşlukta açılış fiyatı / süre sonu, mesaj biçimi,
tarama → yayın → takip → yeniden başlatmada geri yükleme.

## 5m strateji spesifikasyonu: mimari ve eksikler

Bu bölüm 5m/15m/1m altcoin sinyal spesifikasyonunun (harmonikler, klasik formasyonlar, likidite, yapı, order
flow, giriş/SL/TP motorları, 100 puanlık skor, bağımsız strateji testi) mevcut mimariyle karşılaştırmasıdır.
Mimari yıkılmadı; eksik parçalar mevcut katmanlara eklendi.

**Akış:** Binance REST/WS → `qse/data` (5m/15m/1m bar, aggTrade, bookTicker, L2) → `ContextBuilder`
(yapı, likidite, order flow, formasyonlar, **harmonikler**, rejim, MTF) → `qse/strategy/library.py` (kurulumlar)
→ giriş / stop / TP / risk planlama → 100 puanlık skor (A/B/C) → `SignalPipeline` → `SignalManager`
(durum makinesi, Telegram, SQLite). Backtest aynı `ContextBuilder` + `SignalPipeline` kodunu arşiv verisinde oynatır.

| Spesifikasyon | Önceki durum | Bu turda |
|---|---|---|
| Harmonik Bat, Alt Bat, Gartley, Butterfly, Crab, Deep Crab, AB=CD | yoktu | `qse/analysis/harmonics.py`: yeniden çizmeyen (non-repainting) pivotlar, Carney oranları, PRZ, geçersizlik seviyesi, **kapanışla dönüş teyidi** (D noktası tek başına sinyal değildir); 5m ve 15m |
| Bat/ABCD öncelikli, Butterfly/Crab koşullu, Gartley ayrı | – | 4 ayrı strateji: `harmonic_bat`, `harmonic_abcd`, `harmonic_gartley`, `harmonic_butterfly_crab`; her biri ayrı test edildi |
| Hikkake | yoktu | `patterns.py` (inside bar → sahte kırılım → 3 bar içinde ters taraftan kapanış) + `hikkake` stratejisi |
| Bayrak, üçgen, kama, OBO, ikili tepe/dip, range/squeeze kırılımı, trend çizgisi | vardı | değişmedi |
| Likidite süpürme + reclaim + MSS | vardı | etikete `+ MSS` / `+ CHOCH` eklendi (ayrı ölçülebilsin diye) |
| Kırılım + retest + order flow | vardı | etikete `+ ORDER FLOW` eklendi (delta ≥ %10 ya da agresif taraf aynı yönde) |
| Order flow: delta, CVD uyumsuzluğu, absorpsiyon, agresif taraf | vardı (canlıda + L2 duvar/dengesizlik) | harmonik PRZ'de kanıt olarak kullanılıyor |
| Stratejileri **birbirinden bağımsız** test etme | yoktu (stratejiler birbirini eliyordu) | `backtest.independent_strategies` + `tools/strategy_study.py` |
| Telegram: giriş bölgesi, ideal giriş, SL, TP1–3, TP başına R/R, teyit, geçersizlik, güncellemeler | vardı | strateji karnesi satırı, kanıtsız strateji uyarısı, yayın anı bid/ask |
| SQLite, async, rate limit, durum makinesi | vardı | durum adları eşlemesi: [Sinyal yaşam döngüsü](#sinyal-yaşam-döngüsü) |

**Veri olmadığı için yapılmayan / sahte değerle doldurulmayan:**
- Binance arşivinde **L2 emir defteri ve tick geçmişi yok**. Duvar, dengesizlik, spoofing ve footprint kanıtları
  yalnızca canlıda var; backtest'te ölçülemedi. Backtest order flow'u kline taker-buy hacminden (gerçek, bar düzeyi) gelir.
- **Likidasyon ısı haritası** Binance'te yok; likidasyon kümeleri OI + kaldıraç varsayımıyla tahmindir ve öyle etiketlenir.
- **Günde 25–40 sinyal hedefi** kota olarak uygulanmadı (spesifikasyon da kota değil diyor). Gerçek sayılar ölçüldü (aşağıda).
- Formasyon başarı oranları yazılmadı; mesajdaki karne satırı yalnızca ölçülen backtest sonucunu gösterir.

## Performans ölçüm raporu

### En güncel: 4 saatlik swing modu (1h/4h araştırması, 2024–2026) — önce bunu okuyun

5m sinyallerinin maliyet sonrası avantajı yok (aşağıdaki 4 aylık test). Bu yüzden 1h ve 4h zaman dilimleri
33 aylık Binance arşiv verisiyle test edildi:
- **Evren:** her ay, önceki ayın hacmine göre ilk 60 USDT vadeli kontrat (listeden çıkan coinler dahil).
- **Maliyet:** komisyon, kayma ve fonlama dahil.
- **Kurallar:** 24 kural 2025'te denendi, ön-kayıttan sonra 2026'da test edildi, 2024 ayrıca kontrol edildi.

Tam rapor: [`reports/swing_study/swing_study.md`](reports/swing_study/swing_study.md).

**Tutan tek kural (4h, yalnızca SHORT):**
- **Koşul:** düşüş trendi (EMA50 < EMA200 ve kapanış < EMA200) içindeki tepki yükselişinin sonu: RSI14 60'ın
  üstündeyken 4h kapanışında 60'a veya altına iniyor.
- **Giriş:** piyasa fiyatından, hemen.
- **Stop:** son 3 mumun tepesi + 0,5 ATR (0,8–3 ATR arası, ortalama fiyatın %6–8'i).
- **TP1:** 1R. Pozisyonun %50'si kapanır, stop başa başa çekilir.
- **TP2:** 2,5R.
- **Süre sınırı:** 10 gün.

| Sinyal başına ortalama | 2024 | 2025 | 2026 (Oca–Kas) |
|---|---:|---:|---:|
| Kural (short) | −0,01R | **+0,17R** | **+0,19R** |
| Rastgele giriş, aynı trend ve çıkışlar (kontrol) | −0,06R | −0,00R | +0,00R |
| Aynı kural, LONG tarafı | −0,18R | −0,17R | −0,12R |
| Kazanan sinyal oranı | %50 | %57 | %60 |
| Aynı anda en fazla 10 sinyal alınırsa | +0,01R | +0,07R | +0,07R |
| ↳ en kötü düşüş (R) | 42R | 48R | 33R |

**Dürüst yorum:**
- Kural, altcoinler düşüş trendindeyken para kazandırdı.
- 2024'ün altcoin yükselişinde kazandırmadı; zarar da etmedi.
- Long tarafı ve tüm 1h kuralları her yıl zarar etti.
- Kırılım (breakout) kuralı 2025'te iyiydi ama 2026'da tutmadı.
- Short-only seçimi 2025–2026 sonuçları görüldükten sonra yapıldı. Tek bağımsız testi 2024 ve orada sonuç düz.
- Sinyaller kümeleniyor: altcoinler birlikte düştüğünde aynı anda çok sinyal geliyor. Bu yüzden canlı modda
  aynı anda en fazla 10 açık sinyal var ve önerilen risk **sinyal başına hesabın %0,25'i**. 10 açık
  sinyal toplam %2,5 risk demek; tarihsel 48R'lik düşüş hesabın yaklaşık %12'sine denk geliyor.
- Hiçbir başarı oranı garanti edilmez.

**Kullanım:**
- **Varsayılan:** `swing.enabled: true`. Canlı motor her 4h kapanışından 20 sn sonra hacimce ilk 60
  coini tarar ve sinyal varsa Telegram'a **"🌊 SWING SIGNAL — SHORT (4h)"** mesajı gönderir.
- **Takip:** sinyal 1 dakikalık mumlarla izlenir. TP1, başa baş stop, TP2, stop ve süre sonu bildirimleri
  ana mesaja yanıt olarak gelir.
- **Yeniden başlatma:** açık sinyaller SQLite'ta saklanır ve kaldığı yerden devam eder.
- **Tek seferlik tarama:** `python stp1.py swing-scan` ya da menüde **7)**. Bu tarama Telegram'a göndermez.
  Son kapanan 4h mumundaki sinyalleri, izleme listesini (düşüş trendi + RSI > 60, yani bir sonraki
  adaylar) ve piyasa genişliğini yazar.
- **Ayarlar:** `swing.max_open`, `swing.risk_pct`, `swing.direction` (`short` / `long` / `both`;
  long önerilmez), `swing.enabled: false` (kapatır).
- **Uyarı:** stopu genişletmeyin.
- **Doğrulama:** canlı kural araştırma koduyla aynı mumlarda, aynı stopla tetikleniyor. Bunu
  `tests/test_swing.py` doğruluyor. Araştırmayı yeniden üretmek için `tools/swing/` içindeki betikleri kullanın.

### 5m stratejileri tek tek test edildi (2026-12, harmonikler ve Hikkake dahil)

Spesifikasyonun istediği gibi her strateji **tek başına** test edildi: kendi sinyal yuvası, kendi portföy
oynatması, diğer stratejilerle çakışma çözümü yok. Kurallar ve harmonik oranları sonuçlardan önce sabitlendi;
geçme kriterleri sonuçlar görülmeden yazılıp commit'lendi
([`reports/strategy_study/preregistration.md`](reports/strategy_study/preregistration.md)).

- **Dönem:** 2026-08-01 → 2026-11-25 (116 gün), Binance USDT-M arşivi. Havuz 30 sembol, her gün önceki günün
  verisine göre ilk 20 (listeden çıkanlar dahil).
- **Maliyet:** komisyon, kayma, fonlama; limit dolumu için fiyatın seviyeyi geçmesi şartı; bar içinde önce stop varsayımı.
- **Kayıt:** 113.527 aday. Tam rapor: [`reports/strategy_study/strategy_study.md`](reports/strategy_study/strategy_study.md)
  (yön, rejim, volatilite, dönem yarıları ve etiket kırılımları dahil).
- **Kriter:** ≥100 dolan işlem, ortalama R > 0, gün kümeli %95 GA alt sınırı > −0,05R, iki yarı da > 0,
  B+ eşiğindeki alt küme −0,05R'den kötü değil.

| Strateji (tek başına, tüm adaylar) | dolan işlem | kazanç | ort. R | %95 GA | sinyal/gün | kanıtlandı mı |
|---|---:|---:|---:|---|---:|---|
| 1. Liquidity sweep + reclaim (+MSS) | 2176 | %45 | −0,120 | [−0,156, −0,085] | 28,3 | hayır |
| 2. Breakout + retest (+order flow) | 1256 | %45 | −0,093 | [−0,140, −0,048] | 16,0 | hayır |
| 3a. Harmonik Bat / Alt Bat | 5 | %60 | +0,310 | – | 0,04 | hayır (örneklem çok küçük) |
| 3b. Harmonik AB=CD | 41 | %39 | −0,131 | [−0,354, +0,084] | 0,4 | hayır |
| 3c. Harmonik Gartley | 7 | %57 | −0,081 | – | 0,06 | hayır (örneklem çok küçük) |
| 3d. Butterfly / Crab / Deep Crab | 3 | %33 | −0,032 | – | 0,03 | hayır (örneklem çok küçük) |
| Bayrak devamı | 624 | %47 | −0,047 | [−0,134, +0,044] | 8,8 | hayır |
| Hikkake | 1185 | %45 | −0,133 | [−0,189, −0,075] | 15,1 | hayır |
| Hepsi birlikte (sembol/yön başına tek sinyal) | 5733 | %45 | −0,106 | [−0,131, −0,083] | 76,5 | – |
| Hepsi birlikte, B+ eşiği | 1610 | %41 | −0,114 | [−0,160, −0,070] | 21,4 | – |

**Sonuç: hiçbir 5m stratejisi kriterleri geçmedi.** Kanıtlanmış strateji olmadığı için birleştirilecek bir şey
yok; spesifikasyondaki "sadece kanıtlananları birleştir" kuralı bu yüzden boş küme verdi.
- Diğer 9 stratejinin hepsi de negatif (−0,064R ile −0,164R arası). Tablo raporda.
- `+ MSS` ve `+ ORDER FLOW` etiketleri ayrı ölçüldü. MSS'li süpürmeler 4 ayda toplam 10 dolan işlem; karar verilemez.
  `+ ORDER FLOW` ekli retestler eksiz retestlerden **daha kötü** (−0,13R / −0,09R'ye karşı −0,05R / +0,004R).
- Harmonik formasyonlar ders kitabı oranlarıyla 5m/15m'de çok seyrek: 4 ayda 30 sembolde toplam 56 işlem.
  Bat'in +0,31R'si 5 işlemdir, istatistiksel anlamı yoktur.
- Dolan işlem başına maliyet: giriş ~0,05R, TP1'e kadar gidiş-dönüş 0,20–0,27R. 5m stoplar dar olduğu için
  komisyon R'nin büyük kısmını yiyor.
- Telegram mesajındaki karne satırı bu sonuçları gösterir (`qse/notify/strategy_record.py`, elle yazılmaz).
  Kanıtsız stratejinin sinyali varsayılan olarak **gönderilmez**; yalnızca izlenir ve SQLite'a yazılır.
  `telegram.send_observations: true` ile **⚠️ UNPROVEN STRATEGY** başlığıyla gönderilir.
- Ölçülmüş tek (küçük) avantaj hâlâ yukarıdaki **4h swing short** modudur.

Yeniden üretmek için:
```
python tools/strategy_study.py --start 2026-08-01 --end 2026-11-25 --out reports/strategy_study --workers 4
python tools/strategy_study.py --records reports/strategy_study/records.jsonl.gz --start 2026-08-01 --end 2026-11-25 \
    --out reports/strategy_study --write-record   # yalnız faz 2 + karne dosyası
```

### Güncel sonuç: 4 aylık test (2026-08-01 → 2026-11-25) — 5m motoru

Tam rapor: [`reports/wf_v2/report.md`](reports/wf_v2/report.md), modelin görmediği dönemde EV kapısı testi
[`reports/wf_v2/ev_oos.md`](reports/wf_v2/ev_oos.md), kalibrasyon ve maliyet teşhisleri
[`reports/wf_v2/diagnostics.md`](reports/wf_v2/diagnostics.md). Yeniden üretmek için:
`python main.py backtest --start 2026-08-01 --end 2026-11-25 --out reports/wf_v2` ve
`python tools/ev_oos.py --records reports/wf_v2/records.jsonl.gz --start 2026-08-01 --end 2026-11-25`.

Kapsam: 30 sembollük havuz, 164.844 aday, 64.463 dolmuş aday işlem (Faz 1, ~30 dk / 4 çekirdek).

| Politika (yalnızca modelin görmediği dönem) | Dolan işlem | /gün | Beklenti (R/işlem) | 95% GA |
|---|---|---|---|---|
| Walk-forward, parametre aramalı | 655 | — | **−0.120** | [−0.204, −0.043] |
| Canlı politika (eşik + kalibre EV kapısı) | 1.978 | — | **−0.155** | [−0.198, −0.110] |
| Haftalık yeniden eğitim, EV kapısı yok | 2.021 | 22.7 | **−0.170** | [−0.212, −0.130] |
| … EV ≥ −0.10 | 237 | 2.7 | −0.195 | [−0.311, −0.073] |
| … EV ≥ −0.05 | 56 | 0.6 | −0.211 | [−0.470, +0.055] |
| … EV ≥ 0 | 9 | 0.1 | −0.056 | [−0.616, +0.530] |
| Tam dönem, varsayılan eşik, **maliyet kapısı yok** | 2.672 | 23 | −0.169 | [−0.204, −0.134] |
| Tam dönem, varsayılan eşik, **yeni maliyet kapısı (%8)** | 1.535 | 13 | −0.119 | [−0.165, −0.069] |

**Dürüst sonuç:**
- 8 haftalık testte görülen "EV ≥ 0 alt kümesi pozitif" bulgusu 4 ayda **tekrarlanmadı**. Uzun
  modelin-görmediği dönemde hiçbir EV eşiği pozitif beklenti üretmedi. Model, adayları kütlede doğru
  sıralıyor (tahmin edilen ve gerçekleşen EV kovaları monoton), fakat en üst kovada aşırı iyimser
  (tahmini TP1 %54, gerçekleşen %40).
- Komisyon öncesi (brüt) beklenti de yaklaşık **−0.11R**: girişlerin 5m'de maliyetten bağımsız bir
  avantajı ölçülemedi; maliyetler (ortalama 0.10R) kaybı büyütüyor. Maliyet/risk oranı yükseldikçe
  (dar stop) sonuç her iki yarıda da monoton kötüleşiyor → yeni varsayılan kapı
  `planning.risk.max_cost_to_risk: 0.08` (komisyon+giriş kayması riskin %8'ini aşarsa sinyal yok).
  Kaybı ~%30 azaltır; **beklentiyi pozitife çevirmez.**
- Yeni kalibrasyon modeli (`models/calibration-20261203-171802.json`, 50.326 işlemle eğitildi, holdout
  Brier 0.2333 < prior 0.2353) aktive edildi ve `stp1.py`'ye gömüldü. Daha muhafazakâr: EV ≥ 0 sinyal
  sayısı günde ~0.1–0.4.
- **Bu kanıtlarla sinyalleri gerçek parayla işlem için kullanmak önerilmez.** Sistem bir araştırma /
  izleme aracıdır; kâr iddiası yoktur. Telegram'da EV ≥ 0 sinyaller artık "✅ Positive" yerine
  "ℹ️ Model EV … (estimate only — an edge is not proven out-of-sample)" olarak işaretlenir.

**TRUMPUSDT incelemesinde bulunan ve düzeltilen analiz hataları** (aynı 8 hafta, aynı 30 sembol, önceki
sürümle karşılaştırma: aday beklentisi −0.177→−0.161R, portföy −0.124→−0.116R, TP1 %35.4→%39.2,
tam stop %57.6→%54.9):
1. Hedefler, fiyatın az önce yaptığı **taze tepe/dibi** (son 4 saatin ve günün en yüksek/düşüğü) engel
   saymıyordu → TP1 artık bu seviyelerin önünde (`planning.targets.extreme_strength`).
2. Mesajdaki "+ 1m confirmation" ifadesi yanıltıcıydı (dinlenen limit emir onay beklemez) → giriş tetik
   metni düzeltildi.
3. INVALIDATION satırı girişten sonra da geçerliymiş gibi okunuyordu → "Before entry: …" ve
   "After entry: the stop … manages the risk (do not widen it)" olarak ikiye ayrıldı.
4. "Girişten sonra 5m kapanış invalidation'ın ötesindeyse piyasadan çık" kuralı test edildi ve **daha kötü**
   bulundu (eşli fark −0.048R [−0.074, −0.022]) → `planning.risk.exit_on_invalidation_close: false`.

### Trend takibi çalışması: "yükselişin başında gir, dönüşte çık" (5m)

Soru: grafikte geriye bakınca belirgin görünen yükseliş/düşüşleri algoritma başında yakalayıp sonuna kadar
sürebilir mi? Rapor: [`reports/trend_study/trend_study.md`](reports/trend_study/trend_study.md), araç:
`tools/trend_study/`. Aynı 4 ay; 30 sembollük havuz ve **önceki gün ±%10 hareket eden tüm coinler**
(452 sembol, TRUMP tipi, ileriye bakmadan seçildi). Kural: N barlık kırılım (1–4 saat), isteğe bağlı hacim
patlaması ve 24 saatlik hareket yönü şartı, k×ATR takip eden stop, en fazla 24 saat; maliyet işlem başına
%0.08/taraf. Karşılaştırma: aynı çıkışlı **rastgele** girişler.

| Evren | Varyant sayısı | Net R/işlem (aralık) | Maliyet öncesi R | Rastgele giriş (net) |
|---|---|---|---|---|
| Havuz (BTC, ETH, SOL …) | 16 | −0.37 … −0.09 | −0.02 … +0.03 | −0.38 … −0.04 |
| Hareketli coinler | 16 | −0.15 … −0.09 | −0.04 … −0.01 | −0.13 … −0.06 |

32 varyantın **tamamı** maliyet sonrası negatif, her iki yarıda da; hiçbiri rastgele girişten iyi değil.
Maliyet öncesi sonuç ≈ 0: 5m'de kırılım anı, hareketin devam edip etmeyeceği hakkında ölçülebilir bilgi
taşımıyor. "Hareketin tamamını yakalayan" ≥3R işlemler işlemlerin yalnızca %1.4–2.2'si ve kalanların
kaybını karşılamıyor.

### Giriş bölge kenarında + hedef direncin daha önünde (4 ay)

Canlı bir ZEC sinyalinde fiyat giriş bölgesinin kenarına (879.96) gelip tercih edilen girişe (877.43)
inmeden döndü ve TP1'i 1.17 farkla kaçırdı. Test: [`reports/entry_study/entry_study.md`](reports/entry_study/entry_study.md).

| Değişiklik | TP1 isabeti | Beklenti (R/işlem) |
|---|---|---|
| Mevcut | %38.2 | −0.122 |
| Giriş bölgenin yakın kenarında (`planning.entry.proximal_bias: 1`) | %37.7 | −0.138 |
| Hedef 0.30 ATR daha önde | %42.1 | −0.126 (eşli fark +0.013 [−0.006, +0.033]) |

Gözlem gerçek: fiyatın yalnızca bölge kenarına değip döndüğü kurulumlar +0.44R (TP1 %69). Fakat bunlar
önceden ayırt edilemiyor; kenardan giriş, fiyatın bölgenin içine indiği diğer ~22 bin işlemin her birinde
0.065R daha kötü fiyat demek. Hedefi yaklaştırmak isabeti artırıyor ama kazanç başına ödülü düşürüyor.
Varsayılanlar değişmedi; iki ayar da yapılandırılabilir.

### Önceki 8 haftalık test (2026-10-01 → 2026-11-25)

Tam rapor: [`reports/wf_v1/report.md`](reports/wf_v1/report.md) (+ `summary.json`, `trades_full.csv`).
Yeniden üretmek için: `python main.py backtest --start 2026-10-01 --end 2026-11-25 --out reports/wf_v1`
(havuz 30, günlük TOP-20; ilk çalıştırmada ~200 MB arşiv indirmesi; 4 çekirdekte Faz 1 ~13 dk).

**Kapsam:** 2026-10-01 → 2026-11-25 (8 hafta), hayatta kalma yanlılığı kontrollü 30 sembollük havuz
(BTC, ETH, SOL, XRP, DOGE, BNB, ZEC, HYPE, NEAR, SUI, ENA, 1000PEPE … ve arşivde yer alan TradFi
perpetual'ları), 85.586 aday, 52.788 yayınlanabilir, **34.529 dolmuş** aday işlem (Faz 1).

| Politika | Dönem | Sinyal | Dolan | Win | PF | Beklenti (R/işlem) | 95% GA | Net R |
|---|---|---|---|---|---|---|---|---|
| Tüm adaylar (eşiksiz, teşhis) | tam | — | 34.529 | 0.39* | — | **−0.19** | — | — |
| Varsayılan eşik (B=60), EV kapısı yok | tam (in-sample) | 2.081 (~37/gün) | 1.359 | 0.37 | 0.75 | **−0.129** | — | −174.7 |
| Walk-forward, parametre aramalı | OOS (45 gün) | 431 | 265 | 0.32 | 0.70 | **−0.169** | [−0.29, −0.04] | −44.8 |
| Canlı politika (eşik + kalibre EV kapısı) | OOS (45 gün) | 1.494 | 969 | 0.37 | 0.72 | **−0.143** | [−0.21, −0.08] | −138.7 |
| Holdout, nihai model **olmadan** | son 11 gün | 419 | 285 | 0.35 | 0.74 | **−0.130** | — | −36.9 |
| Holdout, nihai model EV ≥ 0 kapısıyla | son 11 gün | 18 | 12 | 0.58 | 1.25 | +0.103 | n çok küçük | +1.2 |

\*TP1 isabet oranı. R = net risk birimi (ücret, slipaj, funding dahil); 1R = hesabın `account_risk_pct`'i.

**Yorum (dürüst sonuç):**
- Strateji kütüphanesinin ürettiği adaylar bu dönemde **maliyet sonrası negatif beklentiye** sahip;
  brüt (maliyetsiz) beklenti ≈ 0. 5m BTC/ETH'de ATR ≈ %0.2–0.3 olduğundan komisyon+slipaj 1R hedefin
  %25–40'ını tüketiyor; geniş yapısal stoplu (≥2 ATR) işlemler maliyet payı düştüğü için daha az kötü.
- Kalite skoru ile sonuç arasında anlamlı monoton ilişki **bulunmadı** (korelasyon ≈ 0.05); bu yüzden
  skor tek başına seçim aracı olarak kullanılmamalı. Kısa (10 günlük) walk-forward pencerelerinde
  katman modelleri iç doğrulamayı çoğunlukla geçemedi; parametre aramalı OOS da negatif.
- Büyük veride (26.603 dolmuş işlem) eğitilen meta-model holdout'ta prior'ı geçti (Brier 0.2297 vs
  0.2316) ve **iyi kalibre**: holdout'ta tahmin edilen EV kovaları gerçekleşenle örtüşüyor (−0.37→−0.33,
  −0.25→−0.19, −0.15→−0.12, +0.02→+0.04, +0.08→+0.09). EV ≥ 0 kapısı holdout'ta sinyal sayısını
  ~38/günden ~1.6/güne düşürüp sonucu −0.13R'den +0.10R'ye taşıdı — **ancak n=12, istatistiksel olarak
  anlamlı değildir.**
- (4 aylık test bu holdout bulgusunu doğrulamadı — yukarıdaki güncel sonuca bakın.)
- Bu nedenle varsayılan canlı davranış: yalnızca doğrulanmış kalibrasyon modeli aktifken ve kalibre net
  EV ≥ 0 iken Telegram'a yayın (`telegram.publish_mode: calibrated_only`); model yoksa **gölge mod**
  (sinyaller izlenir, SQLite'a yazılır, gönderilmez). Depoya doğrulanmış model
  (`models/calibration-20261127-000920.json`) dahil edildi.
- Günlük 25–40 sinyal hedefi bu veride **pozitif EV ile karşılanamıyor**.
  - EV filtresi `planning.risk.min_ev_r` çok negatif yapılarak kapatılabilir (ör. `config.json`:
    `{"planning": {"risk": {"min_ev_r": -9}}}`). Varsayılan eşikle ~37 sinyal/gün üretilir, fakat ölçülen beklenti
    negatiftir.
  - 2026-12-07'den beri bu sinyaller "gözlem" sayılır ve `telegram.send_observations: true` yapılmadıkça
    **Telegram'a gönderilmez**. Kullanıcıdan gelen bir örnek (AZTECUSDT LONG, EV −0,13R) bu yoldan gelmiş ve stop olmuştu.
  - Not: `publish_mode: always`
  tek başına filtreyi gevşetmez — kalibre model aktifken EV kapısı yine uygulanır; yalnızca model yokken gölge
  modu kapatır. Gerçek parayla kullanmadan önce: daha uzun dönem backtest, gölge modda canlı (tick + L2
  kanıtlı) sonuç toplama, sonra yeniden kalibrasyon önerilir. Bu çıktılar yatırım tavsiyesi değildir.

Ek teşhisler (Faz 1, ilk %60 / son %40 dönem — her iki yarıda tutarlı): MARKET/momentum girişleri en
kötü (≈ −0.40R, küçük örneklem ön testinde) → varsayılan kapalı; yayın anında dolan limitler en kötü
(ters seçilim) → "limit seviyesinde yayın yok" kuralı; `structure_shift_retrace` her iki yarıda en az
negatif (−0.09 / −0.06R); SHORT > LONG (dönemin düşüş eğilimi; yöne sabit bir tercih kodlanmadı).

### Çıkış yönetimi (kâr koruma) çalışması

Soru: "Fiyat hedefe yaklaşıp dönünce tam stop olmasın" — stopu girişe çekmek, kısmi kâr almak veya hedefi
yaklaştırmak sonucu iyileştirir mi? Ölçüm: aynı 8 hafta, aynı 30 sembol; **aynı yayınlanmış sinyaller**
her kuralla ayrıca yönetildi (giriş birebir aynı, yalnızca çıkış farklı). Rapor:
[`reports/exit_study/exit_study.md`](reports/exit_study/exit_study.md); araç: `python tools/exit_study.py`.

| Kural | Kazanan % | TP1 % | Tam stop % | Eşli fark (R/işlem) [95% GA] |
|---|---|---|---|---|
| Mevcut (koruma yok) | 37.6 | 35.4 | 57.6 | — |
| SL→giriş +1R'de | 28.9 | 28.1 | 48.1 | −0.016 [−0.042, +0.010] |
| SL→giriş +1.5R'de | 34.5 | 32.9 | 53.7 | +0.003 [−0.013, +0.019] |
| SL→giriş TP1 yolunun %75'inde | 32.3 | 30.5 | 53.4 | −0.018 [−0.037, 0.000] |
| %50 kâr al +1.0R, kalan BE | 49.3 | 28.5 | 48.0 | −0.001 [−0.029, +0.028] |
| %50 kâr al +1.2R, kalan BE | 45.2 | 30.4 | 51.4 | +0.008 [−0.017, +0.032] |
| Hedef 0.3 ATR daha önde | 40.1 | 38.4 | 55.6 | −0.000 [−0.019, +0.018] |

**Sonuç:** hiçbir kural işlem başına beklentiyi anlamlı değiştirmedi (tüm güven aralıkları sıfırı
kapsıyor). Örneğin "SL→giriş +1R'de" 520 işlemi kurtardı (+422R) ama +1R'ye gidip girişe dönen ve
sonra hedefe ulaşacak 312 işlemi erken kapattı (−446R). Bu kurallar sonuçların **dağılımını** değiştirir
(daha çok küçük kazanç / daha az tam stop), kenar (edge) yaratmaz; belirleyici olan giriş kalitesidir
(kalibre EV). Bu yüzden varsayılanlar **kapalı**; tercih edenler `planning.risk` altında açabilir:
`be_trigger_r`, `be_trigger_tp1_frac`, `be_lock_r`, `scale_out_r`, `scale_out_frac`. Açıkken Telegram
mesajında "Profit protection" satırı görünür, stop taşındığında "🛡 stop moved to break-even" yanıtı
gelir ve EV hesabı kuralı hesaba katar (kalibre model "TP1 orijinal stoptan önce" olasılığını verir;
kural etkisi sürüklenmesiz ilk-geçiş oranlarıyla eşlenir — yaklaşık).

Aynı çalışmada modelin görmediği son 11 günde EV eşiği taraması (mevcut kurallar): EV kapısı kapalı
24.2 işlem/gün, −0.20R · EV ≥ −0.1: 8.9/gün, −0.18R · EV ≥ −0.05: 3.8/gün, −0.14R · EV ≥ 0: 1.1/gün,
+0.19R (n=12, anlamlı değil). 4 aylık modelin-görmediği-dönem testinde bu sonuç tekrarlanmadı (yukarıda). Kalibre modelde EV < 0 olan sinyaller gözlemdir ve
varsayılan olarak gönderilmez. `telegram.send_observations: true` ile
**"⚠️ NEGATIVE EXPECTED VALUE — observation only"** satırıyla gönderilir.

## Bilinen sınırlamalar

1. **Bu geliştirme ortamından canlı Binance'e erişilemedi** (HTTP 451, coğrafi kısıt). Canlı yol;
   gerçek arşiv kline'larını REST + yönlendirmeli WS ile oynatan yerel sahte borsa ve sahte Telegram ile uçtan
   uca test edildi (`tests/test_live_e2e.py`), ancak gerçek ağda ilk çalıştırmayı `python main.py scan` ile
   doğrulayın. WS yolları 2026 Binance dokümanına göredir ve yapılandırılabilir.
2. **Backtest'te tick ve L2 geçmişi yoktur**: order-flow kanıtları backtest'te kline taker-buy hacminden
   (gerçek, bar çözünürlüğü) gelir; canlıda ek olarak aggTrade (büyük işlem, footprint) ve L2 (dengesizlik,
   duvar) kanıtları kullanılır. Bu kanıtların katkısı backtest ile **doğrulanmamıştır**; canlı performans
   backtest'ten farklı olabilir. `use_book_depth: true` ile kaba ±%1..5 derinlik verisi eklenebilir.
3. **Funding**: arşiv `fundingRate` dosyaları ay bitince yayımlanır; içinde bulunulan ayın funding maliyeti
   backtest'e eklenemez (canlıda mark price akışından gerçek oran kullanılır).
4. **Tick size** backtest'te fiyat verisinden tahmin edilir (exchangeInfo arşivlenmez).
5. **Evren**: canlıdaki "movers" (24s en çok yükselen/düşen) grubu backtest'te simüle edilmez; bu
   coinlerden gelen sinyallerin performansı ölçülmemiştir. Arşiv havuzu TradFi perpetual'larını (XAU, CL, hisse vb.) içerebilir; istenmiyorsa
   `scanner.exclude_symbols` / `exclude_underlying_types` kullanın. Backtest günlük TOP-N'i önceki günün
   istatistikleriyle seçer; canlı tarayıcı gerçek zamanlı RVOL/spread/derinlik kullanır (daha zengin).
6. **İstatistiksel güç**: ölçüm dönemi ~8 hafta, tek bir makro rejim; walk-forward pencereleri kısa.
   OOS beklenti için bootstrap güven aralığı raporlanır; dar örneklemden kesin sonuç çıkarmayın.
7. **Dolum modeli**: limitlerde trade-through şartı kuyruk pozisyonunu kaba modeller; kısmi dolum ve
   piyasa etkisi modellenmez. MARKET girişler varsayılan olarak kapalıdır (backtest'te en kötü yürütme
   biçimi çıktı; `planning.entry.allow_market_entries` ile açılabilir).
8. **Likidasyon** verisi örneklenmiştir (forceOrder: saniyede en büyük 1 emir); likidasyon kümeleri
   OI + kaldıraç varsayımıyla **tahmindir**. Spoofing yalnızca şüphe olarak raporlanır.
9. **Makro olay takvimi** harici/manueldir (`config/events.yaml`); doldurulmazsa olay riski uygulanmaz.
10. **Faz 1 / Faz 2 ayrımı**: backtest adayları sembol başına bağımsız simüle eder, portföy kuralları Faz 2'de
    uygulanır; canlı ile küçük farklar olabilir (ör. canlıda engellenen bir adayın yerine geçebilecek başka
    bir aday).
11. Kalibrasyon modeli yalnızca holdout'ta prior'ı geçerse aktive edilir; geçmezse sinyaller "PRIOR —
    uncalibrated" etiketiyle ve EV gösterilmeden yayınlanır. **Sinyaller yatırım tavsiyesi değildir.**

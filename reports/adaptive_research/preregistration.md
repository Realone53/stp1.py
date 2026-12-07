# Ön-kayıt: adaptif kalite kapısı (canlı yayın politikası) ileri testi

Bu belge, değerlendirme çalıştırılmadan **önce** yazıldı ve commit edildi. Değerlendirme sonucu bu kuralları değiştirmez.

## Neden

Kullanıcı, 5m grafikte deterministik kurallarla sinyal bulan ve Telegram'a gönderen bir sistem istiyor. Sistem gelen sinyallerin kalitesine göre kendini ayarlamalı ve başarı çıtasını yükseltmek için gerekli müdahaleleri kendisi yapmalı.

Önceki iki çalışmanın (15 strateji v1 ve 3 konfluens motoru v2) hiçbir strateji/yön çifti onay testini geçemedi. Bu çalışma tek tek stratejileri değil, **canlı yayın politikasının kendisini** test ediyor: her kurulumun beklentisini geçmiş sonuçlardan tahmin eden ve yalnızca yeterince iyi görünenleri gönderen, öğrenen bir kapı.

## Açıklamalar (dürüstlük için)

- **Veri daha önce görüldü.** 2026-03 → 2026-11 v1 ve v2 sonuçları ile 2025-07 → 2025-12 v2 sonuçları önceden incelendi. 2025-H2 için v1 dedektörlerinin sonuçları bu çalışmadan önce hiç hesaplanmadı.
- **Parametreler bu testi çalıştırmadan, elle seçildi.** Yarı ömür 90 gün, büzülme k = 30, eşik +0.05R ve fren seviyeleri, önceki çalışmaların genel bulgularından etkilenmiş olabilir.
  - v2 raporunun bilgi amaçlı tablosunda, sıkı EV eşiklerinin daha az kötü göründüğü biliniyordu.
- **Bu bir yürüyen ileri testtir (walk-forward).** Kapı her kararda yalnızca o ana kadar kapanmış işlemleri bilir; bu yüzden tahminler örnek dışıdır. Ancak politika tasarımı tamamen kör değildir.

## Politika (canlı varsayılan, `QualitySettings`)

1. **Adaylar.** 18 dedektörün hepsi (v1'in 15'i ve v2'nin 3'ü) her 5m kapanışında çalışır. Planlayıcı (limit giriş, yapısal stop, likidite hedefleri, maliyet kapısı) değişmedi.
2. **Öğrenme.** Planlayıcının kabul ettiği her kurulum, gönderilsin gönderilmesin, gölge işlem olarak tek başına izlenir: her strateji/yön için sembol başına aynı anda tek gölge işlem.
   - Dolan ve kapanan her gölge işlemin net R'si, kapanış anında puan kartına eklenir.
3. **Puan kartı (`AdaptiveScorecard`).**
   - Hiyerarşi: tüm işlemler → strateji:yön → +rejim → +coin.
   - Her seviye bir üst seviyeye doğru büzülür (empirical Bayes, k = 30 işlem).
   - Unutma: 90 gün önce kapanmış bir işlem, şimdi kapanana göre yarı ağırlıktadır (üstel azalma).
   - Tahmin, dolan işlem başına beklenen net R'dir.
4. **Kapı (`QualityGate`).**
   - Kurulum, karar anındaki tahmini beklenti **≥ +0.05R** ise gönderilir.
   - Hiç işlem bilinmiyorsa tahmin 0'dır, yani hiçbir şey gönderilmez.
5. **Fren (otomatik müdahale).**
   - Son 40 kapanmış **gönderilen** işlemin ortalaması −0.15R'nin altındaysa eşik +0.05R yükselir (yeni eşik +0.10R).
   - Ortalama −0.30R'nin altındaysa eşik +0.10R yükselir (yeni eşik +0.15R).
   - Sonuçlar düzelince eşik kendiliğinden geri iner.
6. **Sıralama ve portföy.**
   - Aynı bardaki adaylar tahmini beklentiye göre sıralanır.
   - Sembol başına tek sinyal; stop sonrası 30 dk bekleme; yayın anında en fazla 6 aktif sinyal, yön başına en fazla 4.
7. **Not.** A: tahmin ≥ +0.15R, B: ≥ +0.10R, C: diğerleri. Not mesajda gösterilir, karar için kullanılmaz.
8. **Tam araştırma onayı.** Ön-kayıtlı araştırma onayını geçmiş bir strateji olursa, o strateji kapıdan bağımsız olarak gönderilir. Şu an böyle bir strateji yoktur.

## Değerlendirme

- **Kronolojik tekrar.** Canlı motorun yaptığı her şey, 2025-07-01'de boş hafızayla başlayıp bar bar tekrarlanır. Karar anında yalnızca o andan **kesin önce** kapanmış işlemler bilinir.
- **Bloklar.** 2025-07-01 → 2026-01-01 ve 2026-03-01 → 2026-12-01. Ocak–Şubat 2026 hesaplanmadı; hafıza iki blok boyunca süreklidir ve aradaki iki ayda azalır.
- **Isınma.** 2025-07 ve 2025-08 öğrenme süresidir; sayılmaz.
- **Değerlendirme pencereleri.** **2025-H2** = 2025-09-01 → 2026-01-01 ve **2026** = 2026-03-01 → 2026-12-01.
- **Evren ve maliyetler.** Her gün önceki günün hacmine göre ilk 20 kripto USDT-M perpetual. Maliyetler ve simülasyon önceki çalışmalarla aynı: maker 2 bps, taker 5 bps, stop kayması 3 bps, spread 2 bps varsayımı, gerçek funding.

### Birincil sonuç

Gönderilen sinyallerin (canlı portföy kurallarıyla) dolan işlem başına net R ortalaması ve gün kümeli %95 güven aralığı. Ayrıca sinyal/gün, dolum oranı, kazanma, TP1 oranı, toplam R ve en büyük düşüş raporlanır.

### "Pozitif kanıt" şartı

Aşağıdakilerin **hepsi** sağlanmalıdır:

- İki pencere toplamında ≥ 100 dolan gönderilen işlem.
- Toplam ortalama > 0.
- %95 güven aralığının alt sınırı > 0.
- Her iki pencerenin ortalaması ayrı ayrı > 0.

Şart sağlanırsa canlı mesajlar "ileri testte pozitif" etiketiyle gider. Sağlanmazsa mesajlar **DENEYSEL** etiketiyle ve ölçülen sayılarla gider. Her iki durumda da sinyaller gönderilir; kullanıcı sinyal üreten bir sistem istedi. Etiket ve sayılar gerçeği söyler.

### Bilgi amaçlı ekler (karar vermez, varsayılanı değiştirmez)

- Kapısız karşılaştırma (her kurulum, aynı portföy kuralları).
- Aylık tablo.
- Kalibrasyon: tahmin kovalarına göre gerçekleşen R.
- Gönderilenlerin strateji ve not dağılımı; fren kullanımı.
- Duyarlılık: eşik 0 / 0.10 / 0.15; fren kapalı; yarı ömür 60 / 180 gün ve unutmasız; k = 60.

## Canlı başlangıç

`--write-scorecard`, iki bloğun bütün gölge işlemleriyle 2026-12-01 itibarıyla kurulan puan kartını ve ileri test özetini `stp5m.py` içine gömer. Canlı motor bu puan kartıyla başlar ve kendi kapanan gölge işlemleriyle öğrenmeye devam eder. Fren, SQLite'taki son gönderilen işlemlerle başlar.

Her gün (UTC) Telegram'a önceki günün ve son 30 günün gönderilen sinyal sonuçları ile kapının durumu gönderilir: eşik ve fren seviyesi.

## Değişmeyenler

- Emir gönderen kod yok.
- API anahtarı, Telegram token'ı ve chat ID okunur ama değiştirilmez.
- Eksik veri tahminle doldurulmaz.

# Formasyonlar + akış modeli birleşimi: sonuç

Ön-kayıt: [`preregistration.md`](preregistration.md) (commit `72ed225`, sonuçlardan önce). Kod: `tools/combo/`.
Ham sonuçlar: `dev_results.json`, `selection.json`, `h0_results.json`, `h0_decision.json`.

## Karar: değişiklik yok, kâr kanıtı yok

- **Seçim.** Geliştirme dönemlerinde (dev, H1, H2) seçim kuralını yalnızca **V1** geçti: akış modeli + formasyon
  özellikleri.
- **Kontrol.** Hiç kullanılmamış H0 döneminde (2025-01 → 2025-06) V1, temel modelden **kötü** çıktı.
  - V1: −0.026R. Temel model (V0): −0.018R.
  - Fark: −0.008R, %95 GA [−0.022, +0.007]. P(fark > 0) = 0.15; eşik 0.90 idi.
  - Karar kuralına göre **canlı sistem değişmedi.**
- **Canlı modelin ilk bağımsız testi.** Canlı model (`model_dev.json`), hiç değiştirilmeden H0'da çalıştırıldı:
  - Varsayılan çıkış (stop 3 ATR, hedef 1.5×, 2 saat): 34.9 sinyal/gün, %47 kazanma, **ort. −0.040R**,
    %95 GA [−0.068, −0.009], günde −1.4R.
  - Hedef 0.5×: 43.4 sinyal/gün, %63 kazanma, **ort. −0.032R**, %95 GA [−0.049, −0.014].
  - İki çıkışta da güven aralığı tamamen sıfırın altında.

## Tüm varyantlar, dört dönem

İşlem başına ortalama net R. Ücret, kayma ve funding dahil. dev, H1 ve H2 değerleri katmanlı testten gelir: model her
seferinde diğer iki dönemde eğitildi. H0'da modeller dev + H1 + H2'nin hepsinde eğitildi.

| Varyant | dev | H1 | H2 | **H0** | H0 sinyal/gün | H0 %95 GA |
|---|---|---|---|---|---|---|
| V0 akış modeli (ridge, yeniden eğitilmiş) | −0.024 | −0.033 | −0.044 | **−0.018** | 29.0 | [−0.047, +0.014] |
| V1 akış + formasyon özellikleri | −0.024 | −0.031 | −0.026 | **−0.026** | 30.9 | [−0.054, +0.004] |
| V2 karar ağaçları (aynı 49 girdi) | −0.037 | −0.040 | −0.052 | **−0.051** | 51.2 | [−0.078, −0.024] |
| V3 uyum (akış + aynı yönde formasyon) | −0.043 | −0.046 | −0.031 | **−0.031** | 56.5 | [−0.051, −0.010] |
| V4 tüm formasyonlar (kendi giriş/stop/hedefleri) | −0.162 | −0.174 | −0.173 | **−0.176** | 176 | [−0.199, −0.153] |
| V5 meta-etiketli formasyonlar | −0.089 | −0.096 | −0.106 | **−0.092** | 34.2 | [−0.141, −0.043] |
| V6 akışla süzülmüş formasyonlar | −0.184 | −0.102 | +0.030 | **−0.180** | 5.6 | [−0.301, −0.055] |
| Canlı model, hiç değiştirilmeden | – | – | – | **−0.040** | 34.9 | [−0.068, −0.009] |

- Hedef 0.5× ile akış varyantları biraz daha az kötü, sıralama aynı. Örneğin H0'da V0 −0.016, V1 −0.019.
- Bilgi amaçlı (ön-kayıtta karar dışı): V5'te tahmini R > 0 olan tüm kurulumlar H0'da günde 11 sinyal,
  ort. −0.015R [−0.100, +0.072]. dev, H1 ve H2'de −0.075…−0.103R. Tutarlı değil.

## Ne öğrenildi

1. **Formasyonlar dört dönemin dördünde de belirgin şekilde eksi** (−0.16…−0.18R).
   - Sonuç dönemden döneme neredeyse hiç değişmiyor. Yani rastlantı değil, yapısal.
   - Limit girişler, fiyat ters yöne giderken doluyor (ters seçim). Hedefler çoğunlukla ulaşılamayacak kadar uzakta.
2. **Meta-etiketleme formasyonları yarı yarıya iyileştiriyor** (−0.17'den −0.09'a). Literatürde söylendiği gibi
   bu yaklaşım kötü bir birincil sinyali düzeltemez, yalnızca kaybı azaltır.
3. **Formasyon bilgisi akış modeline yeni bilgi eklemiyor.**
   - Geliştirmede küçük bir iyileşme vardı, H0'da tersine döndü.
   - Formasyonların söylediği (süpürme, kırılım, bölge) zaten fiyat ve akış özelliklerinin içinde.
4. **Karar ağaçları (V2) basit modelden kötü.** Sinyal çok zayıf, ağaçlar gürültüyü öğreniyor. Literatürde
   ağaçlarla başarı, saniye ölçeğinde ve emir defteri verisiyle raporlanıyor; 5m ölçeğinde değil.
5. **Asıl engel maliyet.**
   - Akış modelinin maliyetsiz kazancı işlem başına yaklaşık +0.025R.
   - Giriş/çıkış komisyonu, kayma ve spread birlikte bundan büyük.
   - Daha karmaşık model bu farkı kapatmadı.

## Literatür ve GitHub (kısa)

- **Meta-etiketleme** (López de Prado; Joubert 2022): birincil modelin iyi olmasına bağlı. Pratisyenler, zaten iyi
  bir modele eklendiğinde kazanç görmediklerini bildiriyor.
  [Wikipedia](https://en.wikipedia.org/wiki/Meta-Labeling) ·
  [QuantConnect tartışması](https://www.quantconnect.com/forum/discussion/14706/why-meta-labeling-is-not-a-silver-bullet/)
- **Emir akışı dengesizliği** kripto vadelilerde kısa vadeyi öngörüyor, ama etkiler küçük:
  - 15 dakikalık sınırlarda 10 saniyelik getiride, işlem başına brüt ~0.5 bp (taker ücreti 5 bp). Maliyet sonrası
    sonuç verilmemiş. [Quarter-Hour Effect, 2026](https://arxiv.org/abs/2607.09426)
  - 1 saniyelik veride, 3 saniye ufukta, karar ağaçlarıyla.
    [Bieganowski & Ślepaczuk, 2026](https://arxiv.org/abs/2602.00776)
  - [Silantyev, 2019](https://link.springer.com/doi/10.1007/s42521-019-00007-w)
- **G-Research Crypto (Kaggle 2022):** ilk üç ekip LightGBM kullandı. Kazancı özellik tasarımına bağladılar.
  [G-Research](https://www.gresearch.com/news/wrapping-up-the-g-research-crypto-forecasting-competition/)
- **Formasyonlar:** gün içi kripto için maliyet sonrası hakemli bir kanıt bulunamadı. Mt.Gox verisiyle saatlik
  formasyon çalışması hacim etkisi buluyor, net kâr raporlamıyor.
  [Rink, 2025](https://ideas.repec.org/a/spr/fininn/v11y2025i1d10.1186_s40854-025-00763-2.html).
  "Smart money" (likidite süpürme, order block) için yalnızca satıcı backtestleri var; anlamlılık testi ve örnek dışı
  doğrulama yok. [örnek](https://backtrex.com/en/blog/liquidity-sweep-strategy-backtest-results)
- **Kısa vadeli dönüş** kripto kesitinde baskın etki olarak raporlanıyor
  ([Duncker & Humblot](https://elibrary.duncker-humblot.com/article/60791/download)). Akış modelinin çoğunlukla
  short ve ters yönlü olması bununla uyumlu.

## Sınırlar

- H0, zaman olarak eğitim verisinden önce geliyor. Gerçek bir ileri test değil.
- Hiperparametreler elle ve tek sefer seçildi; ayar yapılmadı. Daha iyi ayarlanmış bir ağaç modeli farklı sonuç
  verebilir, ancak geliştirme dönemlerinde ridge'den kötüydü.
- Formasyon sonuçları planlayıcının limit giriş ve hedef kurallarına bağlı. Akış tarzı giriş/çıkışla formasyon
  yönü ayrıca V3'te test edildi.

## Yeniden üretme

```
python tools/combo/h0_build.py <h0 klasörü>        # evren, indirme, dedektör kayıtları
METRICS_DELAY_MIN=10 python tools/flow_research/panel.py <h0 klasörü>/universe.json 2025-01-01 2025-07-01 <h0 klasörü>/h0.npz
python tools/combo/combo.py dev <dev.npz h1.npz h2.npz klasörü> <çalışma klasörü>
python tools/combo/select.py <çalışma klasörü>/dev_results.json <çalışma klasörü>/selection.json
python tools/combo/combo.py h0 <aynı klasör> <çalışma klasörü> <h0 klasörü>
python tools/combo/decide.py <çalışma klasörü> <çalışma klasörü>/selection.json <çalışma klasörü>/h0_decision.json
```

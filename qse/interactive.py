"""Interactive (menu-driven) front end — for phones (Pydroid 3) and anyone who prefers not to type
command-line arguments. Started automatically when the program is run without arguments.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from qse.config import AppConfig, load_config
from qse.exchange.http import HttpError, blocking_request
from qse.utils.platform import is_android

ENV_FILE = ".env"


def ask(prompt: str, default: str = "") -> str:
    try:
        v = input(f"{prompt}{f' [{default}]' if default else ''}: ").strip()
    except EOFError:
        return default
    return v or default


def yes(prompt: str, default: bool = True) -> bool:
    v = ask(prompt + (" (E/h)" if default else " (e/H)")).lower()
    if not v:
        return default
    return v[0] in ("e", "y")


def update_env_file(values: dict[str, str], path: str = ENV_FILE) -> None:
    """Set KEY=VALUE pairs in .env, keeping every other line untouched."""
    p = Path(path)
    lines = p.read_text(encoding="utf-8").splitlines() if p.is_file() else []
    seen = set()
    out = []
    for ln in lines:
        key = ln.split("=", 1)[0].strip() if "=" in ln and not ln.lstrip().startswith("#") else None
        if key in values:
            out.append(f"{key}={values[key]}")
            seen.add(key)
        else:
            out.append(ln)
    out += [f"{k}={v}" for k, v in values.items() if k not in seen]
    p.write_text("\n".join(out) + "\n", encoding="utf-8")
    for k, v in values.items():
        os.environ[k] = v


def telegram_configured(cfg: AppConfig) -> bool:
    return bool(cfg.telegram.bot_token and cfg.telegram.chat_id)


def send_test_message(cfg: AppConfig) -> bool:
    if not telegram_configured(cfg):
        print("Telegram ayarlı değil (önce menüden 'Telegram ayarları').")
        return False
    url = f"{cfg.telegram.api_base}/bot{cfg.telegram.bot_token}/sendMessage"
    try:
        r = blocking_request("POST", url, {"chat_id": cfg.telegram.chat_id,
                                           "text": "✅ QSE bağlantı testi: Telegram çalışıyor. Bu kanala yalnızca işlem yapılabilir sinyaller gönderilecek."})
        data = r.json() or {}
    except (HttpError, ValueError) as e:
        print(f"Bağlantı hatası: {e}")
        return False
    if data.get("ok"):
        print("Test mesajı gönderildi ✔")
        return True
    print(f"Telegram hatası: {data.get('description', r.status)}")
    return False


def setup_telegram(cfg: AppConfig) -> AppConfig:
    print("\n--- Telegram ayarları ---")
    print("1) Telegram'da @BotFather'a /newbot yazıp bir bot oluşturun ve verdiği TOKEN'ı kopyalayın.")
    print("2) Botu sinyallerin gideceği kanala/gruba ekleyin (kanalda yönetici yapın) ya da bota özelden /start yazın.")
    print("3) O sohbete herhangi bir mesaj yazın; aşağıda Chat ID'yi otomatik bulmayı deneyeceğim.\n")
    token = ask("Bot token", cfg.telegram.bot_token)
    if not token:
        print("Token girilmedi, değişiklik yapılmadı.")
        return cfg
    try:
        me = blocking_request("GET", f"{cfg.telegram.api_base}/bot{token}/getMe").json() or {}
    except (HttpError, ValueError) as e:
        print(f"Telegram'a bağlanılamadı: {e}")
        me = {}
    if me.get("ok"):
        print(f"Bot doğrulandı: @{me['result'].get('username')}")
    elif me:
        print(f"Token geçersiz görünüyor: {me.get('description')}")
        if not yes("Yine de kaydedilsin mi?", False):
            return cfg
    chat = cfg.telegram.chat_id
    found = ""
    try:
        upd = blocking_request("GET", f"{cfg.telegram.api_base}/bot{token}/getUpdates").json() or {}
        for u in reversed(upd.get("result", [])):
            m = u.get("message") or u.get("channel_post") or u.get("my_chat_member") or {}
            c = m.get("chat") or {}
            if c.get("id") is not None:
                found = str(c["id"])
                print(f"Son mesajın geldiği sohbet: {c.get('title') or c.get('username') or c.get('first_name')} (ID {found})")
                break
    except (HttpError, ValueError):
        pass
    chat = ask("Chat ID", found or chat)
    if not chat:
        print("Chat ID girilmedi, değişiklik yapılmadı.")
        return cfg
    update_env_file({"TELEGRAM_BOT_TOKEN": token, "TELEGRAM_CHAT_ID": chat})
    print(f"Kaydedildi: {Path(ENV_FILE).resolve()}")
    cfg.telegram.bot_token = token
    cfg.telegram.chat_id = chat
    if yes("Test mesajı gönderilsin mi?"):
        send_test_message(cfg)
    return cfg


def model_status(cfg: AppConfig) -> str:
    from qse.learning.registry import ModelRegistry

    reg = ModelRegistry(cfg.learning.models_dir)
    v = reg.active_version()
    return v or "yok (kalibre edilmemiş: Telegram yayını gölge modda kalır)"


def run_menu(config_path: str | None, run_command) -> int:
    """``run_command(cfg, argv_list)`` executes a CLI sub-command (shared with the argument parser)."""
    cfg = load_config(config_path)
    while True:
        print("\n" + "=" * 56)
        print(" QSE — Binance Futures 5m Quant Signal Engine")
        print("=" * 56)
        print(f" Klasör   : {Path.cwd()}")
        print(f" Telegram : {'ayarlı' if telegram_configured(cfg) else 'AYARLI DEĞİL'}  (yayın modu: {cfg.telegram.publish_mode})")
        print(f" Model    : {model_status(cfg)}")
        print("-" * 56)
        print(" 1) Canlı sinyal motorunu başlat")
        print(f" 2) Binance bağlantı testi + TOP-{cfg.scanner.top_n} tarama")
        print(" 3) Telegram ayarları (token / chat id)")
        print(" 4) Telegram test mesajı gönder")
        print(" 5) Backtest (geçmiş veriyle test)")
        print(" 6) Model durumu")
        print(f" 7) 4 saatlik swing taraması (swing modu: {'AÇIK' if cfg.swing.enabled else 'KAPALI'})")
        print(" 0) Çıkış")
        choice = ask("Seçiminiz", "1")
        if choice == "0":
            return 0
        try:
            if choice == "1":
                if not telegram_configured(cfg) and yes("Telegram ayarlı değil. Şimdi ayarlansın mı?"):
                    cfg = setup_telegram(cfg)
                print("Canlı motor başlıyor. Durdurmak için Ctrl+C (Pydroid: durdur düğmesi).")
                if is_android():
                    print("İpucu: Android'de pil optimizasyonunu Pydroid için kapatın ve ekranı açık tutun; aksi halde sistem uygulamayı durdurabilir.")
                run_command(["live"])
                cfg = load_config(config_path)
            elif choice == "2":
                run_command(["scan"])
            elif choice == "3":
                cfg = setup_telegram(cfg)
            elif choice == "4":
                send_test_message(cfg)
            elif choice == "5":
                days = int(ask("Kaç günlük test (önerilen 3-14)", "7"))
                syms = ask("Semboller (virgülle)", "BTCUSDT,ETHUSDT,SOLUSDT").replace(" ", "").upper()
                end = time.strftime("%Y-%m-%d", time.gmtime(time.time() - 86400))
                start = time.strftime("%Y-%m-%d", time.gmtime(time.time() - 86400 * (days + 1)))
                print(f"Veri Binance arşivinden indirilecek (sembol başına ~5-10 MB). Dönem: {start} .. {end}")
                run_command(["backtest", "--start", start, "--end", end, "--symbols", syms, "--out", "reports/menu"])
            elif choice == "6":
                run_command(["model", "list"])
            elif choice == "7":
                run_command(["swing-scan"])
            else:
                print("Geçersiz seçim.")
        except KeyboardInterrupt:
            print("\nDurduruldu.")
        except (ValueError, RuntimeError, OSError) as e:
            print(f"Hata: {e}")

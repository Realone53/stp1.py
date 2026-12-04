"""secrets.json support in the qse package (and therefore in the stp1.py bundle).

Order: real environment variable > secrets.json > .env; a value in the YAML/JSON config file wins over all of
them. Keys this program does not use (e.g. BINANCE_API_SECRET) are never loaded into the environment.
"""

from __future__ import annotations

import json
import os
import stat

from qse.config import SECRET_NAMES, credential_source, load_config, load_secrets_json
from qse.interactive import save_telegram_credentials, telegram_status


def _clean_env(monkeypatch):
    for k in sorted(SECRET_NAMES) + ["BINANCE_API_SECRET"]:
        monkeypatch.setenv(k, "x")        # registers the original state so it is restored after the test
        monkeypatch.delenv(k)


def test_load_config_reads_secrets_json(tmp_path, monkeypatch):
    _clean_env(monkeypatch)
    sec = tmp_path / "secrets.json"
    sec.write_text(json.dumps({"BINANCE_API_KEY": "pubkey", "BINANCE_API_SECRET": "never-load-me",
                               "TELEGRAM_BOT_TOKEN": "111:from-json", "TELEGRAM_CHAT_ID": -100123}))
    env = tmp_path / ".env"
    env.write_text("QSE_TELEGRAM_BOT_TOKEN=222:from-dotenv\nTELEGRAM_ADMIN_CHAT_ID=55\n")
    cfg = load_config(None, dotenv=env, secrets=sec)
    assert cfg.telegram.bot_token == "111:from-json"
    assert cfg.telegram.chat_id == "-100123"
    assert cfg.telegram.admin_chat_id == "55"
    assert cfg.binance.api_key == "pubkey"
    assert "BINANCE_API_SECRET" not in os.environ
    assert load_secrets_json(sec) == ["BINANCE_API_SECRET"]
    assert credential_source("telegram", "bot_token") == "secrets.json (TELEGRAM_BOT_TOKEN)"
    assert telegram_status(cfg) == "ayarlı (secrets.json)"

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "333:from-environment")
    assert load_config(None, dotenv=env, secrets=sec).telegram.bot_token == "333:from-environment"

    yaml_cfg = tmp_path / "c.json"
    yaml_cfg.write_text(json.dumps({"telegram": {"bot_token": "444:from-config"}}))
    assert load_config(yaml_cfg, dotenv=env, secrets=sec).telegram.bot_token == "444:from-config"


def test_save_telegram_credentials_target_file(tmp_path, monkeypatch):
    _clean_env(monkeypatch)
    sec = tmp_path / "secrets.json"
    env = tmp_path / ".env"
    # no secrets.json: .env is written and the user's existing QSE_ name is kept
    env.write_text("# mine\nQSE_TELEGRAM_BOT_TOKEN=old\nOTHER=1\n")
    assert save_telegram_credentials("1:new", "-1", str(sec), str(env)) == env
    txt = env.read_text()
    assert "QSE_TELEGRAM_BOT_TOKEN=1:new" in txt and "TELEGRAM_CHAT_ID=-1" in txt and "OTHER=1" in txt
    assert "\nTELEGRAM_BOT_TOKEN=" not in txt and not sec.exists()
    # secrets.json present: it is updated, every other key is kept, .env is not touched
    sec.write_text(json.dumps({"TELEGRAM_BOT_TOKEN": "x", "BINANCE_API_SECRET": "keep", "BINANCE_API_KEY": "k"}))
    before = env.read_text()
    assert save_telegram_credentials("2:new", "-2", str(sec), str(env)) == sec
    assert json.loads(sec.read_text()) == {"TELEGRAM_BOT_TOKEN": "2:new", "BINANCE_API_SECRET": "keep",
                                           "BINANCE_API_KEY": "k", "TELEGRAM_CHAT_ID": "-2"}
    assert env.read_text() == before
    if os.name == "posix":
        assert stat.S_IMODE(sec.stat().st_mode) == 0o600
    cfg = load_config(None, dotenv=env, secrets=sec)
    assert cfg.telegram.bot_token == "2:new" and cfg.telegram.chat_id == "-2"

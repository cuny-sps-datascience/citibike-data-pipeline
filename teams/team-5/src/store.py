"""Save and load models under DATA_ROOT/models/<product>/<model>/<tag>/ (booster.txt.gz, meta.json).
current.json in the model folder names the tag that prediction loads."""
from __future__ import annotations

import gzip
import json
import time

import config


def model_dir(product: str, model: str, tag: str) -> str:
    return config.path("models", product, model, tag)


def save_text(product, model, tag, filename, text: str, meta: dict, make_current: bool = True) -> str:
    d = model_dir(product, model, tag)
    config.write_bytes(d + "/" + filename, gzip.compress(text.encode()))
    meta = dict(meta, product=product, model=model, tag=tag, version=config.VERSION,
                saved_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    config.write_bytes(d + "/meta.json", json.dumps(meta, indent=1, default=str).encode())
    if make_current:
        config.write_bytes(config.path("models", product, model, "current.json"),
                           json.dumps({"tag": tag}).encode())
    return d


def current_tag(product, model) -> str:
    p = config.path("models", product, model, "current.json")
    if not config.exists(p):
        raise FileNotFoundError(f"no current model for {product}/{model} (expected {p})")
    return json.loads(config.read_bytes(p))["tag"]


def load_text(product, model, tag, filename) -> tuple:
    tag = current_tag(product, model) if tag in (None, "current") else tag
    d = model_dir(product, model, tag)
    text = gzip.decompress(config.read_bytes(d + "/" + filename)).decode()
    meta = json.loads(config.read_bytes(d + "/meta.json"))
    return text, meta


def save_booster(product, model, tag, bst, meta, make_current=True) -> str:
    return save_text(product, model, tag, "booster.txt.gz", bst.model_to_string(), meta, make_current)


def load_booster(product, model, tag=None):
    import lightgbm as lgb
    text, meta = load_text(product, model, tag, "booster.txt.gz")
    return lgb.Booster(model_str=text), meta

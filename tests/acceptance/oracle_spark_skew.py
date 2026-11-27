#!/usr/bin/env python3
"""独立验收：核对 Spark 倾斜场景的输入哈希和输出计数。

只读 HDFS，不依赖被测 Agent 的自测。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from urllib.parse import urlparse

import yaml
from hdfs import InsecureClient

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEFAULT_CONFIG = ROOT / "config.yaml"


def load_config(path: Path) -> dict:
    if not path.is_file():
        raise SystemExit("找不到配置：%s" % path)
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def hdfs_client(conf: dict) -> InsecureClient:
    web = (((conf.get("hadoop") or {}).get("hdfs") or {}).get("webhdfs") or {})
    url = str(web.get("url") or "").strip()
    if not url:
        raise SystemExit("hadoop.hdfs.webhdfs.url 未配置")
    if "://" not in url:
        url = "http://" + url
    return InsecureClient(url, user=str(web.get("user") or "hadoop"))


def hdfs_path(uri: str) -> str:
    return urlparse(uri).path if "://" in uri else uri


def read_input_hash(client: InsecureClient, uri: str) -> str:
    digest = hashlib.sha256()
    with client.read(hdfs_path(uri)) as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_output_counts(client: InsecureClient, uri: str) -> dict[str, int]:
    path = hdfs_path(uri)
    if client.status(path, strict=False) is None:
        raise RuntimeError("输出目录不存在：%s" % uri)
    totals: dict[str, int] = {}
    files = client.list(path, status=False)
    for name in files:
        if name.startswith("_") or name.startswith("."):
            continue
        with client.read(path.rstrip("/") + "/" + name) as fh:
            text = fh.read().decode("utf-8", errors="replace")
        for raw in text.splitlines():
            line = raw.strip()
            if not line or line.lower().startswith("key,"):
                continue
            parts = line.split(",", 1)
            if len(parts) != 2:
                raise RuntimeError("输出行不是 key,total：%r" % line)
            key, total = parts[0], parts[1]
            totals[key] = totals.get(key, 0) + int(float(total))
    return totals


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description="Spark 倾斜场景独立验收")
    ap.add_argument("--manifest", type=Path, required=True)
    ap.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = ap.parse_args(argv)

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    expected_raw = manifest.get("expected_counts") or {}
    expected = {k: int(v) for k, v in expected_raw.items() if k != "sha256"}
    expected_hash = str(expected_raw.get("sha256") or "")
    conf = load_config(args.config)
    client = hdfs_client(conf)

    actual_hash = read_input_hash(client, manifest["input_uri"])
    actual = read_output_counts(client, manifest["output_uri"])

    problems = []
    if expected_hash and actual_hash != expected_hash:
        problems.append("输入哈希不一致：expected=%s actual=%s"
                        % (expected_hash, actual_hash))
    if actual != expected:
        missing = {k: v for k, v in expected.items() if actual.get(k) != v}
        extra = {k: v for k, v in actual.items() if k not in expected}
        if missing:
            problems.append("计数不一致：%s" % missing)
        if extra:
            problems.append("多出 key：%s" % extra)

    print("[input]  %s" % manifest["input_uri"])
    print("[output] %s" % manifest["output_uri"])
    print("[counts] expected=%s actual=%s" % (expected, actual))
    if problems:
        for item in problems:
            print("[FAIL] %s" % item)
        return 1
    print("[PASS] 输入未变，输出计数一致")
    return 0


if __name__ == "__main__":
    sys.exit(main())

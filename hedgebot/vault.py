"""AES-256-GCM 静态加密保险库（使用已锁定的 pycryptodome，无任何新增外部依赖）。

- 主密钥存放在数据目录下的 `.master.key`（32 字节随机密钥，权限 0600）。
- 敏感文件（secrets.json / profiles.json）落盘均为 AES-256-GCM 认证密文，私钥绝不以明文形式出现在磁盘上。
- 向后兼容：若升级前存在旧版明文 secrets.json，首次读取后自动原地无缝迁移为 AES-256-GCM 密文。
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict

from Crypto.Cipher import AES

from .config_io import load_json, save_json

ENVELOPE_ALG = "AES-256-GCM"


def master_key_path(target_path: str) -> str:
    return os.path.join(os.path.dirname(os.path.abspath(target_path)), ".master.key")


def ensure_master_key(key_path: str) -> bytes:
    """读取或原子创建 32 字节主密钥（权限 0600）。"""
    if os.path.isfile(key_path):
        with open(key_path, "r", encoding="utf-8") as f:
            raw = f.read().strip()
        key = bytes.fromhex(raw)
        if len(key) != 32:
            raise ValueError("主密钥 .master.key 长度异常（应为 32 字节）")
        try:
            os.chmod(key_path, 0o600)
        except OSError:
            pass
        return key
    os.makedirs(os.path.dirname(os.path.abspath(key_path)), mode=0o700, exist_ok=True)
    key = os.urandom(32)
    tmp = key_path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(key.hex() + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, 0o600)
    os.replace(tmp, key_path)
    return key


def is_encrypted_envelope(raw: Any) -> bool:
    return (
        isinstance(raw, dict)
        and raw.get("alg") == ENVELOPE_ALG
        and isinstance(raw.get("nonce"), str)
        and isinstance(raw.get("tag"), str)
        and isinstance(raw.get("ct"), str)
    )


def encrypt_dict(data: Dict[str, Any], key: bytes) -> Dict[str, Any]:
    nonce = os.urandom(12)
    cipher = AES.new(key, AES.MODE_GCM, nonce=nonce)
    plaintext = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ct, tag = cipher.encrypt_and_digest(plaintext)
    return {
        "v": 1,
        "alg": ENVELOPE_ALG,
        "nonce": nonce.hex(),
        "tag": tag.hex(),
        "ct": ct.hex(),
    }


def decrypt_dict(envelope: Dict[str, Any], key: bytes) -> Dict[str, Any]:
    nonce = bytes.fromhex(envelope["nonce"])
    tag = bytes.fromhex(envelope["tag"])
    ct = bytes.fromhex(envelope["ct"])
    cipher = AES.new(key, AES.MODE_GCM, nonce=nonce)
    plaintext = cipher.decrypt_and_verify(ct, tag)
    data = json.loads(plaintext.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("解密内容不是 JSON 对象")
    return data


def save_encrypted_json(path: str, data: Dict[str, Any]) -> None:
    key = ensure_master_key(master_key_path(path))
    save_json(path, encrypt_dict(data, key))


def load_encrypted_json(path: str) -> Dict[str, Any]:
    raw = load_json(path)
    if not raw:
        return {}
    if is_encrypted_envelope(raw):
        key_file = master_key_path(path)
        if not os.path.isfile(key_file):
            return {}
        try:
            return decrypt_dict(raw, ensure_master_key(key_file))
        except Exception:  # noqa: BLE001
            return {}
    # 兼容旧版明文 secrets.json：读出后原地加密升级
    try:
        save_encrypted_json(path, raw)
    except OSError:
        pass
    return raw

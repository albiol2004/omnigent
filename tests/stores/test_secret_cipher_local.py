"""Unit tests for LocalFileSecretCipher and build_secret_cipher() local selection."""

from __future__ import annotations

import base64
import os
import stat
from pathlib import Path

import pytest

from omnigent.stores.credential_store.secret_cipher import (
    CREDENTIAL_CIPHER_ENV_VAR,
    CREDENTIAL_KMS_KEY_ENV_VAR,
    CREDENTIAL_LOCAL_KEY_FILE_ENV_VAR,
    KmsSecretCipher,
    LocalFileSecretCipher,
    SecretCipher,
    build_secret_cipher,
)
from omnigent.stores.credential_store.sqlalchemy_store import CredentialStore
from omnigent.stores.credential_store.vault_cipher import (
    CREDENTIAL_VAULT_KEY_ENV_VAR,
    VaultSecretCipher,
)

CTX_ALICE = {"workspace_id": "0", "user_id": "alice", "provider": "mcp:brainy", "account_id": ""}
CTX_BOB = {"workspace_id": "0", "user_id": "bob", "provider": "mcp:brainy", "account_id": ""}


def _write_key_file(path: Path, data: bytes, *, mode: int = 0o600) -> Path:
    path.write_bytes(data)
    os.chmod(path, mode)
    return path


def _clear_backend_env(mp: pytest.MonkeyPatch) -> None:
    for var in (
        CREDENTIAL_CIPHER_ENV_VAR,
        CREDENTIAL_KMS_KEY_ENV_VAR,
        CREDENTIAL_VAULT_KEY_ENV_VAR,
        CREDENTIAL_LOCAL_KEY_FILE_ENV_VAR,
    ):
        mp.delenv(var, raising=False)


@pytest.mark.parametrize(
    "encoding",
    ["raw", "hex", "hex_newline", "b64", "b64_newline", "urlsafe_b64", "urlsafe_b64_unpadded"],
)
def test_local_cipher_key_formats_and_roundtrip(tmp_path: Path, encoding: str) -> None:
    key = bytes(range(32))
    if encoding == "raw":
        payload = key
    elif encoding == "hex":
        payload = key.hex().encode("ascii")
    elif encoding == "hex_newline":
        payload = (key.hex() + "\n").encode("ascii")
    elif encoding == "b64":
        payload = base64.b64encode(key)
    elif encoding == "b64_newline":
        payload = base64.b64encode(key) + b"\n"
    elif encoding == "urlsafe_b64":
        payload = base64.urlsafe_b64encode(key)
    else:
        payload = base64.urlsafe_b64encode(key).rstrip(b"=")

    key_file = _write_key_file(tmp_path / f"key-{encoding}.bin", payload)
    cipher = LocalFileSecretCipher(key_file)
    assert isinstance(cipher, SecretCipher)

    ct1 = cipher.encrypt("super-secret-token-é", context=CTX_ALICE)
    ct2 = cipher.encrypt("super-secret-token-é", context=CTX_ALICE)
    assert ct1 != "super-secret-token-é"
    assert ct1 != ct2  # Fresh 12-byte random nonce per encrypt
    assert cipher.decrypt(ct1, context=CTX_ALICE) == "super-secret-token-é"
    assert cipher.decrypt(ct2, context=CTX_ALICE) == "super-secret-token-é"


def test_local_cipher_context_aad_binding(tmp_path: Path) -> None:
    key_file = _write_key_file(tmp_path / "key.bin", os.urandom(32))
    cipher = LocalFileSecretCipher(key_file)

    ct = cipher.encrypt("alice-secret", context=CTX_ALICE)
    # Wrong user / provider / workspace / account all soft-fail to None
    assert cipher.decrypt(ct, context=CTX_BOB) is None
    assert cipher.decrypt(ct, context={**CTX_ALICE, "provider": "mcp:suite"}) is None
    assert cipher.decrypt(ct, context={**CTX_ALICE, "workspace_id": "1"}) is None
    assert cipher.decrypt(ct, context={**CTX_ALICE, "account_id": "org1"}) is None

    # Empty account_id matches omitted account_id (consistent with KMS & Vault)
    without_empty = {k: v for k, v in CTX_ALICE.items() if v != ""}
    assert cipher.decrypt(ct, context=without_empty) == "alice-secret"

    # Key order independence (canonical sorted JSON)
    reordered = dict(reversed(list(CTX_ALICE.items())))
    assert cipher.decrypt(ct, context=reordered) == "alice-secret"

    # Named account is distinct and round-trips
    named = {**CTX_ALICE, "account_id": "org1"}
    ct_named = cipher.encrypt("org-secret", context=named)
    assert cipher.decrypt(ct_named, context=named) == "org-secret"
    assert cipher.decrypt(ct_named, context=CTX_ALICE) is None


def test_local_cipher_context_is_required(tmp_path: Path) -> None:
    key_file = _write_key_file(tmp_path / "key.bin", os.urandom(32))
    cipher = LocalFileSecretCipher(key_file)
    with pytest.raises(TypeError):
        cipher.encrypt("x")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        cipher.decrypt("oslocal:v1:AAAA")  # type: ignore[call-arg]


def test_local_cipher_tampered_corrupt_and_wrong_key_return_none(tmp_path: Path) -> None:
    key_a = _write_key_file(tmp_path / "key-a.bin", os.urandom(32))
    key_b = _write_key_file(tmp_path / "key-b.bin", os.urandom(32))
    cipher_a = LocalFileSecretCipher(key_a)
    cipher_b = LocalFileSecretCipher(key_b)

    ct = cipher_a.encrypt("sensitive-value", context=CTX_ALICE)
    prefix, b64_part = ct.rsplit(":", 1)
    blob = bytearray(base64.b64decode(b64_part))

    # Flip bit in nonce
    tampered_nonce = bytearray(blob)
    tampered_nonce[0] ^= 0x01
    tampered_nonce_ct = f"{prefix}:{base64.b64encode(tampered_nonce).decode()}"
    assert cipher_a.decrypt(tampered_nonce_ct, context=CTX_ALICE) is None

    # Flip bit in ciphertext/tag
    tampered_ct = bytearray(blob)
    tampered_ct[-1] ^= 0x80
    assert (
        cipher_a.decrypt(f"{prefix}:{base64.b64encode(tampered_ct).decode()}", context=CTX_ALICE)
        is None
    )

    # Truncated blob, corrupt base64, foreign prefix, wrong key
    short_ct = f"{prefix}:{base64.b64encode(b'short').decode()}"
    assert cipher_a.decrypt(short_ct, context=CTX_ALICE) is None
    assert cipher_a.decrypt(f"{prefix}:!!!not-base64!!!", context=CTX_ALICE) is None
    assert cipher_a.decrypt("osvault:abc:xyz", context=CTX_ALICE) is None
    assert cipher_b.decrypt(ct, context=CTX_ALICE) is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX mode bits check")
@pytest.mark.parametrize("bad_mode", [0o644, 0o640, 0o604, 0o660, 0o777])
def test_local_cipher_rejects_group_or_world_accessible_key_file(
    tmp_path: Path, bad_mode: int
) -> None:
    key_file = _write_key_file(tmp_path / "loose.key", os.urandom(32), mode=bad_mode)
    # Guard against restrictive umask/FS that cleared the bits we tried to set
    if (stat.S_IMODE(key_file.stat().st_mode) & 0o077) == 0:
        pytest.skip("filesystem did not preserve group/other permission bits")
    with pytest.raises(PermissionError, match="chmod 0600"):
        LocalFileSecretCipher(key_file)


def test_local_cipher_rejects_missing_directory_or_invalid_key(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="could not be read"):
        LocalFileSecretCipher(tmp_path / "does-not-exist.key")

    with pytest.raises(ValueError, match="regular file"):
        LocalFileSecretCipher(tmp_path)

    bad_secret = b"too-short-secret-value"
    short_file = _write_key_file(tmp_path / "short.key", bad_secret)
    with pytest.raises(ValueError, match="32 raw bytes") as exc_info:
        LocalFileSecretCipher(short_file)
    assert "too-short-secret-value" not in str(exc_info.value)


def test_build_secret_cipher_local_selection_and_autodetect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_backend_env(monkeypatch)
    key_file = _write_key_file(tmp_path / "local.key", os.urandom(32))

    # Unset -> disabled
    assert build_secret_cipher() is None

    # Auto-detect local when only local key file is set
    monkeypatch.setenv(CREDENTIAL_LOCAL_KEY_FILE_ENV_VAR, str(key_file))
    cipher = build_secret_cipher()
    assert isinstance(cipher, LocalFileSecretCipher)

    # Ambiguous when combined with KMS without selector
    monkeypatch.setenv(CREDENTIAL_KMS_KEY_ENV_VAR, "alias/test")
    with pytest.raises(ValueError, match="multiple credential backends"):
        build_secret_cipher()

    # Explicit selector resolves ambiguity
    monkeypatch.setenv(CREDENTIAL_CIPHER_ENV_VAR, "local")
    assert isinstance(build_secret_cipher(), LocalFileSecretCipher)

    monkeypatch.setenv(CREDENTIAL_CIPHER_ENV_VAR, "kms")
    assert isinstance(build_secret_cipher(), KmsSecretCipher)

    # Explicit local without key file raises
    _clear_backend_env(monkeypatch)
    monkeypatch.setenv(CREDENTIAL_CIPHER_ENV_VAR, "local")
    with pytest.raises(ValueError, match="key is unset"):
        build_secret_cipher()

    # KMS / Vault unchanged when local env var is unset
    _clear_backend_env(monkeypatch)
    monkeypatch.setenv(CREDENTIAL_VAULT_KEY_ENV_VAR, "omnigent-cred")
    assert isinstance(build_secret_cipher(), VaultSecretCipher)


def test_local_cipher_with_credential_store_per_user_isolation(
    db_uri: str, tmp_path: Path
) -> None:
    key_file = _write_key_file(tmp_path / "store.key", base64.urlsafe_b64encode(os.urandom(32)))
    store = CredentialStore(db_uri, LocalFileSecretCipher(key_file))
    store.upsert("alice", "mcp:brainy", secret={"access_token": "alice-tok"}, metadata={})
    store.upsert("bob", "mcp:brainy", secret={"access_token": "bob-tok"}, metadata={})

    alice = store.get("alice", "mcp:brainy", with_secret=True)
    bob = store.get("bob", "mcp:brainy", with_secret=True)
    assert alice is not None and alice.secret == {"access_token": "alice-tok"}
    assert bob is not None and bob.secret == {"access_token": "bob-tok"}

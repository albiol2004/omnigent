"""Encryption for integration secrets stored at rest.

Integration credentials (GitHub App tokens, MCP connector secrets) are encrypted
before they touch the database. Each secret is bound to its row's identity —
``(workspace_id, user_id, provider, account_id)`` — passed as the encryption
``context``, so a ciphertext can only be decrypted by presenting the same
identity. That is per-user identity-bound encryption with no unbound global-key
path.

Supported backends:
- AWS KMS (``OMNIGENT_CREDENTIAL_KMS_KEY_ID``)
- HashiCorp Vault Transit (``OMNIGENT_CREDENTIAL_VAULT_KEY``)
- Local AES-256-GCM key file (``OMNIGENT_CREDENTIAL_LOCAL_KEY_FILE``), for
  self-hosted deployments without KMS or Vault.

Unset ⇒ the credential store, and every integration built on it, is disabled.
See ``designs/CREDENTIAL_STORE.md``.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import stat
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

_logger = logging.getLogger(__name__)

#: A row's identity, passed as the encryption ``context`` so each
#: ``(workspace, user, provider, account)`` is bound to its own ciphertext.
SecretContext = Mapping[str, str]

#: Names the AWS KMS key (id, ARN, or ``alias/…``) used to encrypt integration
#: secrets. Owned by the credential store, not any one provider, so every
#: "Connect …" integration shares it. Unset ⇒ the store is disabled.
CREDENTIAL_KMS_KEY_ENV_VAR = "OMNIGENT_CREDENTIAL_KMS_KEY_ID"

#: Path to a 32-byte symmetric key file (raw, hex, or base64/urlsafe-base64)
#: used by :class:`LocalFileSecretCipher` for self-hosted deployments.
CREDENTIAL_LOCAL_KEY_FILE_ENV_VAR = "OMNIGENT_CREDENTIAL_LOCAL_KEY_FILE"

#: Optional explicit backend selector for the credential store's cipher
#: (``kms`` | ``vault`` | ``local``). Set it to pick a backend per server; its
#: key env var is then required. Unset ⇒ the single configured backend is
#: auto-detected, and configuring more than one without this selector is an
#: error.
CREDENTIAL_CIPHER_ENV_VAR = "OMNIGENT_CREDENTIAL_CIPHER"

#: Envelope prefix for :class:`LocalFileSecretCipher` ciphertexts:
#: ``oslocal:v1:<base64(nonce_12 || ciphertext || tag_16)>``.
_LOCAL_ENVELOPE_PREFIX = "oslocal:v1:"
_LOCAL_NONCE_LEN = 12
_LOCAL_GCM_TAG_LEN = 16
_LOCAL_KEY_LEN = 32

#: KMS error codes that mean "this ciphertext can't be read under this identity"
#: — a wrong/rotated key, a mismatched encryption context, or a corrupt blob.
#: These degrade to "reconnect" (``decrypt`` → ``None``); anything else
#: (AccessDenied, disabled key, throttling) is operational and propagates.
_SOFT_FAIL_KMS_CODES = frozenset({"InvalidCiphertextException", "IncorrectKeyException"})


class SecretTooLargeError(ValueError):
    """The serialized secret exceeds the configured encryption backend limit."""


@runtime_checkable
class SecretCipher(Protocol):
    """Port for encrypting integration secrets at rest.

    The credential store depends on this, not on a concrete backend, so the KMS
    implementation can be swapped (e.g. for GCP/Azure KMS or Vault Transit)
    without a schema change. See ``designs/CREDENTIAL_STORE.md``.

    ``context`` is the row's identity (``workspace``/``user``/``provider``/
    ``account``) and is **required** — every secret is bound to a user, there is
    no unbound/global-key path. Decryption must be given the *same* context; a
    mismatch yields ``None`` (⇒ reconnect), never a wrong plaintext.
    """

    def encrypt(self, plaintext: str, *, context: SecretContext) -> str:
        """Return the ciphertext for *plaintext*, bound to *context*."""
        ...

    def decrypt(self, ciphertext: str, *, context: SecretContext) -> str | None:
        """Return the plaintext, or ``None`` when the ciphertext/context is unusable."""
        ...


def build_kms_secret_cipher() -> KmsSecretCipher | None:
    """Build the AWS KMS cipher from ``OMNIGENT_CREDENTIAL_KMS_KEY_ID``, or ``None``.

    ``None`` when the key is unset — the KMS backend is simply not configured.
    boto3 stays lazy: this only reads env and constructs (no SDK import and no AWS
    call until the first encrypt/decrypt).
    """
    key_id = os.environ.get(CREDENTIAL_KMS_KEY_ENV_VAR, "").strip()
    return KmsSecretCipher(key_id) if key_id else None


def build_local_secret_cipher() -> LocalFileSecretCipher | None:
    """Build the local AES-256-GCM cipher from ``OMNIGENT_CREDENTIAL_LOCAL_KEY_FILE``, or ``None``.

    ``None`` when the key file env var is unset — the local backend is simply not
    configured. When set, the key file is read and validated immediately so a
    missing, group/world-readable, or malformed key fails fast at startup.
    """
    key_file = os.environ.get(CREDENTIAL_LOCAL_KEY_FILE_ENV_VAR, "").strip()
    return LocalFileSecretCipher(key_file) if key_file else None


def build_secret_cipher() -> SecretCipher | None:
    """Construct the credential store's cipher from deployment config, or ``None``.

    The backend is configurable per server. Set ``OMNIGENT_CREDENTIAL_CIPHER`` to
    choose one explicitly (``kms``, ``vault``, or ``local``); its key env var
    (``OMNIGENT_CREDENTIAL_KMS_KEY_ID`` / ``OMNIGENT_CREDENTIAL_VAULT_KEY`` /
    ``OMNIGENT_CREDENTIAL_LOCAL_KEY_FILE``) is then required, and a mismatch raises
    rather than silently disabling the store. When the selector is unset, the single
    configured backend is auto-detected as a zero-config convenience; configuring
    more than one without a selector is an error (no silent precedence), and
    configuring none disables the store (``None`` — the caller decides how to
    surface that). Adding a backend is a new registry entry, not a new branch.
    See ``designs/CREDENTIAL_STORE.md``.
    """
    # hvac / boto3 stay optional: each builder only reads env and constructs, so
    # importing and calling them here pulls no SDK and makes no network call.
    from omnigent.stores.credential_store.vault_cipher import build_vault_secret_cipher

    builders: dict[str, Callable[[], SecretCipher | None]] = {
        "kms": build_kms_secret_cipher,
        "local": build_local_secret_cipher,
        "vault": build_vault_secret_cipher,
    }

    selected = os.environ.get(CREDENTIAL_CIPHER_ENV_VAR, "").strip().lower()
    if selected:
        builder = builders.get(selected)
        if builder is None:
            raise ValueError(
                f"{CREDENTIAL_CIPHER_ENV_VAR}={selected!r} is not a known credential "
                f"backend; expected one of {sorted(builders)}."
            )
        cipher = builder()
        if cipher is None:
            raise ValueError(
                f"{CREDENTIAL_CIPHER_ENV_VAR}={selected!r} but its key is unset — "
                "set the backend's key env var."
            )
        return cipher

    # No explicit selector: use the single configured backend, or None if none.
    configured = {name: c for name, build in builders.items() if (c := build()) is not None}
    if len(configured) > 1:
        raise ValueError(
            f"multiple credential backends are configured ({sorted(configured)}); "
            f"set {CREDENTIAL_CIPHER_ENV_VAR} to choose one."
        )
    return next(iter(configured.values()), None)


def _kms_context(context: SecretContext) -> dict[str, str]:
    """Encryption context for a KMS call.

    KMS rejects empty-string encryption-context values, so drop them — done
    consistently on encrypt and decrypt, the binding is unchanged, and the
    remaining fields (workspace/user/provider, plus ``account_id`` only when a
    named account is used) still uniquely identify the row.
    """
    return {k: v for k, v in context.items() if v != ""}


class KmsSecretCipher:
    """:class:`SecretCipher` backed by AWS KMS direct encrypt/decrypt.

    Each secret is a single ``kms:Encrypt`` call under ``key_id`` with the row
    identity as the encryption context; the ciphertext blob is stored base64.
    Serialized secrets must fit the 4096-byte KMS ``Encrypt`` limit. Larger
    credentials require another backend, such as Vault Transit. The KMS client
    is created lazily so importing this module never requires boto3 or AWS
    credentials — only constructing the cipher (which only happens when a key is
    configured) does.

    :param key_id: KMS key id, ARN, or ``alias/…``.
    :param client: Optional pre-built boto3 KMS client (tests inject a fake).
    """

    def __init__(self, key_id: str, *, client: Any | None = None) -> None:
        self._key_id = key_id
        self._client = client

    @property
    def _kms(self) -> Any:
        if self._client is None:
            try:
                import boto3
            except ImportError as exc:  # pragma: no cover - import guard
                raise ImportError(
                    "The AWS KMS credential backend needs boto3. Install it with "
                    "`pip install 'omnigent[kms]'`."
                ) from exc

            self._client = boto3.client("kms")
        return self._client

    def encrypt(self, plaintext: str, *, context: SecretContext) -> str:
        encoded = plaintext.encode("utf-8")
        if len(encoded) > 4096:
            raise SecretTooLargeError(
                "Credential exceeds the KMS limit of 4096 serialized bytes. "
                "Ask your administrator to configure Vault Transit for larger credentials."
            )
        response = self._kms.encrypt(
            KeyId=self._key_id,
            Plaintext=encoded,
            EncryptionContext=_kms_context(context),
        )
        return base64.b64encode(response["CiphertextBlob"]).decode("ascii")

    def decrypt(self, ciphertext: str, *, context: SecretContext) -> str | None:
        """Return the plaintext for *ciphertext*, or ``None`` if unreadable.

        Returns ``None`` (rather than raising) when the ciphertext was written
        under a different key/context or is corrupt, so a rotated key degrades
        to "reconnect" instead of a 500. Operational failures (access denied,
        disabled key, throttling) propagate — telling the user to reconnect
        wouldn't help and would hide a misconfiguration.
        """
        from botocore.exceptions import ClientError

        try:
            blob = base64.b64decode(ciphertext.encode("ascii"), validate=True)
        except ValueError:
            _logger.warning(
                "secretbox: stored ciphertext is not valid base64 (corrupt) — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None
        try:
            response = self._kms.decrypt(
                CiphertextBlob=blob,
                EncryptionContext=_kms_context(context),
                KeyId=self._key_id,
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in _SOFT_FAIL_KMS_CODES:
                _logger.warning(
                    "secretbox: KMS could not decrypt (code=%s: wrong key/context or "
                    "corrupt) — the affected integration will read as disconnected "
                    "until reconnected",
                    code,
                )
                return None
            raise
        return response["Plaintext"].decode("utf-8")


def _canonical_context_aad(context: SecretContext) -> bytes:
    """Canonical sorted-key JSON bytes of *context* for AES-GCM AAD.

    Empty values are dropped consistently on encrypt and decrypt — matching KMS
    and Vault Transit — so ``account_id=""`` and an absent account bind
    identically while a named account yields a distinct AAD.
    """
    items = {k: v for k, v in context.items() if v != ""}
    return json.dumps(items, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _parse_local_key_bytes(raw: bytes, path: Path) -> bytes:
    """Decode a 32-byte key from raw bytes, 64-char hex, or (urlsafe-)base64."""
    if len(raw) == _LOCAL_KEY_LEN:
        return raw
    try:
        text = raw.decode("ascii").strip()
    except UnicodeDecodeError as exc:
        raise ValueError(
            f"Local credential key file {path} must contain 32 raw bytes, 64 hex "
            "characters, or base64/urlsafe-base64 decoding to 32 bytes."
        ) from exc
    if len(text) == _LOCAL_KEY_LEN * 2:
        try:
            decoded = bytes.fromhex(text)
        except ValueError:
            decoded = b""
        if len(decoded) == _LOCAL_KEY_LEN:
            return decoded
    if text:
        padded = text + "=" * (-len(text) % 4)
        for decoder, altchars in (
            (base64.b64decode, None),
            (base64.b64decode, b"-_"),
        ):
            try:
                if altchars is None:
                    decoded = decoder(padded.encode("ascii"), validate=True)
                else:
                    # Reject characters outside the urlsafe base64 alphabet.
                    urlsafe_chars = (
                        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_="
                    )
                    if any(c not in urlsafe_chars for c in padded):
                        continue
                    decoded = decoder(padded.encode("ascii"), altchars=altchars, validate=True)
            except (binascii.Error, ValueError):
                continue
            if len(decoded) == _LOCAL_KEY_LEN:
                return decoded
    raise ValueError(
        f"Local credential key file {path} must contain 32 raw bytes, 64 hex "
        "characters, or base64/urlsafe-base64 decoding to 32 bytes."
    )


def _load_local_key(key_file: str | os.PathLike[str]) -> bytes:
    """Read and validate the 32-byte symmetric key from *key_file*."""
    path = Path(key_file)
    try:
        info = path.stat()
    except OSError as exc:
        raise ValueError(
            f"Local credential key file {path} could not be read: {exc.strerror or exc}"
        ) from exc
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Local credential key file {path} must be a regular file.")
    if os.name == "posix" and (stat.S_IMODE(info.st_mode) & 0o077) != 0:
        raise PermissionError(
            f"Local credential key file {path} has overly permissive mode "
            f"{stat.S_IMODE(info.st_mode):04o}; restrict it to owner-only (e.g. chmod 0600)."
        )
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ValueError(
            f"Local credential key file {path} could not be read: {exc.strerror or exc}"
        ) from exc
    return _parse_local_key_bytes(raw, path)


class LocalFileSecretCipher:
    """:class:`SecretCipher` backed by a local 256-bit AES-GCM key file.

    Intended for self-hosted deployments without AWS KMS or HashiCorp Vault.
    Each secret is encrypted with a fresh 12-byte random nonce and the row's
    canonical JSON ``context`` passed as AEAD Associated Data (AAD), enforcing
    the same per-user identity-bound encryption contract as KMS and Vault:
    tampering, a wrong key, or a context mismatch returns ``None`` on decrypt
    (soft-fail to reconnect, never a wrong plaintext).

    :param key_file: Path to a file containing a 32-byte symmetric key (raw
        bytes, 64-char hex, or base64/urlsafe-base64).
    """

    def __init__(self, key_file: str | os.PathLike[str]) -> None:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        self._key_file = Path(key_file)
        key = _load_local_key(self._key_file)
        self._aesgcm = AESGCM(key)

    def encrypt(self, plaintext: str, *, context: SecretContext) -> str:
        nonce = os.urandom(_LOCAL_NONCE_LEN)
        aad = _canonical_context_aad(context)
        ct_and_tag = self._aesgcm.encrypt(nonce, plaintext.encode("utf-8"), aad)
        blob = base64.b64encode(nonce + ct_and_tag).decode("ascii")
        return f"{_LOCAL_ENVELOPE_PREFIX}{blob}"

    def decrypt(self, ciphertext: str, *, context: SecretContext) -> str | None:
        """Return the plaintext, or ``None`` if tampered, corrupt, or context-mismatched."""
        from cryptography.exceptions import InvalidTag

        if not ciphertext.startswith(_LOCAL_ENVELOPE_PREFIX):
            _logger.warning(
                "local cipher: stored ciphertext is not a recognized envelope (corrupt/foreign) — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None
        encoded = ciphertext[len(_LOCAL_ENVELOPE_PREFIX) :]
        try:
            blob = base64.b64decode(encoded.encode("ascii"), validate=True)
        except (binascii.Error, ValueError):
            _logger.warning(
                "local cipher: stored ciphertext is not valid base64 (corrupt) — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None
        if len(blob) < _LOCAL_NONCE_LEN + _LOCAL_GCM_TAG_LEN:
            _logger.warning(
                "local cipher: stored ciphertext is truncated (corrupt) — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None
        nonce = blob[:_LOCAL_NONCE_LEN]
        ct_and_tag = blob[_LOCAL_NONCE_LEN:]
        aad = _canonical_context_aad(context)
        try:
            plaintext_bytes = self._aesgcm.decrypt(nonce, ct_and_tag, aad)
        except InvalidTag:
            _logger.warning(
                "local cipher: could not decrypt (wrong key/context or tampered) — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None
        try:
            return plaintext_bytes.decode("utf-8")
        except UnicodeDecodeError:
            _logger.warning(
                "local cipher: decrypted payload is not valid UTF-8 — "
                "the affected integration will read as disconnected until reconnected"
            )
            return None

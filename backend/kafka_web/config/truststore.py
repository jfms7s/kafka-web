"""Convert JKS / JCEKS / PKCS12 / DER / PEM truststores to a PEM bundle (librdkafka only reads PEM).

Port of `truststore_b64_to_pem` from the Delta CDF notebook, made strict: every failure is a
`TruststoreError` with a stable code, and no message ever contains the password.
"""

import base64
import binascii
import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

import jks
from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.bindings._rust import openssl as rust_openssl
from cryptography.hazmat.primitives.serialization import Encoding, pkcs12

from kafka_web.errors import ValidationFailed

_JKS_MAGICS = (b"\xfe\xed\xfe\xed", b"\xce\xce\xce\xce")
_PEM_CERT_MARKER = re.compile(rb"-----BEGIN (?:X509 )?CERTIFICATE-----")
_PEM_TRUSTED_MARKER = re.compile(rb"-----BEGIN TRUSTED CERTIFICATE-----")


class TruststoreError(ValidationFailed):
    """Raised for any truststore problem; always reported against the `truststore` field."""

    def __init__(self, message: str, *, code: str):
        super().__init__(message, code=code, field="truststore")


@dataclass(frozen=True)
class CertSummary:
    subject: str  # RFC 4514 string, e.g. "CN=Test CA"
    not_after: datetime  # tz-aware UTC


def truststore_b64_to_pem(b64: str, password: str | None) -> str:
    try:
        data = base64.b64decode("".join(b64.split()), validate=True)
    except (binascii.Error, ValueError) as exc:  # ValueError: non-ASCII input
        raise TruststoreError(
            "Truststore is not valid base64", code="truststore_invalid_base64"
        ) from exc
    return truststore_to_pem(data, password)


def truststore_to_pem(data: bytes, password: str | None) -> str:
    password = password or None  # an empty form field means "no password"
    if not data.strip():
        raise TruststoreError("Truststore is empty", code="truststore_empty")
    magic = data[:4]

    if magic in _JKS_MAGICS:
        certs = _certs_from_jks(data, password)
    elif data.lstrip().startswith(b"-----BEGIN"):
        certs = _certs_from_pem(data)
    elif magic[:1] == b"\x30":
        certs = _certs_from_der(data, password)
    else:
        raise TruststoreError(
            f"Unrecognized truststore format, magic={magic.hex()}",
            code="truststore_unrecognized_format",
        )

    if not certs:
        raise TruststoreError("Truststore contains no certificates", code="truststore_empty")
    return "".join(c.public_bytes(Encoding.PEM).decode("ascii") for c in certs)


def summarize_pem(pem: str) -> list[CertSummary]:
    return [
        CertSummary(subject=c.subject.rfc4514_string(), not_after=c.not_valid_after_utc)
        for c in x509.load_pem_x509_certificates(pem.encode("ascii"))
    ]


def _certs_from_jks(data: bytes, password: str | None) -> list[x509.Certificate]:
    try:
        # With password=None pyjks skips the keystore integrity check. Trusted-cert entries are
        # unencrypted, so they are readable without it. Key entries are not needed (and not
        # decrypted): only trusted certificates belong in a truststore.
        store = jks.KeyStore.loads(data, password, try_decrypt_keys=False)
        return [x509.load_der_x509_certificate(entry.cert) for entry in store.certs.values()]
    except jks.KeystoreSignatureException as exc:
        raise TruststoreError(
            "Incorrect truststore password", code="truststore_invalid_password"
        ) from exc
    except Exception as exc:
        # pyjks and cryptography leak many exception shapes (struct, ValueError, ...) on corrupt
        # input. Never echo their text: it could contain data from the store.
        raise TruststoreError(
            "Unreadable JKS/JCEKS truststore", code="truststore_unrecognized_format"
        ) from exc


def _certs_from_pem(data: bytes) -> list[x509.Certificate]:
    # cryptography skips blocks with other labels, so a bundle mixing plain and OpenSSL
    # "TRUSTED CERTIFICATE" blocks yields the plain ones; only a TRUSTED-only file needs a hint.
    if not _PEM_CERT_MARKER.search(data):
        if _PEM_TRUSTED_MARKER.search(data):
            raise TruststoreError(
                "Truststore holds only OpenSSL TRUSTED CERTIFICATE blocks, which cannot be read; "
                "re-export each as a plain certificate (openssl x509 -in in.pem -out out.pem)",
                code="truststore_empty",
            )
        return []
    try:
        return x509.load_pem_x509_certificates(data)
    except ValueError as exc:
        raise TruststoreError(
            "Malformed PEM certificate", code="truststore_unrecognized_format"
        ) from exc


def _certs_from_der(data: bytes, password: str | None) -> list[x509.Certificate]:
    try:
        bundle = pkcs12.load_pkcs12(data, password.encode() if password else None)
    except UnsupportedAlgorithm as exc:
        raise _legacy_encryption_error() from exc
    except ValueError as exc:
        if "password" in str(exc).lower():
            # Without OpenSSL's legacy provider, cryptography reports an RC2/RC4 PKCS12 as
            # "Invalid password" even when the password is right, so no password can open it.
            if not _legacy_provider_available() and _uses_legacy_pbe(data):
                raise _legacy_encryption_error() from exc
            raise _password_error(password) from exc
        # Not a PKCS12 container; it may still be a single DER certificate.
        try:
            return [x509.load_der_x509_certificate(data)]
        except ValueError as der_exc:
            raise TruststoreError(
                f"Unrecognized truststore format, magic={data[:4].hex()}",
                code="truststore_unrecognized_format",
            ) from der_exc
    certs = [c.certificate for c in bundle.additional_certs]
    if bundle.cert is not None:
        certs.insert(0, bundle.cert.certificate)
    return certs


def _password_error(password: str | None) -> TruststoreError:
    if password is None:
        return TruststoreError(
            "Truststore requires a password", code="truststore_password_required"
        )
    return TruststoreError("Incorrect truststore password", code="truststore_invalid_password")


def _legacy_encryption_error() -> TruststoreError:
    return TruststoreError(
        "Truststore uses an encryption algorithm that is not supported (typically legacy "
        "RC2 PKCS12 from an old Java keytool); re-export it with modern (AES) encryption "
        "or as PEM/JKS",
        code="truststore_unrecognized_format",
    )


def _legacy_provider_available() -> bool:
    # cryptography has no public API for this. If the private flag ever goes away, assume the
    # provider is loaded, which keeps the old "incorrect password" answer.
    return bool(getattr(rust_openssl, "_legacy_provider_loaded", True))


# DER contents of the OIDs read below. The legacy PBEs are RFC 7292 appendix C's
# pbeWithSHAAnd{128,40}BitRC4 (.1, .2) and pbeWithSHAAnd{128,40}BitRC2-CBC (.5, .6): OpenSSL 3
# only has RC2 and RC4 in its legacy provider. 3-key 3DES (.3, the old Java default) works without.
_OID_DATA = bytes.fromhex("2a864886f70d010701")  # 1.2.840.113549.1.7.1
_OID_ENCRYPTED_DATA = bytes.fromhex("2a864886f70d010706")  # 1.2.840.113549.1.7.6
_OID_SHROUDED_KEY_BAG = bytes.fromhex("2a864886f70d010c0a0102")  # 1.2.840.113549.1.12.10.1.2
_LEGACY_PBE_OIDS = frozenset(
    bytes.fromhex("2a864886f70d010c01") + bytes([n])  # 1.2.840.113549.1.12.1.n
    for n in (1, 2, 5, 6)
)
_SEQUENCE, _OCTET_STRING, _OID, _EXPLICIT_0 = 0x30, 0x04, 0x06, 0xA0


def _uses_legacy_pbe(data: bytes) -> bool:
    """Whether a PKCS12 encrypts its certificates or keys with RC2/RC4, read without decrypting.

    Walks PFX -> AuthenticatedSafe -> each ContentInfo, taking the algorithm of every
    EncryptedData and every shrouded key bag (RFC 7292). Anything unparseable counts as "no".
    """
    try:
        _, auth_safe = _der_items(_der_one(data, _SEQUENCE))[:2]
        content_type, wrapped = _der_items(_der_expect(auth_safe, _SEQUENCE))[:2]
        if content_type != (_OID, _OID_DATA):
            return False
        safe = _der_one(_der_one(_der_expect(wrapped, _EXPLICIT_0), _OCTET_STRING), _SEQUENCE)
        return any(oid in _LEGACY_PBE_OIDS for oid in _pbe_oids(safe))
    except (ValueError, IndexError):
        return False


def _pbe_oids(authenticated_safe: bytes) -> Iterator[bytes]:
    for item in _der_items(authenticated_safe):
        content_type, wrapped = _der_items(_der_expect(item, _SEQUENCE))[:2]
        content = _der_items(_der_expect(wrapped, _EXPLICIT_0), limit=1)[0]
        if content_type == (_OID, _OID_ENCRYPTED_DATA):
            # EncryptedData ::= SEQUENCE { version, EncryptedContentInfo ::= SEQUENCE {
            #   contentType, contentEncryptionAlgorithm, [0] encryptedContent } }
            encrypted_content_info = _der_items(_der_expect(content, _SEQUENCE))[1]
            algorithm = _der_items(_der_expect(encrypted_content_info, _SEQUENCE))[1]
            yield _algorithm_oid(algorithm)
        elif content_type == (_OID, _OID_DATA):
            safe_contents = _der_one(_der_expect(content, _OCTET_STRING), _SEQUENCE)
            for bag in _der_items(safe_contents):
                bag_id, bag_value = _der_items(_der_expect(bag, _SEQUENCE))[:2]
                if bag_id == (_OID, _OID_SHROUDED_KEY_BAG):
                    # EncryptedPrivateKeyInfo ::= SEQUENCE { encryptionAlgorithm, encryptedData }
                    shrouded = _der_one(_der_expect(bag_value, _EXPLICIT_0), _SEQUENCE)
                    yield _algorithm_oid(_der_items(shrouded)[0])


def _algorithm_oid(algorithm: tuple[int, bytes]) -> bytes:
    return _der_expect(_der_items(_der_expect(algorithm, _SEQUENCE))[0], _OID)


def _der_expect(item: tuple[int, bytes], tag: int) -> bytes:
    if item[0] != tag:
        raise ValueError("unexpected DER tag")
    return item[1]


def _der_one(data: bytes, tag: int) -> bytes:
    """Contents of the first DER element in `data`, which must have `tag`."""
    return _der_expect(_der_items(data, limit=1)[0], tag)


def _der_length(data: bytes, pos: int) -> tuple[int, int]:
    """The DER length whose first byte is at `pos`, and the position of the contents after it."""
    length = data[pos]
    pos += 1
    if length & 0x80:  # long form; 0x80 alone is BER's indefinite length, not DER
        size = length & 0x7F
        if not 1 <= size <= 4 or len(data) - pos < size:
            raise ValueError("unsupported DER length")
        length = int.from_bytes(data[pos : pos + size], "big")
        pos += size
    return length, pos


def _der_items(data: bytes, *, limit: int | None = None) -> list[tuple[int, bytes]]:
    """Split concatenated DER elements into (tag, contents) pairs; ValueError if malformed."""
    items: list[tuple[int, bytes]] = []
    pos = 0
    while pos < len(data) and (limit is None or len(items) < limit):
        if len(data) - pos < 2 or data[pos] & 0x1F == 0x1F:  # multi-byte tags never occur here
            raise ValueError("truncated or unsupported DER")
        tag = data[pos]
        length, pos = _der_length(data, pos + 1)
        if len(data) - pos < length:
            raise ValueError("truncated DER")
        items.append((tag, data[pos : pos + length]))
        pos += length
    if not items:
        raise ValueError("empty DER")
    return items

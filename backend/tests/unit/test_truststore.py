import base64
import datetime as dt
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import jks
import pytest
from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12

from kafka_web.config import truststore
from kafka_web.config.truststore import (
    CertSummary,
    TruststoreError,
    summarize_pem,
    truststore_b64_to_pem,
    truststore_to_pem,
)
from tests.conftest import make_jks, make_pkcs12_truststore


def fingerprints(certs: list[x509.Certificate]) -> list[bytes]:
    return [c.fingerprint(hashes.SHA256()) for c in certs]


def pem_fingerprints(pem: str) -> list[bytes]:
    return fingerprints(x509.load_pem_x509_certificates(pem.encode()))


def der(cert: x509.Certificate) -> bytes:
    return cert.public_bytes(serialization.Encoding.DER)


def pem(cert: x509.Certificate) -> bytes:
    return cert.public_bytes(serialization.Encoding.PEM)


# OpenSSL X509_CERT_AUX for `-addtrust serverAuth`: SEQUENCE { SEQUENCE { OID serverAuth } }
_TRUST_AUX_SERVER_AUTH = bytes.fromhex("300c300a06082b06010505070301")


def trusted_pem(cert: x509.Certificate) -> bytes:
    """An OpenSSL `TRUSTED CERTIFICATE` block (`openssl x509 -trustout`): DER cert + trust aux."""
    body = base64.encodebytes(der(cert) + _TRUST_AUX_SERVER_AUTH)
    return b"-----BEGIN TRUSTED CERTIFICATE-----\n" + body + b"-----END TRUSTED CERTIFICATE-----\n"


def test_jks_with_password(certs):
    out = truststore_to_pem(make_jks([certs.ca_cert], "changeit"), "changeit")

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])
    assert out.endswith("-----END CERTIFICATE-----\n")


def test_jceks_with_password(certs):
    out = truststore_to_pem(make_jks([certs.ca_cert], "changeit", jceks=True), "changeit")

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


def test_jks_two_certs_order_independent(certs):
    data = make_jks([certs.ca_cert, certs.leaf_cert], "changeit")

    out = truststore_to_pem(data, "changeit")

    assert set(pem_fingerprints(out)) == set(fingerprints([certs.ca_cert, certs.leaf_cert]))
    assert len(pem_fingerprints(out)) == 2


def test_jks_private_key_entries_are_ignored(certs):
    key_der = certs.leaf_key.private_bytes(
        serialization.Encoding.DER,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    store = jks.KeyStore.new(
        "jks",
        [
            jks.TrustedCertEntry.new("ca", der(certs.ca_cert)),
            jks.PrivateKeyEntry.new("leaf", [der(certs.leaf_cert)], key_der),
        ],
    )

    out = truststore_to_pem(store.saves("changeit"), "changeit")

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


def test_jks_wrong_password(certs):
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(make_jks([certs.ca_cert], "changeit"), "wrong")

    assert exc.value.code == "truststore_invalid_password"
    assert exc.value.field == "truststore"


def test_jks_missing_password(certs):
    # pyjks skips the integrity check when the password is None, and trusted-cert entries are
    # stored unencrypted, so a password-less JKS is converted rather than rejected.
    out = truststore_to_pem(make_jks([certs.ca_cert], "changeit"), None)

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


_BACKEND_DIR = Path(__file__).resolve().parents[2]

# Runs in a fresh interpreter so no other test's imports can put twofish in sys.modules (or keep
# it out). Exit 0: converted without twofish; 3: twofish was imported; anything else: a crash.
_TWOFISH_CANARY = textwrap.dedent(
    """
    import sys
    from pathlib import Path

    from kafka_web.config.truststore import truststore_to_pem

    password = sys.argv[2] or None
    truststore_to_pem(Path(sys.argv[1]).read_bytes(), password)
    sys.exit(3 if "twofish" in sys.modules else 0)
    """
)


@pytest.mark.parametrize("jceks", [False, True], ids=["jks", "jceks"])
@pytest.mark.parametrize("password", ["changeit", ""], ids=["checked", "unchecked"])
def test_jks_loading_never_imports_twofish(certs, tmp_path, jceks, password):
    # pyjks depends on twofish (2013, a C extension that fails on Python 3.12+ with "No module
    # named 'imp'"). pyjks only imports it lazily for BKS/UBER stores, which is why JKS/JCEKS
    # truststores still load. This fails if that ever stops being true.
    store = tmp_path / "truststore.jks"
    store.write_bytes(make_jks([certs.ca_cert], "changeit", jceks=jceks))

    result = subprocess.run(
        [sys.executable, "-c", _TWOFISH_CANARY, str(store), password],
        cwd=_BACKEND_DIR,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        "twofish was imported"
        if result.returncode == 3
        else f"exit {result.returncode}: {result.stderr}"
    )


def test_pkcs12_with_password(certs):
    data = make_pkcs12_truststore([certs.ca_cert, certs.leaf_cert], "changeit")

    out = truststore_to_pem(data, "changeit")

    assert set(pem_fingerprints(out)) == set(fingerprints([certs.ca_cert, certs.leaf_cert]))


def test_pkcs12_without_password(certs):
    out = truststore_to_pem(make_pkcs12_truststore([certs.ca_cert], None), None)

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


def test_pkcs12_wrong_password(certs):
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(make_pkcs12_truststore([certs.ca_cert], "changeit"), "wrong")

    assert exc.value.code == "truststore_invalid_password"
    assert exc.value.field == "truststore"


def test_pkcs12_missing_password(certs):
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(make_pkcs12_truststore([certs.ca_cert], "changeit"), None)

    assert exc.value.code == "truststore_password_required"


def test_der_single_cert(certs):
    out = truststore_to_pem(der(certs.ca_cert), None)

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


def test_pem_passthrough_normalized(certs):
    raw = b"  \r\n" + pem(certs.ca_cert).replace(b"\n", b"\r\n") + pem(certs.leaf_cert)

    out = truststore_to_pem(raw, None)

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert, certs.leaf_cert])
    assert "\r" not in out


@pytest.mark.parametrize("trusted_first", [False, True], ids=["plain-first", "trusted-first"])
def test_pem_mixing_plain_and_trusted_certificates_keeps_the_plain_one(certs, trusted_first):
    blocks = [pem(certs.ca_cert), trusted_pem(certs.leaf_cert)]
    if trusted_first:
        blocks.reverse()

    out = truststore_to_pem(b"".join(blocks), None)

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


def test_pem_with_no_certificates():
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(b"-----BEGIN FOO-----\n-----END FOO-----\n", None)

    assert exc.value.code == "truststore_empty"
    assert exc.value.field == "truststore"


def test_jks_with_no_trusted_certs_is_empty():
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(jks.KeyStore.new("jks", []).saves("changeit"), "changeit")

    assert exc.value.code == "truststore_empty"


def test_corrupt_pem_certificate_is_unrecognized():
    bad = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"

    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(bad, None)

    assert exc.value.code == "truststore_unrecognized_format"


def test_garbage_bytes():
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(b"hello world", None)

    assert exc.value.code == "truststore_unrecognized_format"
    assert "magic=" in exc.value.message
    assert exc.value.field == "truststore"


def test_garbage_der_is_unrecognized():
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(b"\x30\x03abc", None)

    assert exc.value.code == "truststore_unrecognized_format"


def test_truncated_jks_is_unrecognized(certs):
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(make_jks([certs.ca_cert], "changeit")[:20], "changeit")

    assert exc.value.code == "truststore_unrecognized_format"


def test_b64_invalid():
    with pytest.raises(TruststoreError) as exc:
        truststore_b64_to_pem("not base64!!", None)

    assert exc.value.code == "truststore_invalid_base64"
    assert exc.value.field == "truststore"


def test_b64_with_newlines_ok(certs):
    encoded = base64.b64encode(make_jks([certs.ca_cert], "changeit")).decode()
    wrapped = "\n".join(textwrap.wrap(encoded, 76)) + "\n"

    out = truststore_b64_to_pem(wrapped, "changeit")

    assert pem_fingerprints(out) == fingerprints([certs.ca_cert])


@pytest.mark.parametrize("b64", ["", "  \n\t \r\n"], ids=["empty", "whitespace"])
def test_b64_empty_is_truststore_empty(b64):
    with pytest.raises(TruststoreError) as exc:
        truststore_b64_to_pem(b64, None)

    assert exc.value.code == "truststore_empty"
    assert exc.value.message == "Truststore is empty"
    assert exc.value.field == "truststore"


@pytest.mark.parametrize("data", [b"", b" \r\n\t"], ids=["empty", "whitespace"])
def test_empty_bytes_are_truststore_empty(data):
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(data, None)

    assert exc.value.code == "truststore_empty"
    assert exc.value.message == "Truststore is empty"


def test_b64_url_safe_alphabet_is_invalid_base64(certs):
    # Pinned: the API takes standard base64 (README); "-" and "_" are refused, not translated.
    data = make_jks([certs.ca_cert, certs.leaf_cert], "changeit")
    url_safe = base64.urlsafe_b64encode(data).decode()
    assert "-" in url_safe or "_" in url_safe

    with pytest.raises(TruststoreError) as exc:
        truststore_b64_to_pem(url_safe, "changeit")

    assert exc.value.code == "truststore_invalid_base64"


def test_summarize_pem(certs):
    out = truststore_to_pem(der(certs.ca_cert), None)

    [summary] = summarize_pem(out)

    assert isinstance(summary, CertSummary)
    assert summary.subject == "CN=Test CA"
    assert summary.not_after.utcoffset() == dt.timedelta(0)
    expected = dt.datetime.now(dt.UTC) + dt.timedelta(days=365)
    assert abs(summary.not_after - expected) < dt.timedelta(days=1)


def test_error_message_never_contains_password(certs):
    secret = "s3cr3t-xyz"
    cases = [
        (make_jks([certs.ca_cert], "changeit"), secret),
        (make_pkcs12_truststore([certs.ca_cert], "changeit"), secret),
        (b"hello world", secret),
    ]
    for data, password in cases:
        with pytest.raises(TruststoreError) as exc:
            truststore_to_pem(data, password)

        assert secret not in str(exc.value)
        assert secret not in exc.value.message


_LEAKY_SECRET = "s3cr3t-xyz"


def _raise(exc: BaseException):
    def raiser(*args, **kwargs):
        raise exc

    return raiser


@pytest.mark.parametrize(
    ("target", "attr", "exc", "data"),
    [
        (jks.KeyStore, "loads", ValueError(f"bad entry {_LEAKY_SECRET}"), b"\xfe\xed\xfe\xed"),
        (
            jks.KeyStore,
            "loads",
            jks.KeystoreSignatureException(f"hash mismatch for {_LEAKY_SECRET}"),
            b"\xce\xce\xce\xce",
        ),
        (pkcs12, "load_pkcs12", ValueError(f"bad password {_LEAKY_SECRET}"), b"\x30\x03abc"),
        (pkcs12, "load_pkcs12", ValueError(f"not pkcs12 {_LEAKY_SECRET}"), b"\x30\x03abc"),
        (pkcs12, "load_pkcs12", UnsupportedAlgorithm(f"RC2 {_LEAKY_SECRET}"), b"\x30\x03abc"),
        (
            x509,
            "load_pem_x509_certificates",
            ValueError(f"bad PEM {_LEAKY_SECRET}"),
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        ),
    ],
    ids=["jks-corrupt", "jceks-signature", "pkcs12-password", "der-fallback", "pkcs12-rc2", "pem"],
)
def test_library_exception_text_never_reaches_the_message(monkeypatch, target, attr, exc, data):
    # The libraries' own messages could echo the password or store contents; every handler must
    # replace them with a constant message (the original stays only as __cause__).
    monkeypatch.setattr(target, attr, _raise(exc))
    if target is pkcs12:  # the DER-certificate fallback must not echo its error either
        monkeypatch.setattr(
            x509, "load_der_x509_certificate", _raise(ValueError(f"bad DER {_LEAKY_SECRET}"))
        )

    with pytest.raises(TruststoreError) as raised:
        truststore_to_pem(data, _LEAKY_SECRET)

    cause = raised.value.__cause__
    assert exc in (cause, cause.__context__)  # the patched library call was reached
    assert _LEAKY_SECRET not in str(raised.value)
    assert _LEAKY_SECRET not in raised.value.message


def test_b64_non_ascii_is_invalid_base64():
    with pytest.raises(TruststoreError) as exc:
        truststore_b64_to_pem("é==", None)

    assert exc.value.code == "truststore_invalid_base64"
    assert exc.value.field == "truststore"


@pytest.mark.parametrize("password", ["changeit", None])
def test_jks_with_unparseable_cert_entry(password):
    store = jks.KeyStore.new("jks", [jks.TrustedCertEntry.new("bad", b"notacert")])

    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(store.saves("changeit"), password)

    assert exc.value.code == "truststore_unrecognized_format"
    assert exc.value.field == "truststore"


def test_every_truncation_of_a_jks_is_a_truststore_error(certs):
    data = make_jks([certs.ca_cert], "changeit")

    for password in (None, "changeit"):
        for cut in range(len(data) - 1):
            try:
                truststore_to_pem(data[:cut], password)
            except TruststoreError:
                continue
            except Exception as exc:
                pytest.fail(f"truncation at {cut} (password={password!r}) leaked {exc!r}")


@pytest.mark.filterwarnings("ignore::cryptography.utils.CryptographyDeprecationWarning")
def test_every_single_byte_corruption_of_a_jks_is_a_truststore_error(certs):
    data = make_jks([certs.ca_cert], "changeit")

    for password in (None, "changeit"):
        for pos in range(len(data)):
            mutated = data[:pos] + bytes([data[pos] ^ 0xFF]) + data[pos + 1 :]
            try:
                truststore_to_pem(mutated, password)
            except TruststoreError:
                continue
            except Exception as exc:
                pytest.fail(f"corruption at {pos} (password={password!r}) leaked {exc!r}")


# Made with OpenSSL 3.5: `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes
# -subj "/CN=RC2 Test CA" -days 36500 -out c.pem` then `openssl pkcs12 -export -legacy
# -certpbe PBE-SHA1-RC2-40 -nokeys -in c.pem -passout pass:changeit`; cryptography can't write RC2.
_RC2_PKCS12 = Path(__file__).resolve().parents[1] / "fixtures" / "truststore-rc2-40.p12"


def test_pkcs12_with_legacy_rc2_encryption_converts():
    # The cryptography wheels load OpenSSL's legacy provider, so an RC2-40 PKCS12 from an old
    # Java keytool is readable as is.
    out = truststore_to_pem(_RC2_PKCS12.read_bytes(), "changeit")

    assert [s.subject for s in summarize_pem(out)] == ["CN=RC2 Test CA"]


def test_pkcs12_with_unsupported_legacy_encryption(monkeypatch):
    # Guards the UnsupportedAlgorithm handler, simulated: no installed build raises it for the RC2
    # fixture (with CRYPTOGRAPHY_OPENSSL_NO_LEGACY=1, cryptography 50 raises ValueError instead).
    def raise_unsupported(*args, **kwargs):
        raise UnsupportedAlgorithm("RC2 is disabled")

    monkeypatch.setattr(pkcs12, "load_pkcs12", raise_unsupported)

    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(b"\x30\x03abc", "changeit")

    assert exc.value.code == "truststore_unrecognized_format"
    assert "AES" in exc.value.message
    assert exc.value.field == "truststore"


def test_pkcs12_with_legacy_rc2_encryption_and_wrong_password():
    # With the legacy provider loaded, an RC2 file that fails to open has a wrong password.
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(_RC2_PKCS12.read_bytes(), "wrong")

    assert exc.value.code == "truststore_invalid_password"


def _pkcs12_with(cert: x509.Certificate, password: str, pbe: pkcs12.PBES) -> bytes:
    encryption = (
        serialization.PrivateFormat.PKCS12.encryption_builder()
        .key_cert_algorithm(pbe)
        .build(password.encode())
    )
    return pkcs12.serialize_key_and_certificates(
        name=None, key=None, cert=None, cas=[cert], encryption_algorithm=encryption
    )


# CRYPTOGRAPHY_OPENSSL_NO_LEGACY only applies when cryptography is first imported, so these run in
# a fresh interpreter. It prints the error code and message, or "converted".
_CONVERT_IN_SUBPROCESS = textwrap.dedent(
    """
    import sys
    from pathlib import Path

    from kafka_web.config.truststore import TruststoreError, truststore_to_pem

    try:
        truststore_to_pem(Path(sys.argv[1]).read_bytes(), sys.argv[2] or None)
    except TruststoreError as exc:
        print(exc.code)
        print(exc.message)
    else:
        print("converted")
    """
)


def _convert_in_subprocess(path: Path, password: str, *, no_legacy: bool) -> list[str]:
    env = {k: v for k, v in os.environ.items() if k != "CRYPTOGRAPHY_OPENSSL_NO_LEGACY"}
    if no_legacy:
        env["CRYPTOGRAPHY_OPENSSL_NO_LEGACY"] = "1"
    result = subprocess.run(
        [sys.executable, "-c", _CONVERT_IN_SUBPROCESS, str(path), password],
        cwd=_BACKEND_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def test_pkcs12_rc2_without_legacy_provider_says_legacy_encryption_not_wrong_password():
    # Without OpenSSL's legacy provider, cryptography raises the same "Invalid password or PKCS12
    # data" ValueError for an RC2 file whatever the password; the user must be told to re-export.
    lines = _convert_in_subprocess(_RC2_PKCS12, "changeit", no_legacy=True)

    assert lines[0] == "truststore_unrecognized_format"
    assert "RC2" in lines[1]
    assert "AES" in lines[1]


# 3DES is the old Java keytool default; unlike RC2 it needs no legacy provider.
@pytest.mark.parametrize(
    "pbe",
    [pkcs12.PBES.PBESv2SHA256AndAES256CBC, pkcs12.PBES.PBESv1SHA1And3KeyTripleDESCBC],
    ids=["aes", "3des"],
)
@pytest.mark.parametrize("no_legacy", [False, True], ids=["legacy", "no-legacy"])
def test_pkcs12_modern_wrong_password_is_invalid_password_with_or_without_legacy_provider(
    certs, tmp_path, no_legacy, pbe
):
    store = tmp_path / "truststore.p12"
    store.write_bytes(_pkcs12_with(certs.ca_cert, "changeit", pbe))

    assert _convert_in_subprocess(store, "wrong", no_legacy=no_legacy)[0] == (
        "truststore_invalid_password"
    )
    assert _convert_in_subprocess(store, "changeit", no_legacy=no_legacy) == ["converted"]


def test_pkcs12_rc2_still_converts_in_a_default_subprocess():
    assert _convert_in_subprocess(_RC2_PKCS12, "changeit", no_legacy=False) == ["converted"]


def test_pkcs12_rc2_truncations_without_legacy_provider_are_truststore_errors(monkeypatch):
    # The legacy-PBE check parses untrusted bytes; it must never raise anything but TruststoreError.
    monkeypatch.setattr(truststore, "_legacy_provider_available", lambda: False)
    data = _RC2_PKCS12.read_bytes()

    for cut in range(1, len(data)):
        try:
            truststore_to_pem(data[:cut], "changeit")
        except TruststoreError:
            continue
        except Exception as exc:
            pytest.fail(f"truncation at {cut} leaked {exc!r}")


def test_pem_with_only_trusted_certificate_blocks_says_how_to_fix_it(certs):
    # cryptography cannot parse OpenSSL's "TRUSTED CERTIFICATE" blocks, so they do not count; the
    # message must name the format and the re-export, not read as if the file were empty.
    with pytest.raises(TruststoreError) as exc:
        truststore_to_pem(trusted_pem(certs.ca_cert) + trusted_pem(certs.leaf_cert), None)

    assert exc.value.code == "truststore_empty"
    assert exc.value.field == "truststore"
    assert "TRUSTED CERTIFICATE" in exc.value.message
    assert "openssl x509" in exc.value.message


# DER parsing helpers. They read untrusted keystores, so every malformed shape must be a
# ValueError.


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"\x04\x00", [(0x04, b"")]),
        (b"\x04\x02ab\x30\x01c", [(0x04, b"ab"), (0x30, b"c")]),
        (b"\x04\x81\x03abc", [(0x04, b"abc")]),
        (b"\x04\x82\x00\x03abc", [(0x04, b"abc")]),
        (b"\x04\x84\x00\x00\x00\x01a", [(0x04, b"a")]),
        (b"\x04\x81\x80" + b"x" * 128, [(0x04, b"x" * 128)]),
    ],
)
def test_der_items_splits_elements(data, expected):
    assert truststore._der_items(data) == expected


def test_der_items_limit_stops_after_n_elements_and_ignores_the_rest():
    data = b"\x04\x01a\x04\x01b\x04\xff"  # trailing element would be truncated if parsed

    assert truststore._der_items(data, limit=1) == [(0x04, b"a")]
    assert truststore._der_items(data, limit=2) == [(0x04, b"a"), (0x04, b"b")]


@pytest.mark.parametrize(
    "data",
    [
        b"",  # empty
        b"\x04",  # header cut short
        b"\x04\x01a\x04",  # second header cut short
        b"\x1f\x01a",  # multi-byte tag
        b"\x04\x80",  # indefinite length
        b"\x04\x81",  # length bytes missing
        b"\x04\x85\x00\x00\x00\x00\x01a",  # length-of-length above 4
        b"\x04\x82\x00",  # length bytes cut short
        b"\x04\x05abc",  # contents truncated
        b"\x04\x81\xff" + b"x" * 10,  # long form, contents truncated
    ],
)
def test_der_items_rejects_malformed_input(data):
    with pytest.raises(ValueError):
        truststore._der_items(data)


def test_der_items_limit_zero_is_empty_der():
    with pytest.raises(ValueError, match="empty DER"):
        truststore._der_items(b"\x04\x01a", limit=0)


def test_der_expect_and_one():
    assert truststore._der_expect((0x04, b"a"), 0x04) == b"a"
    with pytest.raises(ValueError, match="tag"):
        truststore._der_expect((0x04, b"a"), 0x30)
    assert truststore._der_one(b"\x30\x01a\x04\x01b", 0x30) == b"a"
    with pytest.raises(ValueError):
        truststore._der_one(b"\x04\x01a", 0x30)


_OID_3DES = bytes.fromhex("2a864886f70d010c0103")  # pbeWithSHAAnd3-KeyTripleDES-CBC
_OID_PBES2 = bytes.fromhex("2a864886f70d01050d")


def _pkcs12_with_key(password: str, pbe: pkcs12.PBES) -> bytes:
    encryption = (
        serialization.PrivateFormat.PKCS12.encryption_builder()
        .key_cert_algorithm(pbe)
        .build(password.encode())
    )
    return pkcs12.serialize_key_and_certificates(
        name=b"k",
        key=ec.generate_private_key(ec.SECP256R1()),
        cert=None,
        cas=None,
        encryption_algorithm=encryption,
    )


def _pbe_oids_of(data: bytes) -> list[bytes]:
    _, auth_safe = truststore._der_items(truststore._der_one(data, 0x30))[:2]
    _, wrapped = truststore._der_items(truststore._der_expect(auth_safe, 0x30))[:2]
    octets = truststore._der_one(truststore._der_expect(wrapped, 0xA0), 0x04)
    return list(truststore._pbe_oids(truststore._der_one(octets, 0x30)))


def test_pbe_oids_reads_the_algorithm_of_encrypted_certificates(certs):
    data = _pkcs12_with(certs.ca_cert, "pw", pkcs12.PBES.PBESv1SHA1And3KeyTripleDESCBC)

    assert _pbe_oids_of(data) == [_OID_3DES]


def test_pbe_oids_reads_the_algorithm_of_shrouded_keys():
    data = _pkcs12_with_key("pw", pkcs12.PBES.PBESv2SHA256AndAES256CBC)

    assert _OID_PBES2 in _pbe_oids_of(data)


def test_pbe_oids_skips_unencrypted_certificate_bags(certs):
    assert _pbe_oids_of(make_pkcs12_truststore([certs.ca_cert], None)) == []


def test_uses_legacy_pbe_is_true_for_the_rc2_fixture():
    assert truststore._uses_legacy_pbe(_RC2_PKCS12.read_bytes()) is True


def test_uses_legacy_pbe_is_false_for_modern_3des_and_plain(certs):
    for pbe in (pkcs12.PBES.PBESv2SHA256AndAES256CBC, pkcs12.PBES.PBESv1SHA1And3KeyTripleDESCBC):
        assert truststore._uses_legacy_pbe(_pkcs12_with(certs.ca_cert, "pw", pbe)) is False
    assert truststore._uses_legacy_pbe(make_pkcs12_truststore([certs.ca_cert], None)) is False
    assert truststore._uses_legacy_pbe(make_pkcs12_truststore([certs.ca_cert], "pw")) is False


def test_uses_legacy_pbe_is_false_for_a_keystore_with_a_modern_key():
    data = _pkcs12_with_key("pw", pkcs12.PBES.PBESv2SHA256AndAES256CBC)

    assert truststore._uses_legacy_pbe(data) is False


def test_uses_legacy_pbe_is_false_for_a_non_data_authenticated_safe():
    content_info = b"\x30\x0b\x06\x09" + truststore._OID_ENCRYPTED_DATA
    pfx = b"\x30" + bytes([3 + len(content_info)]) + b"\x02\x01\x03" + content_info

    assert truststore._uses_legacy_pbe(pfx) is False


def test_uses_legacy_pbe_treats_malformed_input_as_no():
    data = _RC2_PKCS12.read_bytes()

    assert all(truststore._uses_legacy_pbe(data[:cut]) is False for cut in range(len(data)))
    assert truststore._uses_legacy_pbe(b"garbage") is False

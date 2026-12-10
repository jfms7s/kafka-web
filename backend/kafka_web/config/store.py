"""clusters.yaml + PEM truststores + keyring secrets, kept consistent behind one interface.

Layout under the config dir (directories 0700, files 0600, all writes atomic):

    clusters.yaml            hand-editable, never contains secrets
    truststores/<name>.pem   truststore converted to PEM at save time
"""

from __future__ import annotations

import contextlib
import errno
import os
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from kafka_web.config.models import BASE_FIELDS, ClusterConfig, ClusterInput, ClusterUpdate
from kafka_web.config.secrets import SecretStore
from kafka_web.config.truststore import CertSummary, summarize_pem, truststore_b64_to_pem
from kafka_web.errors import (
    ConfigFileInvalid,
    Conflict,
    KeyringUnavailable,
    NotFound,
    ValidationFailed,
)

_YAML_NAME = "clusters.yaml"
_TRUSTSTORE_DIR = "truststores"


@dataclass(frozen=True)
class Usability:
    usable: bool
    reason: str | None


class _TruststoreUnusable(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _normalised_servers(servers: str) -> str:
    return ",".join(part.strip() for part in servers.split(","))


def _same_sasl_target(inp: ClusterInput, existing: ClusterConfig | None) -> bool:
    """Whether `inp` would send a SASL password to the same place `existing` does."""
    return (
        existing is not None
        and existing.uses_sasl
        and _normalised_servers(inp.bootstrap_servers)
        == _normalised_servers(existing.bootstrap_servers)
        and inp.security_protocol == existing.security_protocol
        and inp.sasl_mechanism == existing.sasl_mechanism
    )


def _secret_value(secret: Any) -> str | None:
    """Unwrap an optional `SecretStr`; an empty value means "not provided"."""
    return (secret.get_secret_value() if secret is not None else "") or None


def _sasl_password_required(message: str) -> ValidationFailed:
    return ValidationFailed(message, code="sasl_password_required", field="sasl_password")


def _write_atomic(path: Path, content: str | bytes) -> None:
    data = content.encode("utf-8") if isinstance(content, str) else content
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        tmp.chmod(0o600)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _read_for_restore(path: Path, label: str) -> bytes | None:
    """The file's bytes, or None when it does not exist (a rollback then removes it).

    A file that exists but cannot be read raises ConfigFileInvalid instead: a rollback could not
    put it back, so the caller must refuse to replace it before writing anything.
    """
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ConfigFileInvalid(
            f"{label} cannot be read ({exc.strerror or exc}), so it cannot be safely replaced. "
            "Fix its permissions or remove it, then try again"
        ) from None


def _unusable_dir(path: Path, problem: str, exc: OSError) -> ConfigFileInvalid | None:
    """ConfigFileInvalid for a config dir the user must change, or None for any other error."""
    if isinstance(exc, PermissionError):
        reason = "permission denied"
    elif exc.errno == errno.EROFS:
        reason = "read-only file system"
    else:
        return None
    # The path is the user's own config location, not a secret.
    return ConfigFileInvalid(
        f"Config directory {path} {problem}: {reason}. "
        "Use a writable directory you own, e.g. by setting KAFKA_WEB_CONFIG_DIR"
    )


def _ensure_private_dir(path: Path) -> None:
    try:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:  # typically a parent directory that is not writable
        if (error := _unusable_dir(path, "cannot be created", exc)) is not None:
            raise error from None
        raise
    try:
        path.chmod(0o700)  # mkdir's mode is masked by umask and ignored for pre-existing dirs
    except OSError as exc:  # typically a KAFKA_WEB_CONFIG_DIR owned by another user
        if (error := _unusable_dir(path, "cannot be made private (0700)", exc)) is not None:
            raise error from None
        raise


class ClusterStore:
    def __init__(self, root: Path, secrets: SecretStore):
        self._root = root.absolute()
        self._secrets = secrets
        self._lock = threading.RLock()  # serializes read-modify-write cycles

    # --- reads --------------------------------------------------------------------------------

    def list(self) -> list[ClusterConfig]:
        path = self._root / _YAML_NAME
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return []
        except (OSError, UnicodeDecodeError) as exc:
            raise ConfigFileInvalid(f"{_YAML_NAME} cannot be read: {exc}") from exc
        return self._parse(text)

    def get(self, name: str) -> ClusterConfig:
        return self._find(self.list(), name)

    def truststore_path(self, cfg: ClusterConfig) -> Path | None:
        return self._root / cfg.truststore if cfg.truststore else None

    def truststore_summary(self, cfg: ClusterConfig) -> list[CertSummary] | None:
        """Certificate summaries, or None when there is no (readable) truststore."""
        try:
            return self._read_truststore(cfg)
        except _TruststoreUnusable:
            return None

    def sasl_password(self, cfg: ClusterConfig) -> str | None:
        return self._secrets.get(cfg.name) if cfg.uses_sasl else None

    def usability(self, cfg: ClusterConfig) -> Usability:
        if cfg.uses_tls:
            try:
                self._read_truststore(cfg)
            except _TruststoreUnusable as exc:
                return Usability(False, exc.reason)
        if cfg.uses_sasl:
            try:
                password = self._secrets.get(cfg.name)
            except KeyringUnavailable as exc:
                return Usability(False, f"OS keyring unavailable: {exc.message}")
            if password is None:
                return Usability(False, "SASL password missing from keyring")
        return Usability(True, None)

    # --- writes -------------------------------------------------------------------------------

    def materialize(
        self, inp: ClusterInput, *, existing: ClusterConfig | None
    ) -> tuple[ClusterConfig, str | None, str | None]:
        """Validate and convert `inp` without persisting anything.

        Returns `(config, pem, sasl_password)`; `pem` / `sasl_password` are None when the existing
        truststore / secret are to be kept (or not applicable).
        """
        if existing is not None and existing.name != inp.name:
            raise ValidationFailed(
                "name: a cluster cannot be renamed; delete and re-add it",
                code="name_immutable",
                field="name",
            )
        fields = inp.model_dump(include=BASE_FIELDS)
        pem, truststore = self._materialize_truststore(inp, existing)
        password = self._materialize_password(inp, existing)
        return ClusterConfig(**fields, truststore=truststore), pem, password

    def _materialize_truststore(
        self, inp: ClusterInput, existing: ClusterConfig | None
    ) -> tuple[str | None, str | None]:
        """`(pem, truststore path)` for `inp`: a new PEM from an upload, the existing path when
        the saved truststore is still usable, or ValidationFailed. `(None, None)` without TLS."""
        if not inp.uses_tls:
            return None, None
        b64 = (inp.truststore_base64 or "").strip()
        if b64:
            pem = truststore_b64_to_pem(b64, _secret_value(inp.truststore_password))
            return pem, self._pem_relpath(inp.name)
        if (
            existing is not None
            and existing.uses_tls
            and existing.truststore
            and self.truststore_summary(existing) is not None
        ):
            return None, existing.truststore
        raise ValidationFailed(
            "truststore: a truststore is required for SSL protocols",
            code="truststore_required",
            field="truststore",
        )

    def _materialize_password(
        self, inp: ClusterInput, existing: ClusterConfig | None
    ) -> str | None:
        """The new SASL password, or None to keep the saved one; ValidationFailed if the saved
        one cannot be kept."""
        if not inp.uses_sasl:
            return None
        password = _secret_value(inp.sasl_password)
        if password is not None:
            return password
        if not (existing is not None and existing.uses_sasl):
            raise _sasl_password_required("sasl_password: required for SASL protocols")
        if self.sasl_password(existing) is None:
            # "Keep the saved password" only works if there is one; KeyringUnavailable
            # propagates as its own 500.
            raise _sasl_password_required(
                "sasl_password: no saved password to keep; enter it again"
            )
        if not _same_sasl_target(inp, existing):
            # The stored secret only ever goes to the brokers it was saved for.
            raise _sasl_password_required(
                "sasl_password: re-enter the password when changing the bootstrap servers, "
                "protocol or mechanism"
            )
        return None

    def create(self, inp: ClusterInput) -> ClusterConfig:
        with self._lock:
            clusters = self.list()
            if any(c.name == inp.name for c in clusters):
                raise Conflict(f"Cluster {inp.name!r} already exists", code="cluster_exists")
            cfg, pem, password = self.materialize(inp, existing=None)
            pem_path = self._pem_path(cfg.name)
            try:
                if pem is not None:
                    self._write_pem(cfg.name, pem)
                if password is not None:
                    self._secrets.set(cfg.name, "sasl_password", password)
                self._write_yaml([*clusters, cfg])
            except BaseException:
                pem_path.unlink(missing_ok=True)
                with contextlib.suppress(KeyringUnavailable):  # keep the original error
                    self._secrets.delete(cfg.name)
                raise
            return cfg

    def update(self, name: str, inp: ClusterInput | ClusterUpdate) -> ClusterConfig:
        """Save `inp` over the cluster `name`. A `ClusterUpdate` is resolved against the record
        read under the lock, so a concurrent update cannot leave it deciding on stale values."""
        with self._lock:
            clusters = self.list()
            existing = self._find(clusters, name)
            if isinstance(inp, ClusterUpdate):
                inp = inp.resolve(existing)
            cfg, pem, password = self.materialize(inp, existing=existing)
            # Snapshot what the writes below replace, so a failed YAML write can put it back.
            old_pem, old_password = self._snapshot(name, replace_pem=pem, replace_secret=password)
            try:
                if pem is not None:
                    self._write_pem(name, pem)
                if password is not None:
                    self._secrets.set(name, "sasl_password", password)
                self._write_yaml([cfg if c.name == name else c for c in clusters])
            except BaseException:
                # Best effort, and never at the cost of the original error.
                if pem is not None:
                    self._restore_pem(name, old_pem)
                if password is not None:
                    self._restore_password(name, old_password)
                raise
            self._drop_unused(name, existing, cfg)
            return cfg

    def _snapshot(
        self, name: str, *, replace_pem: str | None, replace_secret: str | None
    ) -> tuple[bytes | None, str | None]:
        """The PEM bytes and secret about to be replaced (None for whatever is not replaced)."""
        old_pem = None
        if replace_pem is not None:
            old_pem = _read_for_restore(self._pem_path(name), self._pem_relpath(name))
        old_password = self._secrets.get(name) if replace_secret is not None else None
        return old_pem, old_password

    def _drop_unused(self, name: str, existing: ClusterConfig, cfg: ClusterConfig) -> None:
        """Remove the PEM / secret of a cluster that no longer uses TLS / SASL."""
        if existing.uses_tls and not cfg.uses_tls:
            self._pem_path(name).unlink(missing_ok=True)
        if existing.uses_sasl and not cfg.uses_sasl:
            self._secrets.delete(name)

    def _restore_pem(self, name: str, old_pem: bytes | None) -> None:
        pem_path = self._pem_path(name)
        with contextlib.suppress(OSError):
            if old_pem is None:
                pem_path.unlink(missing_ok=True)
            else:
                _write_atomic(pem_path, old_pem)

    def _restore_password(self, name: str, old_password: str | None) -> None:
        # Known limitation: if this restore fails, the old YAML keeps the new password.
        with contextlib.suppress(KeyringUnavailable):
            if old_password is None:
                self._secrets.delete(name)
            else:
                self._secrets.set(name, "sasl_password", old_password)

    def delete(self, name: str) -> None:
        with self._lock:
            clusters = self.list()
            cfg = self._find(clusters, name)
            if cfg.uses_sasl:
                self._secrets.delete(name)
            # Only the PEM this store manages; a hand-edited external truststore path is left alone.
            self._pem_path(name).unlink(missing_ok=True)
            self._write_yaml([c for c in clusters if c.name != name])

    # --- internals ----------------------------------------------------------------------------

    @staticmethod
    def _find(clusters: list[ClusterConfig], name: str) -> ClusterConfig:
        for cfg in clusters:
            if cfg.name == name:
                return cfg
        raise NotFound(f"Cluster {name!r} does not exist", code="cluster_not_found")

    @staticmethod
    def _pem_relpath(name: str) -> str:
        return f"{_TRUSTSTORE_DIR}/{name}.pem"

    def _pem_path(self, name: str) -> Path:
        return self._root / self._pem_relpath(name)

    def _write_pem(self, name: str, pem: str) -> None:
        _ensure_private_dir(self._root)
        _ensure_private_dir(self._root / _TRUSTSTORE_DIR)
        _write_atomic(self._pem_path(name), pem)

    def _write_yaml(self, clusters: list[ClusterConfig]) -> None:
        _ensure_private_dir(self._root)
        doc = {"clusters": [c.model_dump(mode="json", exclude_none=True) for c in clusters]}
        _write_atomic(self._root / _YAML_NAME, yaml.safe_dump(doc, sort_keys=False))

    def _read_truststore(self, cfg: ClusterConfig) -> list[CertSummary]:
        path = self.truststore_path(cfg)
        if path is None:
            raise _TruststoreUnusable("cluster has no truststore")
        try:
            pem = path.read_text(encoding="ascii")
        except FileNotFoundError:
            raise _TruststoreUnusable(f"truststore file missing: {cfg.truststore}") from None
        except (OSError, ValueError):  # ValueError: bad encoding, embedded null byte
            raise _TruststoreUnusable(f"truststore file unreadable: {cfg.truststore}") from None
        try:
            certs = summarize_pem(pem)
        except ValueError:
            certs = []
        if not certs:
            raise _TruststoreUnusable(f"truststore file has no certificates: {cfg.truststore}")
        return certs

    @staticmethod
    def _parse(text: str) -> list[ClusterConfig]:
        entries = _clusters_list(_load_yaml(text))
        clusters: list[ClusterConfig] = []
        for index, entry in enumerate(entries, start=1):
            clusters.append(_parse_entry(index, entry, clusters))
        return clusters


def _load_yaml(text: str) -> Any:
    try:
        return yaml.safe_load(text)
    except yaml.MarkedYAMLError as exc:
        line = exc.problem_mark.line + 1 if exc.problem_mark else "?"
        raise ConfigFileInvalid(
            f"{_YAML_NAME} is not valid YAML (line {line}): {exc.problem}"
        ) from None
    except (yaml.YAMLError, ValueError):  # ValueError: e.g. an impossible date like 2024-13-45
        raise ConfigFileInvalid(f"{_YAML_NAME} is not valid YAML") from None


def _clusters_list(doc: Any) -> list[Any]:
    """The `clusters` entries of a parsed document (empty when absent)."""
    if doc is None:
        return []
    if not isinstance(doc, dict):
        raise ConfigFileInvalid(f"{_YAML_NAME} must be a mapping with a 'clusters' list")
    entries = doc.get("clusters")
    if entries is None:
        return []
    if not isinstance(entries, list):
        raise ConfigFileInvalid(f"{_YAML_NAME} must contain a 'clusters' list")
    return entries


def _parse_entry(index: int, entry: Any, seen: list[ClusterConfig]) -> ClusterConfig:
    if not isinstance(entry, dict):
        raise ConfigFileInvalid(f"{_YAML_NAME} entry {index} is not a mapping")
    label = f"entry {index} ({entry.get('name')!r})"
    try:
        cfg = ClusterConfig(**entry)
    except ValidationFailed as exc:
        raise ConfigFileInvalid(f"{_YAML_NAME} {label}: {exc.message}") from None
    except TypeError:  # non-string keys cannot be passed as keyword arguments
        raise ConfigFileInvalid(f"{_YAML_NAME} {label}: keys must be strings") from None
    if any(c.name == cfg.name for c in seen):
        raise ConfigFileInvalid(f"{_YAML_NAME} {label}: duplicate cluster name")
    return cfg

"""Cluster models: the persisted config and the API input, with always-valid invariants.

Every validation failure surfaces as `ValidationFailed` with `field` set, whether the model is
built directly, from a request body, or from the YAML file. `ValidationFailed` is deliberately not
a `ValueError`: pydantic re-raises such exceptions from validators unchanged instead of folding
them into a `ValidationError`.
"""

import ipaddress
import re
from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StringConstraints,
    ValidationError,
    ValidationInfo,
    ValidatorFunctionWrapHandler,
    field_validator,
    model_validator,
)

from kafka_web.errors import ValidationFailed, validation_failed_from

SecurityProtocol = Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]
SaslMechanism = Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]
NAME_PATTERN = r"^[a-z0-9][a-z0-9-]{0,62}$"
FORBIDDEN_EXTRA_PREFIXES = ("bootstrap.servers", "security.protocol", "sasl.", "ssl.ca.")

# `metadata.broker.list` is librdkafka's alias of `bootstrap.servers`.
_FORBIDDEN_EXTRA_EXACT = (*FORBIDDEN_EXTRA_PREFIXES[:2], "metadata.broker.list")
_FORBIDDEN_EXTRA_STARTS = FORBIDDEN_EXTRA_PREFIXES[2:]

# Private key material whose name has no "password"/"secret"; clusters.yaml holds no secrets.
_SECRET_EXTRA_EXACT = ("ssl.key.pem", "ssl.keystore.key")
_SECRET_EXTRA_WORDS = ("password", "secret")

# Properties that make librdkafka load native code (a plugin, an OpenSSL engine or provider) or
# that confluent-kafka treats as Python callbacks/objects. Matched case-insensitively.
_CODE_EXTRA_EXACT = (
    "plugin.library.paths",
    "ssl.providers",
    "on_delivery",
    "on_commit",
    "logger",
    "opaque",
)
_CODE_EXTRA_STARTS = ("ssl.engine.",)
_CODE_EXTRA_ENDS = ("_cb",)


def loads_code(key: str) -> bool:
    """Whether an `extra` key could load native code or set a client callback."""
    lowered = key.lower()
    return (
        lowered in _CODE_EXTRA_EXACT
        or lowered.startswith(_CODE_EXTRA_STARTS)
        or lowered.endswith(_CODE_EXTRA_ENDS)
    )


# The only librdkafka properties `extra` may set (exact keys, no prefixes). The API rejects any
# other key; `build_client_config` drops them from older clusters.yaml entries with a warning.
ALLOWED_EXTRA_KEYS = frozenset(
    {
        "client.rack",
        "debug",
        "isolation.level",
        "socket.timeout.ms",
        "socket.keepalive.enable",
        "socket.connection.setup.timeout.ms",
        "metadata.max.age.ms",
        "topic.metadata.refresh.interval.ms",
        "request.timeout.ms",
        "message.timeout.ms",
        "fetch.max.bytes",
        "max.partition.fetch.bytes",
        "fetch.wait.max.ms",
        "fetch.min.bytes",
        "receive.message.max.bytes",
        "message.max.bytes",
        "linger.ms",
        "batch.size",
        "batch.num.messages",
        "compression.type",
        "broker.address.family",
        "reconnect.backoff.ms",
        "reconnect.backoff.max.ms",
    }
)


# Env names that make a cluster read-only unless its `read_only` is set explicitly. Compared
# after stripping, case-insensitively.
PRODUCTION_ENVS = frozenset({"prd", "prod", "production"})


def is_production_env(env: str) -> bool:
    return env.strip().lower() in PRODUCTION_ENVS


_NonBlank = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

MAX_BOOTSTRAP_SERVERS = 20
MAX_BOOTSTRAP_ENTRY_LENGTH = 255
# RFC 1123 labels, plus `_` (docker-compose service names); ASCII only.
_HOST_LABEL = r"[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?"
_HOSTNAME = re.compile(rf"{_HOST_LABEL}(?:\.{_HOST_LABEL})*\.?")  # a final dot (FQDN) is fine
_DOTTED_NUMBERS = re.compile(r"[0-9.]+")
_PORT = re.compile(r"[0-9]{1,5}")


def _bracketed_host_port(entry: str) -> tuple[str | None, str]:
    """`(problem, port)` for a `[IPv6]:port` entry."""
    address, bracket, rest = entry[1:].partition("]")
    if not bracket or not rest.startswith(":"):
        return "is not host:port ([IPv6]:port)", ""
    if "%" in address:
        # ipaddress accepts any text as a zone id, which would let arbitrary bytes through.
        return "is not a valid IPv6 address in brackets (no zone id)", ""
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        return "is not a valid IPv6 address in brackets", ""
    return None, rest[1:]


def _plain_host_problem(host: str) -> str | None:
    if _DOTTED_NUMBERS.fullmatch(host):
        try:
            ipaddress.IPv4Address(host)
        except ValueError:
            return "host is not a valid IPv4 address"
        return None
    if not _HOSTNAME.fullmatch(host):
        return "host is not a valid host name or IP address"
    return None


def _plain_host_port(entry: str) -> tuple[str | None, str]:
    """`(problem, port)` for a `host:port` entry (host name or IPv4 address)."""
    host, colon, port = entry.rpartition(":")
    if not colon:
        return "is not host:port", ""
    if ":" in host:
        return "is not host:port (write an IPv6 address in brackets, as [::1]:9092)", ""
    return _plain_host_problem(host), port


def _bootstrap_entry_problem(entry: str) -> str | None:
    """Why one `host:port` entry is invalid, or None. Never echoes the entry."""
    if not entry:
        return "is empty"
    if len(entry) > MAX_BOOTSTRAP_ENTRY_LENGTH:
        return f"is longer than {MAX_BOOTSTRAP_ENTRY_LENGTH} characters"
    if "://" in entry:
        # librdkafka parses a scheme as that broker's security protocol, which could bypass
        # `security_protocol` (as `extra` may not set `security.protocol`).
        return "is not host:port (no scheme prefix such as PLAINTEXT://)"
    problem, port = (_bracketed_host_port if entry.startswith("[") else _plain_host_port)(entry)
    if problem is not None:
        return problem
    if not _PORT.fullmatch(port) or not 1 <= int(port) <= 65535:
        return "port must be a number from 1 to 65535"
    return None


def validate_bootstrap_servers(servers: str) -> str:
    """Accept only a comma-separated list of up to 20 `host:port` entries (whitespace around
    entries allowed, and dropped from the returned value). Raises `ValidationFailed` on
    `bootstrap_servers`."""
    entries = [part.strip() for part in servers.split(",")]
    if len(entries) > MAX_BOOTSTRAP_SERVERS:
        raise ValidationFailed(
            f"bootstrap_servers: at most {MAX_BOOTSTRAP_SERVERS} servers",
            field="bootstrap_servers",
        )
    for position, entry in enumerate(entries, start=1):
        if problem := _bootstrap_entry_problem(entry):
            raise ValidationFailed(
                f"bootstrap_servers: entry {position} {problem}", field="bootstrap_servers"
            )
    # The stripped entries, so stray whitespace is neither saved nor unbounded in length.
    return ",".join(entries)


def to_validation_failed(exc: ValidationError) -> ValidationFailed:
    """Map a pydantic `ValidationError` onto the first failing top-level field.

    The original exception is not chained by callers (its repr embeds the input).
    """
    errors = exc.errors(include_url=False, include_input=False, include_context=False)
    return validation_failed_from(errors, first_segment_only=True)


class ClusterBase(BaseModel):
    """Fields shared by the stored config and the API input."""

    # A typo such as `read-only` must fail loudly, not silently fall back to a default.
    model_config = ConfigDict(extra="forbid")

    name: str = Field(pattern=NAME_PATTERN)
    env: _NonBlank
    region: str | None = None
    bootstrap_servers: _NonBlank
    security_protocol: SecurityProtocol = "PLAINTEXT"
    sasl_mechanism: SaslMechanism | None = None
    sasl_username: str | None = None
    # Omitted (or null) means "decide from env": read-only for a production env, else writable.
    # An explicit value always wins. Resolved here so the API and clusters.yaml agree. An update
    # (`ClusterUpdate.resolve`) decides against the saved value instead.
    read_only: bool = False
    extra: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _read_only_defaults_from_env(cls, data: Any) -> Any:
        if isinstance(data, dict) and data.get("read_only") is None:
            env = data.get("env")
            return {**data, "read_only": isinstance(env, str) and is_production_env(env)}
        return data

    @model_validator(mode="wrap")
    @classmethod
    def _failures_as_validation_failed(
        cls, data: Any, handler: ValidatorFunctionWrapHandler, info: ValidationInfo
    ) -> Self:
        try:
            return handler(data)
        except ValidationError as exc:
            raise to_validation_failed(exc) from None

    @field_validator("extra")
    @classmethod
    def _extra_must_not_shadow_typed_fields(cls, extra: dict[str, str]) -> dict[str, str]:
        for key in extra:
            lowered = key.lower()
            if lowered in _SECRET_EXTRA_EXACT or any(w in lowered for w in _SECRET_EXTRA_WORDS):
                raise ValidationFailed(
                    f"extra: property {key!r}: secrets cannot be stored in extra "
                    "(clusters.yaml holds no secrets)",
                    field="extra",
                )
            if loads_code(key):
                raise ValidationFailed(
                    f"extra: property {key!r} can load native code or set a callback "
                    "and is not allowed",
                    field="extra",
                )
            if key in _FORBIDDEN_EXTRA_EXACT or key.startswith(_FORBIDDEN_EXTRA_STARTS):
                raise ValidationFailed(
                    f"extra: property {key!r} is managed by a dedicated field", field="extra"
                )
        return extra

    @model_validator(mode="after")
    def _sasl_fields_follow_protocol(self) -> Self:
        if not self.uses_sasl:
            self.sasl_mechanism = None
            self.sasl_username = None
        elif self.sasl_mechanism is None:
            raise ValidationFailed(
                "sasl_mechanism: required for SASL protocols", field="sasl_mechanism"
            )
        elif not self.sasl_username:
            raise ValidationFailed(
                "sasl_username: required for SASL protocols", field="sasl_username"
            )
        return self

    @property
    def uses_tls(self) -> bool:
        return self.security_protocol in ("SSL", "SASL_SSL")

    @property
    def uses_sasl(self) -> bool:
        return self.security_protocol in ("SASL_PLAINTEXT", "SASL_SSL")


BASE_FIELDS = frozenset(ClusterBase.model_fields)


class ClusterConfig(ClusterBase):
    """What is persisted in clusters.yaml (never contains secrets)."""

    truststore: str | None = None  # path relative to the config dir, e.g. "truststores/stg-eu.pem"

    @model_validator(mode="after")
    def _truststore_follows_protocol(self) -> Self:
        if not self.uses_tls:
            self.truststore = None
        elif self.truststore is None:
            raise ValidationFailed(
                "truststore: required for SSL protocols",
                code="truststore_required",
                field="truststore",
            )
        return self


# TLS verification switches. build_client_config forces them on for TLS clusters. New input may
# not set them; an old clusters.yaml entry that does still loads, and the forced value wins.
_TLS_VERIFICATION_EXTRA = (
    "enable.ssl.certificate.verification",
    "ssl.endpoint.identification.algorithm",
)


class ClusterInput(ClusterBase):
    """API create (and connection test) body; carries write-only secrets that are never persisted
    in YAML. Updates use `ClusterUpdate`."""

    sasl_password: SecretStr | None = None
    truststore_base64: str | None = Field(default=None, repr=False)
    truststore_password: SecretStr | None = None

    # Input only: an older or hand-edited clusters.yaml entry that fails it still loads.
    @field_validator("bootstrap_servers")
    @classmethod
    def _bootstrap_servers_are_host_port(cls, servers: str) -> str:
        return validate_bootstrap_servers(servers)

    @field_validator("extra")
    @classmethod
    def _extra_must_not_touch_tls_verification(cls, extra: dict[str, str]) -> dict[str, str]:
        for key in extra:
            if key.lower() in _TLS_VERIFICATION_EXTRA:
                raise ValidationFailed(
                    f"extra: property {key!r}: TLS certificate and hostname verification "
                    "cannot be disabled",
                    field="extra",
                )
        return extra

    @field_validator("extra")
    @classmethod
    def _extra_must_be_allowed(cls, extra: dict[str, str]) -> dict[str, str]:
        # Runs after the base checks (secrets first, so a secret value is never echoed).
        for key in extra:
            if key not in ALLOWED_EXTRA_KEYS:
                raise ValidationFailed(
                    f"extra: property {key!r} is not supported; allowed: "
                    f"{', '.join(sorted(ALLOWED_EXTRA_KEYS))}",
                    field="extra",
                )
        return extra


def needs_writable_confirmation(
    saved_env: str, saved_read_only: bool, new_env: str, new_read_only: bool
) -> bool:
    """Whether saving an edit needs the cluster name typed again (`confirm_name`).

    A cluster can only be, or stay, writable on production without the typed name if it already
    was writable on production. So the name is needed when the result is writable and either
    (a) the saved cluster was read-only and the saved or the new env is production, or (b) the new
    env is production and the saved cluster was not a writable production cluster. The edit form
    (frontend/src/lib/writeProtection.ts, `needsWritableConfirmation`) mirrors this rule.
    """
    if new_read_only:
        return False
    saved_production = is_production_env(saved_env)
    new_production = is_production_env(new_env)
    unlocks = saved_read_only and (saved_production or new_production)
    was_writable_production = saved_production and not saved_read_only
    return unlocks or (new_production and not was_writable_production)


class ClusterUpdate(ClusterInput):
    """API update body. `read_only` omitted (or null) keeps the saved value, except that moving to
    a production env from anything but a writable production cluster makes it read-only (as a
    create would). Ending writable on production needs the cluster name in `confirm_name` unless
    the cluster already was writable on production (`needs_writable_confirmation`)."""

    read_only: bool | None = Field(
        default=None,
        description="Omitted or null keeps the saved value; moving to a production env from "
        "anything but a writable production cluster makes it true",
    )
    confirm_name: str | None = Field(
        default=None,
        description="Must equal the saved cluster name when the result is writable and either the "
        "saved cluster was read-only with the saved or new env a production env, or the new env "
        "is a production env and the saved cluster was not writable on production",
    )

    # Same name as the base validator, so it replaces it: `resolve` decides against the saved value.
    @model_validator(mode="before")
    @classmethod
    def _read_only_defaults_from_env(cls, data: Any) -> Any:
        return data

    def resolve(self, saved: ClusterConfig) -> ClusterInput:
        """The input to save over `saved`; refuses an unconfirmed writable production result."""
        read_only = self.read_only
        if read_only is None:
            becomes_production = is_production_env(self.env) and not (
                is_production_env(saved.env) and not saved.read_only
            )
            read_only = True if becomes_production else saved.read_only
        if (
            needs_writable_confirmation(saved.env, saved.read_only, self.env, read_only)
            and self.confirm_name != saved.name
        ):
            raise ValidationFailed(
                f"confirm_name: type {saved.name!r} to make this production cluster writable",
                code="confirmation_mismatch",
                field="confirm_name",
            )
        fields = self.model_dump(exclude={"confirm_name"})
        return ClusterInput(**{**fields, "read_only": read_only})

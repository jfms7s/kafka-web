import pytest
from pydantic import SecretStr

from kafka_web.config.models import (
    ALLOWED_EXTRA_KEYS,
    ClusterBase,
    ClusterConfig,
    ClusterInput,
    ClusterUpdate,
    needs_writable_confirmation,
)
from kafka_web.errors import AppError, ValidationFailed


def make(**overrides) -> ClusterBase:
    data = {"name": "stg-eu", "env": "stg", "bootstrap_servers": "b1:9092"}
    return ClusterBase(**{**data, **overrides})


def test_valid_plaintext_minimal():
    cfg = make()
    assert cfg.name == "stg-eu"
    assert cfg.security_protocol == "PLAINTEXT"
    assert cfg.region is None
    assert cfg.read_only is False
    assert cfg.extra == {}


@pytest.mark.parametrize("name", ["Stg", "-x", "a" * 64, "a_b", "", "a b", "a\n"])
def test_bad_names_rejected(name):
    with pytest.raises(ValidationFailed) as exc:
        make(name=name)
    assert exc.value.field == "name"


@pytest.mark.parametrize("name", ["a", "0", "stg-eu", "a" * 63])
def test_good_names_accepted(name):
    assert make(name=name).name == name


def test_env_is_stripped_and_must_not_be_blank():
    assert make(env="  stg ").env == "stg"
    with pytest.raises(ValidationFailed) as exc:
        make(env="   ")
    assert exc.value.field == "env"


def test_bootstrap_servers_is_stripped_and_must_not_be_blank():
    assert make(bootstrap_servers="  b1:9092,b2:9092 ").bootstrap_servers == "b1:9092,b2:9092"
    with pytest.raises(ValidationFailed) as exc:
        make(bootstrap_servers="  ")
    assert exc.value.field == "bootstrap_servers"


def test_missing_required_field_is_validation_failed_with_field():
    with pytest.raises(ValidationFailed) as exc:
        ClusterBase(name="a", bootstrap_servers="b:1")
    assert exc.value.field == "env"


def test_invalid_protocol_is_validation_failed_with_field():
    with pytest.raises(ValidationFailed) as exc:
        make(security_protocol="TLS")
    assert exc.value.field == "security_protocol"


def test_validation_failure_is_app_error_not_value_error():
    # FastAPI/pydantic only re-raise non-ValueError exceptions unchanged from validators.
    assert not issubclass(ValidationFailed, ValueError)
    with pytest.raises(AppError):
        make(name="Bad")


def test_error_message_never_contains_input_value():
    with pytest.raises(ValidationFailed) as exc:
        ClusterInput(
            name="a",
            env="e",
            bootstrap_servers="b:1",
            security_protocol="NOPE",
            sasl_password="hunter2-secret",
        )
    assert "hunter2-secret" not in exc.value.message
    assert "hunter2-secret" not in repr(exc.value.__cause__)


@pytest.mark.parametrize("protocol", ["SASL_SSL", "SASL_PLAINTEXT"])
def test_sasl_requires_username(protocol):
    with pytest.raises(ValidationFailed) as exc:
        make(security_protocol=protocol, sasl_mechanism="PLAIN")
    assert exc.value.field == "sasl_username"


@pytest.mark.parametrize("protocol", ["SASL_SSL", "SASL_PLAINTEXT"])
def test_sasl_requires_mechanism(protocol):
    with pytest.raises(ValidationFailed) as exc:
        make(security_protocol=protocol, sasl_username="u")
    assert exc.value.field == "sasl_mechanism"


@pytest.mark.parametrize("protocol", ["PLAINTEXT", "SSL"])
def test_non_sasl_forces_sasl_fields_to_none(protocol):
    cfg = make(security_protocol=protocol, sasl_mechanism="PLAIN", sasl_username="u")
    assert cfg.sasl_mechanism is None
    assert cfg.sasl_username is None


@pytest.mark.parametrize(
    "key", ["sasl.jaas.config", "sasl.mechanism", "ssl.ca.pem", "ssl.ca.location"]
)
def test_forbidden_extra_prefixes_rejected(key):
    with pytest.raises(ValidationFailed) as exc:
        make(extra={key: "x"})
    assert exc.value.field == "extra"
    assert key in exc.value.message


@pytest.mark.parametrize("key", ["bootstrap.servers", "security.protocol"])
def test_forbidden_exact_extra_keys_rejected(key):
    with pytest.raises(ValidationFailed) as exc:
        make(extra={key: "x"})
    assert exc.value.field == "extra"


@pytest.mark.parametrize(
    "key",
    [
        "ssl.key.password",
        "ssl.keystore.password",
        "sasl.oauthbearer.client.secret",
        "Some.Custom.PASSWORD",
        "ssl.key.pem",
        "ssl.keystore.key",
    ],
)
def test_secrets_in_extra_rejected_without_echoing_the_value(key):
    with pytest.raises(ValidationFailed) as exc:
        make(extra={key: "hunter2-value"})
    assert exc.value.field == "extra"
    assert "secrets cannot be stored in extra (clusters.yaml holds no secrets)" in exc.value.message
    assert "hunter2-value" not in exc.value.message


def test_non_secret_ssl_extra_still_accepted():
    extra = {"ssl.endpoint.identification.algorithm": "none"}
    assert make(extra=extra).extra == extra


def test_other_extra_accepted():
    assert make(extra={"fetch.max.bytes": "1"}).extra == {"fetch.max.bytes": "1"}


def test_cluster_config_ssl_requires_truststore():
    with pytest.raises(ValidationFailed) as exc:
        ClusterConfig(name="a", env="e", bootstrap_servers="b:1", security_protocol="SSL")
    assert exc.value.code == "truststore_required"
    assert exc.value.field == "truststore"


def test_cluster_config_non_tls_forces_truststore_none():
    cfg = ClusterConfig(name="a", env="e", bootstrap_servers="b:1", truststore="truststores/a.pem")
    assert cfg.truststore is None


def test_cluster_config_tls_keeps_truststore():
    cfg = ClusterConfig(
        name="a",
        env="e",
        bootstrap_servers="b:1",
        security_protocol="SSL",
        truststore="truststores/a.pem",
    )
    assert cfg.truststore == "truststores/a.pem"


@pytest.mark.parametrize(
    ("protocol", "tls", "sasl"),
    [
        ("PLAINTEXT", False, False),
        ("SSL", True, False),
        ("SASL_PLAINTEXT", False, True),
        ("SASL_SSL", True, True),
    ],
)
def test_uses_tls_uses_sasl_truth_table(protocol, tls, sasl):
    cfg = make(security_protocol=protocol, sasl_mechanism="PLAIN", sasl_username="u")
    assert cfg.uses_tls is tls
    assert cfg.uses_sasl is sasl


def test_cluster_input_carries_write_only_fields():
    inp = ClusterInput(
        name="a",
        env="e",
        bootstrap_servers="b:1",
        sasl_password="pw",
        truststore_base64="AAAA",
        truststore_password="tp",
    )
    assert isinstance(inp.sasl_password, SecretStr)
    assert "pw" not in repr(inp)
    assert "tp" not in repr(inp)


def test_metadata_broker_list_alias_is_forbidden_in_extra():
    with pytest.raises(ValidationFailed) as exc:
        make(extra={"metadata.broker.list": "evil:9092"})
    assert exc.value.field == "extra"


@pytest.mark.parametrize("model", [ClusterBase, ClusterConfig, ClusterInput])
def test_unknown_keys_are_rejected_naming_the_key(model):
    with pytest.raises(ValidationFailed) as exc:
        model(name="a", env="e", bootstrap_servers="b:1", **{"read-only": True})
    assert exc.value.field == "read-only"
    assert "read-only" in exc.value.message


NATIVE_CODE_KEYS = [
    "plugin.library.paths",
    "Plugin.Library.Paths",
    "ssl.engine.location",
    "ssl.engine.id",
    "ssl.engine.callback_data",
    "ssl.providers",
    "error_cb",
    "stats_cb",
    "throttle_cb",
    "oauth_cb",
    "on_delivery",
    "on_commit",
    "logger",
    "opaque",
]


@pytest.mark.parametrize("key", NATIVE_CODE_KEYS)
def test_extra_keys_that_load_code_or_set_callbacks_rejected(key):
    with pytest.raises(ValidationFailed) as exc:
        make(extra={key: "/tmp/evil-value.so"})
    assert exc.value.field == "extra"
    assert key in exc.value.message
    assert "can load native code or set a callback" in exc.value.message
    assert "/tmp/evil-value.so" not in exc.value.message


@pytest.mark.parametrize(
    "key",
    [
        "ssl.key.location",
        "ssl.certificate.location",
        "ssl.keystore.location",
        "client.rack",
        "debug",
    ],
)
def test_file_and_tuning_extra_keys_still_accepted(key):
    assert make(extra={key: "x"}).extra == {key: "x"}


# --- read_only default ----------------------------------------------------------------------


@pytest.mark.parametrize("env", ["prd", "PRD", "prod", "Prod", "production", " PRODUCTION "])
def test_production_env_defaults_to_read_only(env):
    assert make(env=env).read_only is True
    assert make(env=env, read_only=None).read_only is True


@pytest.mark.parametrize("env", ["stg", "dev", "prd-eu", "preprod", "production2"])
def test_other_envs_default_to_writable(env):
    assert make(env=env).read_only is False


@pytest.mark.parametrize("model", [ClusterBase, ClusterConfig, ClusterInput])
def test_explicit_read_only_false_wins_on_production(model):
    cfg = model(name="prd-eu", env="prd", bootstrap_servers="b1:9092", read_only=False)
    assert cfg.read_only is False


def test_explicit_read_only_true_stays_on_other_envs():
    assert make(env="dev", read_only=True).read_only is True


def test_read_only_default_applies_to_config_and_input():
    assert ClusterConfig(name="p", env="prod", bootstrap_servers="b:1").read_only is True
    assert ClusterInput(name="p", env="prod", bootstrap_servers="b:1").read_only is True


# (saved env, saved read_only, new env, new read_only) -> name needed. The form's copy of the rule
# has the same table (frontend/src/lib/writeProtection.test.ts).
@pytest.mark.parametrize(
    ("saved_env", "saved_ro", "new_env", "new_ro", "needed"),
    [
        ("prd", True, "prd", False, True),  # (a) unlock on production
        ("prd", True, "stg", False, True),  # (a) unlock while leaving production
        ("stg", True, "prod", False, True),  # (a) and (b)
        ("stg", False, "prod", False, True),  # (b) a writable cluster moved to production
        ("prd", False, "prod", False, False),  # already writable on production
        ("prd", False, "stg", False, False),  # leaving production stays writable
        ("stg", True, "stg", False, False),  # no production on either side
        ("prd", True, "prd", True, False),  # the result is read-only
        ("stg", False, "prod", True, False),
    ],
)
def test_needs_writable_confirmation(
    saved_env: str, saved_ro: bool, new_env: str, new_ro: bool, needed: bool
):
    assert needs_writable_confirmation(saved_env, saved_ro, new_env, new_ro) is needed


def test_an_update_does_not_derive_read_only_from_env():
    assert ClusterUpdate(name="p", env="prod", bootstrap_servers="b:1").read_only is None


def test_resolving_an_update_keeps_its_secrets_and_drops_the_confirmation():
    saved = ClusterConfig(name="p", env="prd", bootstrap_servers="b:1")
    update = ClusterUpdate(
        name="p",
        env="prd",
        bootstrap_servers="b:1",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_username="svc",
        sasl_password=SecretStr("pw-value"),
        read_only=False,
        confirm_name="p",
    )

    inp = update.resolve(saved)

    assert type(inp) is ClusterInput
    assert inp.read_only is False
    assert inp.sasl_password is not None
    assert inp.sasl_password.get_secret_value() == "pw-value"


# Keys with a specific denylist message are rejected too (see the denylist tests); these have none.
NON_ALLOWED_EXTRA = ["queued.min.messages", "client.id", "made.up.key"]


@pytest.mark.parametrize(
    ("key", "specific"),
    [
        ("plugin.library.paths", "can load native code"),
        ("ssl.engine.location", "can load native code"),
        ("enable.ssl.certificate.verification", "verification cannot be disabled"),
    ],
)
def test_input_still_rejects_denylisted_keys(key, specific):
    with pytest.raises(ValidationFailed) as exc:
        ClusterInput(name="a", env="dev", bootstrap_servers="b:1", extra={key: "x"})
    assert exc.value.field == "extra"
    # The specific denylist message wins over the generic allowlist one.
    assert specific in exc.value.message
    assert "allowed:" not in exc.value.message


@pytest.mark.parametrize("key", NON_ALLOWED_EXTRA)
def test_input_rejects_non_allowed_extra_keys_naming_the_allowed_ones(key):
    with pytest.raises(ValidationFailed) as exc:
        ClusterInput(name="a", env="dev", bootstrap_servers="b:1", extra={key: "x"})
    assert exc.value.field == "extra"
    assert "allowed:" in exc.value.message
    assert "fetch.max.bytes" in exc.value.message


@pytest.mark.parametrize("key", sorted(ALLOWED_EXTRA_KEYS))
def test_input_accepts_every_allowed_extra_key(key):
    cluster = ClusterInput(name="a", env="dev", bootstrap_servers="b:1", extra={key: "1"})
    assert cluster.extra == {key: "1"}


def test_input_rejects_secret_before_allowlist_without_echoing_the_value():
    with pytest.raises(ValidationFailed) as exc:
        ClusterInput(name="a", env="dev", bootstrap_servers="b:1", extra={"x.password": "hunter2"})
    assert "secrets cannot be stored" in exc.value.message
    assert "hunter2" not in exc.value.message


def test_config_still_loads_entries_with_non_allowed_extra_keys():
    cluster = ClusterConfig(
        name="a", env="dev", bootstrap_servers="b:1", extra={"made.up.key": "x"}
    )
    assert cluster.extra == {"made.up.key": "x"}

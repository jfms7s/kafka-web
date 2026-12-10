"""Builders for ClusterInput values shared by the unit tests."""

import base64

from kafka_web.config.models import ClusterInput
from tests.conftest import CertBundle, make_jks

SASL_SECRET = "sasl-s3cret-value"


def plaintext(name: str = "dev", **kw) -> ClusterInput:
    return ClusterInput(**{"name": name, "env": "dev", "bootstrap_servers": "b1:9092", **kw})


def sasl_ssl(certs: CertBundle, name: str = "stg", **kw) -> ClusterInput:
    fields = {
        "name": name,
        "env": "stg",
        "bootstrap_servers": "b1:9094",
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "PLAIN",
        "sasl_username": "app",
        "sasl_password": SASL_SECRET,
        "truststore_base64": base64.b64encode(make_jks([certs.ca_cert], "changeit")).decode(),
        "truststore_password": "changeit",
        **kw,
    }
    return ClusterInput(**fields)

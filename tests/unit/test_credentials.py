import json

import certifi
import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.motherduck.credentials import (
    MotherDuckCredentials,
    redact_share_ids,
)
from tests.unit.helpers import invoke_dbt

SHARE_ID = "2c8e867d-d04e-4ee3-9b5d-48dba15c691f"
OTHER_SHARE_ID = "e3f9c40f-9461-47ee-8f90-d21872eeb607"


def test_defaults():
    credentials = MotherDuckCredentials(
        host="example.com", token="secret", database="db", schema="main"
    )
    assert credentials.port == 5432
    assert credentials.sslrootcert == "certifi"
    assert credentials.resolved_sslrootcert == certifi.where()
    assert credentials.connect_timeout == 240
    assert credentials.session_name is None
    assert credentials.attach_databases == []
    assert credentials.settings == {}


@pytest.mark.parametrize(
    "session_name",
    ["dbt.prod", "dbt-prod", "dbt_prod", "dbt/prod", "dbt.prod-run_1/nightly"],
)
def test_session_name_round_trip(session_name):
    credentials = MotherDuckCredentials.from_dict(
        {
            "host": "example.com",
            "token": "secret",
            "database": "db",
            "schema": "main",
            "session_name": session_name,
        }
    )
    assert credentials.session_name == session_name
    assert (
        MotherDuckCredentials.from_dict(credentials.to_dict()).session_name
        == session_name
    )


@pytest.mark.parametrize(
    "sslrootcert, expected",
    [
        ("certifi", certifi.where()),
        ("system", "system"),
        ("/path/to/custom-ca.pem", "/path/to/custom-ca.pem"),
    ],
)
def test_certificate_override(sslrootcert, expected):
    credentials = MotherDuckCredentials.from_dict(
        {
            "host": "example.com",
            "token": "secret",
            "database": "db",
            "schema": "main",
            "sslrootcert": sslrootcert,
        }
    )
    assert credentials.sslrootcert == sslrootcert
    assert credentials.resolved_sslrootcert == expected


@pytest.mark.parametrize("sslrootcert", [None, "certifi"])
def test_certifi_default_exposed_in_target(cli_project, sslrootcert):
    if sslrootcert is not None:
        profiles_file = cli_project / "profiles.yml"
        profiles = json.loads(profiles_file.read_text())
        profiles["test"]["outputs"]["test"]["sslrootcert"] = sslrootcert
        profiles_file.write_text(json.dumps(profiles))
    (cli_project / "models" / "certificate.sql").write_text(
        "select certificate: '{{ target.sslrootcert }}'"
    )
    code, output = invoke_dbt(
        cli_project, "compile", "--no-populate-cache", "--no-introspect"
    )
    assert code == 0, output
    manifest = json.loads((cli_project / "target" / "manifest.json").read_text())
    assert manifest["nodes"]["model.cli_test.certificate"]["compiled_code"] == (
        "select certificate: 'certifi'"
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"host": ""},
        {"token": " "},
        {"database": ""},
        {"database": "host=other-server"},
        {"database": "postgresql://other-server/db"},
        {"schema": ""},
        {"sslrootcert": ""},
        {"port": 0},
        {"port": 65536},
        {"port": True},
        {"connect_timeout": 0},
        {"session_name": ""},
        {"session_name": " "},
        {"session_name": "name\x00"},
        {"session_name": 1},
        {"session_name": False},
        {"session_name": []},
        {"attach_databases": "other"},
        {"attach_databases": None},
        {"attach_databases": [""]},
        {"attach_databases": [" "]},
        {"attach_databases": [1]},
        {"attach_databases": ["other\x00"]},
        {"attach_databases": ["md:other"]},
        {"attach_databases": ["MD:other"]},
        # Share URLs are case-insensitive, so these are the same checks as below.
        {
            "attach_databases": [
                f"_SHARE/abc/{SHARE_ID}",
                f"md:_share/abc/{OTHER_SHARE_ID}",
            ]
        },
        {"attach_databases": [f"MD:_SHARE/db/{SHARE_ID}"]},
        {"attach_databases": [f"_SHARE/abc/{SHARE_ID}", "abc"]},
        {"database": f"MD:_SHARE/other/{SHARE_ID}"},
        {"attach_databases": ["_share/other"]},
        {"attach_databases": ["md:_share/other/not-a-share-id"]},
        {"attach_databases": [f"md:_share/other/{SHARE_ID}/extra"]},
        {
            "attach_databases": [
                f"md:_share/other/{SHARE_ID}",
                f"md:_share/OTHER/{OTHER_SHARE_ID}",
            ]
        },
        {"attach_databases": [f"md:_share/other/{SHARE_ID}", "Other"]},
        {"attach_databases": [f"md:_share/DB/{SHARE_ID}"]},
        {"database": f"md:_share/other/{SHARE_ID}"},
        {"database": f"_share/other/{SHARE_ID}"},
        {"attach_databases": ["host=other-server"]},
        {"settings": None},
        {"settings": []},
        {"settings": {"": False}},
        {"settings": {1: False}},
        {"settings": {"TimeZone": None}},
        {"settings": {"TimeZone": "UTC\x00"}},
        {"settings": {"TimeZone": ["UTC"]}},
    ],
)
def test_invalid_credentials(changes):
    values = {
        "host": "example.com",
        "token": "secret",
        "database": "db",
        "schema": "main",
    }
    with pytest.raises(DbtRuntimeError):
        MotherDuckCredentials(**(values | changes))


def test_share_name_compares_like_dbt_core_compares_database_names():
    values = {"host": "example.com", "token": "secret", "schema": "main"}
    # straße and strasse are different databases
    MotherDuckCredentials(
        **values,
        database="strasse",
        attach_databases=[f"md:_share/straße/{SHARE_ID}", "Strasse"],
    )
    with pytest.raises(DbtRuntimeError):
        MotherDuckCredentials(
            **values,
            database="STRAßE",
            attach_databases=[f"md:_share/straße/{SHARE_ID}"],
        )


@pytest.mark.parametrize("missing", ["host", "token", "database", "schema"])
def test_required_credentials(cli_project, missing):
    profiles_file = cli_project / "profiles.yml"
    profiles = json.loads(profiles_file.read_text())
    del profiles["test"]["outputs"]["test"][missing]
    profiles_file.write_text(json.dumps(profiles))
    code, output = invoke_dbt(cli_project, "parse")
    assert code != 0, output
    assert missing in output
    assert "required" in output.lower()


def test_attachment_names_round_trip():
    credentials = MotherDuckCredentials(
        host="example.com",
        token="secret",
        database="db",
        schema="main",
        attach_databases=["other", "MixedCase"],
    )
    assert MotherDuckCredentials.from_dict(credentials.to_dict()).attach_databases == [
        "other",
        "MixedCase",
    ]


def test_settings_exposed_in_target(cli_project):
    profiles_file = cli_project / "profiles.yml"
    profiles = json.loads(profiles_file.read_text())
    profiles["test"]["outputs"]["test"]["settings"] = {
        "preserve_insertion_order": False,
        "TimeZone": "Europe/Amsterdam",
        "custom_setting": 7,
    }
    profiles_file.write_text(json.dumps(profiles))
    (cli_project / "models" / "settings.sql").write_text(
        "select insertion_order: {{ target.settings.preserve_insertion_order | lower }}, "
        "time_zone: '{{ target.settings.TimeZone }}', "
        "custom: {{ target.settings.custom_setting }}"
    )
    code, output = invoke_dbt(
        cli_project, "compile", "--no-populate-cache", "--no-introspect"
    )
    assert code == 0, output
    manifest = json.loads((cli_project / "target" / "manifest.json").read_text())
    assert manifest["nodes"]["model.cli_test.settings"]["compiled_code"] == (
        "select insertion_order: false, time_zone: 'Europe/Amsterdam', custom: 7"
    )


def test_externalbrowser_does_not_need_token():
    credentials = MotherDuckCredentials.from_dict(
        {
            "host": "example.com",
            "database": "db",
            "schema": "main",
            "authenticator": "externalbrowser",
        }
    )
    assert credentials.authenticator == "externalbrowser"
    assert credentials.token is None
    assert ("authenticator", "externalbrowser") in credentials.connection_info()


def test_externalbrowser_allows_empty_token():
    credentials = MotherDuckCredentials(
        host="example.com",
        token="",
        database="db",
        schema="main",
        authenticator="externalbrowser",
    )
    assert credentials.token == ""


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"authenticator": "oauth"}, "authenticator must be one of"),
        ({"token": None}, "token is a required property"),
        (
            {"authenticator": "externalbrowser"},
            "token must not be set when authenticator is 'externalbrowser'",
        ),
    ],
)
def test_invalid_authenticator_combinations(changes, message):
    values = {
        "host": "example.com",
        "token": "secret",
        "database": "db",
        "schema": "main",
    }
    with pytest.raises(DbtRuntimeError, match=message):
        MotherDuckCredentials(**(values | changes))


def test_oauth_client_id_override():
    credentials = MotherDuckCredentials(
        host="example.com",
        database="db",
        schema="main",
        authenticator="externalbrowser",
        oauth_client_id="custom-client",
    )
    assert credentials.oauth_client_id == "custom-client"
    assert ("oauth_client_id", "custom-client") in credentials.connection_info()


@pytest.mark.parametrize(
    "changes, message",
    [
        (
            {"token": "secret", "oauth_client_id": "custom-client"},
            "oauth_client_id is only used when authenticator is 'externalbrowser'",
        ),
        (
            {"authenticator": "externalbrowser", "oauth_client_id": " "},
            "oauth_client_id must be a non-empty string",
        ),
    ],
)
def test_invalid_oauth_client_id(changes, message):
    values = {"host": "example.com", "database": "db", "schema": "main"}
    with pytest.raises(DbtRuntimeError, match=message):
        MotherDuckCredentials(**(values | changes))


def test_flights_config_round_trip():
    credentials = MotherDuckCredentials.from_dict(
        {
            "host": "example.com",
            "token": "secret",
            "database": "db",
            "schema": "main",
            "flights": {
                "access_token_name": "analytics-token",
                "max_runtime_sec": 900,
                "requirements": ["pandas==2.2.3"],
                "duckdb_version": "1.5.3",
            },
        }
    )
    assert credentials.flights.access_token_name == "analytics-token"
    assert credentials.flights.max_runtime_sec == 900
    assert credentials.flights.requirements == ["pandas==2.2.3"]
    again = MotherDuckCredentials.from_dict(credentials.to_dict())
    assert again.flights.duckdb_version == "1.5.3"
    assert "flights" not in credentials._connection_keys()
    logged = " ".join(str(value) for _, value in credentials.connection_info())
    assert "analytics-token" not in logged
    assert "secret" not in logged


def test_invalid_flights_config():
    with pytest.raises(DbtRuntimeError, match="timeout_sec"):
        MotherDuckCredentials(
            host="example.com",
            token="secret",
            database="db",
            schema="main",
            flights={"timeout_sec": 0},
        )


def test_share_urls_round_trip():
    credentials = MotherDuckCredentials(
        host="example.com",
        token="secret",
        database="db",
        schema="main",
        attach_databases=[
            "other",
            f"md:_share/hatchery-data/{SHARE_ID.upper()}",
            f"_share/judge/{OTHER_SHARE_ID}",
            # The same share twice is one share.
            f"md:_share/judge/{OTHER_SHARE_ID}",
        ],
    )
    assert (
        MotherDuckCredentials.from_dict(credentials.to_dict()).attach_databases
        == credentials.attach_databases
    )


@pytest.mark.parametrize(
    "changes, message",
    [
        (
            {"attach_databases": ["other", f"md:_share/other/{SHARE_ID}/extra"]},
            "attach_databases entry 2 is not a valid share URL",
        ),
        (
            {
                "attach_databases": [
                    f"md:_share/abc/{SHARE_ID}",
                    f"md:_share/abc/{OTHER_SHARE_ID}",
                ]
            },
            "two different shares named 'abc'",
        ),
        (
            {"attach_databases": [f"md:_share/db/{SHARE_ID}"]},
            "also the profile's database",
        ),
        (
            {"attach_databases": ["abc", f"md:_share/abc/{SHARE_ID}"]},
            "both the database 'abc' and a share",
        ),
        ({"database": f"md:_share/abc/{SHARE_ID}"}, "Shares are read-only"),
    ],
)
def test_share_url_errors_say_what_to_fix(changes, message):
    values = {
        "host": "example.com",
        "token": "secret",
        "database": "db",
        "schema": "main",
        **changes,
    }
    with pytest.raises(DbtRuntimeError) as error:
        MotherDuckCredentials(**values)
    assert message in str(error.value)
    # A share URL is an access handle for shares that are not restricted.
    assert SHARE_ID not in str(error.value)
    assert OTHER_SHARE_ID not in str(error.value)


def test_share_ids_are_redacted_where_the_profile_is_printed():
    credentials = MotherDuckCredentials(
        host="example.com",
        token="secret",
        database="db",
        schema="main",
        attach_databases=["other", f"MD:_share/judge/{SHARE_ID.upper()}"],
    )
    # connection_info feeds `dbt debug` and the `target` Jinja variable.
    assert dict(credentials.connection_info())["attach_databases"] == [
        "other",
        "MD:_share/judge/[REDACTED]",
    ]
    assert credentials.attach_databases[1].endswith(SHARE_ID.upper())
    assert (
        redact_share_ids(
            f'no database/share named "_share/judge/{SHARE_ID}" found, '
            f"nor 'md:_share/hatchery-data/{OTHER_SHARE_ID.upper()}'"
        )
        == 'no database/share named "_share/judge/[REDACTED]" found, '
        "nor 'md:_share/hatchery-data/[REDACTED]'"
    )

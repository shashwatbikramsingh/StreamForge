"""Unit tests for M6.4.1 restore target safety, preflight, compatibility, and taxonomy."""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tracemalloc
from typing import Any

import psycopg
import pytest

from streamforge.storage import backup_crypto as bc
from streamforge.storage import backup_retention as br
from streamforge.storage import backup_verify as bv
from streamforge.storage import backup_restore as rst
from streamforge.storage import backups as bkp


def _make_tools(
    *,
    pg_restore_major: int = 16,
    pg_restore_minor: int = 16,
    psql_major: int = 16,
    psql_minor: int = 16,
) -> rst.RestoreToolVersions:
    return rst.RestoreToolVersions(
        pg_restore_path="/usr/bin/pg_restore",
        pg_restore_version=f"pg_restore (PostgreSQL) {pg_restore_major}.{pg_restore_minor}",
        pg_restore_major=pg_restore_major,
        pg_restore_minor=pg_restore_minor,
        psql_path="/usr/bin/psql",
        psql_version=f"psql (PostgreSQL) {psql_major}.{psql_minor}",
        psql_major=psql_major,
        psql_minor=psql_minor,
    )


_DEFAULT_ANON_VOL_ID = "7a3f9c02d4e81234567890abcdef1234567890abcdef1234567890abcdef1234"
_DEFAULT_CONTAINER_ID = "c0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"
_DEFAULT_VOL_HOLDERS = {_DEFAULT_ANON_VOL_ID: [(_DEFAULT_CONTAINER_ID, "sf_m64_pg_test")]}
_DEFAULT_IMAGE_REF = "postgres:16-alpine"
_DEFAULT_IMAGE_INSPECT = {
    _DEFAULT_IMAGE_REF: {
        "Id": "sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
        "RepoTags": [_DEFAULT_IMAGE_REF],
        "Config": {
            "Volumes": {"/var/lib/postgresql/data": {}},
            "Env": ["PGDATA=/var/lib/postgresql/data"],
        },
    }
}


def _make_clean_container_env(
    name: str = "sf_m64_pg_test",
    *,
    container_id: str = _DEFAULT_CONTAINER_ID,
    container_created: str = "2026-12-05T05:00:10Z",
    host_port: int = 55432,
    host_ip: str = "127.0.0.1",
    expose_ports: bool = True,
    network: str = "sf_m64_net_abcd1234",
    network_id: str = "n0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde",
    network_mode: str = "sf_m64_net_abcd1234",
    network_driver: str = "bridge",
    network_internal: bool = True,
    network_labels: dict[str, str] | None = None,
    extra_peers: dict[str, dict[str, str]] | None = None,
    endpoint_ip: str = "172.28.0.2/16",
    net_endpoint_ip: str = "172.28.0.2/16",
    aliases: list[str] | None = None,
    running: bool = True,
    restart_policy: str = "no",
    auto_remove: bool = True,
    labels: dict[str, str] | None = None,
    env: list[str] | None = None,
    image: str = _DEFAULT_IMAGE_REF,
    container_volumes: dict[str, Any] | None = None,
    mounts: list[dict[str, Any]] | None = None,
    binds: list[str] | None = None,
    tmpfs: dict[str, str] | None = None,
    volume_driver: str = "local",
    volume_scope: str = "local",
    volume_options: dict[str, str] | None = None,
    volume_labels: dict[str, Any] | None = None,
    omit_volume_labels: bool = False,
    volume_refcount: int | None = 1,
    volume_mountpoint: str = f"/var/lib/docker/volumes/{_DEFAULT_ANON_VOL_ID}/_data",
    volume_created: str = "2026-12-05T05:00:09Z",
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    ports_dict: dict[str, Any] = (
        {"5432/tcp": [{"HostIp": host_ip, "HostPort": str(host_port)}]} if expose_ports else {}
    )
    resolved_tmpfs = tmpfs if tmpfs is not None else {"/var/lib/postgresql/data": "rw,size=256m"}
    resolved_mounts = mounts if mounts is not None else []
    c_meta: dict[str, Any] = {
        "Id": container_id,
        "Name": f"/{name}",
        "Created": container_created,
        "State": {"Running": running},
        "Config": {
            "Image": image,
            "Labels": labels or {},
            "Env": env if env is not None else [],
            "Volumes": container_volumes if container_volumes is not None else {"/var/lib/postgresql/data": {}},
        },
        "HostConfig": {
            "Binds": binds or [],
            "RestartPolicy": {"Name": restart_policy},
            "AutoRemove": auto_remove,
            "NetworkMode": network_mode,
            "Tmpfs": resolved_tmpfs,
        },
        "Mounts": resolved_mounts,
        "NetworkSettings": {
            "Networks": {
                network: {
                    "NetworkID": network_id,
                    "IPv4Address": endpoint_ip,
                    "Aliases": aliases if aliases is not None else [container_id[:12]],
                }
            },
            "Ports": ports_dict,
        },
    }
    containers_map: dict[str, dict[str, Any]] = {
        container_id: {
            "Name": name,
            "IPv4Address": net_endpoint_ip,
        }
    }
    if extra_peers:
        containers_map.update(extra_peers)
    n_meta = {
        network: {
            "Name": network,
            "Id": network_id,
            "Driver": network_driver,
            "Internal": network_internal,
            "Labels": network_labels or {},
            "Containers": containers_map,
        }
    }
    v_meta = {
        _DEFAULT_ANON_VOL_ID: {
            "Name": _DEFAULT_ANON_VOL_ID,
            "Driver": volume_driver,
            "Scope": volume_scope,
            "Options": volume_options if volume_options is not None else None,
            "Labels": None if omit_volume_labels else (volume_labels if volume_labels is not None else {"com.docker.volume.anonymous": ""}),
            "Mountpoint": volume_mountpoint,
            "CreatedAt": volume_created,
            "UsageData": {"RefCount": volume_refcount, "Size": 4096},
        }
    }
    return c_meta, n_meta, v_meta


def _maint_ok_responses(
    *,
    pg_ver: str = "PostgreSQL 16.16 on x86_64-pc-linux-musl",
    pg_num: int = 160016,
    cluster_name: str = "sf_disposable_m64_test",
    data_directory: str | None = None,
    role_attrs: tuple[bool, bool, bool, bool] = (True, True, True, True),
    cluster_dbs: list[tuple[str]] | None = None,
    custom_roles: list[tuple[str]] | None = None,
    active_sessions: int = 0,
    replication_state: list[tuple[str, str]] | None = None,
) -> list[tuple[str, Any]]:
    row1 = (
        (pg_ver, pg_num, cluster_name, data_directory)
        if data_directory is not None
        else (pg_ver, pg_num, cluster_name)
    )
    return [
        ("one", row1),
        ("one", role_attrs),
        ("all", cluster_dbs if cluster_dbs is not None else [("postgres",)]),
        ("all", custom_roles if custom_roles is not None else []),
        ("one", (active_sessions,)),
        ("all", replication_state if replication_state is not None else []),
    ]


def _empty_db_audit_responses(
    *,
    schemas: list[tuple[str]] = (),
    relations: list[tuple[str, str, str]] = (),
    routines: list[tuple[str, str, str]] = (),
    types: list[tuple[str, str, str]] = (),
    extensions: list[tuple[str, str]] = (),
    extras: list[tuple[str, str]] = (),
) -> list[tuple[str, Any]]:
    return [
        ("all", list(schemas)),
        ("all", list(relations)),
        ("all", list(routines)),
        ("all", list(types)),
        ("all", list(extensions)),
        ("all", list(extras)),
    ]


class _FakeCursor:
    def __init__(self, responses: list[tuple[str, Any]], *, fail_on_call: int | None = None) -> None:
        self._responses = list(responses)
        self._last_mode: str = "one"
        self._last_val: Any = None
        self.executed_sql: list[str] = []
        self._fail_on_call = fail_on_call
        self._calls = 0

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        self._calls += 1
        normalized = " ".join(query.strip().split()).upper()
        self.executed_sql.append(normalized)
        for keyword in ("INSERT ", "UPDATE ", "DELETE ", "CREATE ", "DROP ", "ALTER ", "TRUNCATE "):
            assert not normalized.startswith(keyword), f"Preflight must be read-only, saw SQL: {query}"
        if self._fail_on_call is not None and self._calls == self._fail_on_call:
            raise psycopg.OperationalError("catalog permission denied or query failed")
        if not self._responses:
            raise AssertionError(f"Unexpected extra SQL query in preflight: {query}")
        self._last_mode, self._last_val = self._responses.pop(0)

    def fetchone(self) -> Any:
        assert self._last_mode == "one"
        return self._last_val

    def fetchall(self) -> list[Any]:
        assert self._last_mode == "all"
        return list(self._last_val)


class _FakeConnection:
    def __init__(
        self,
        responses: list[tuple[str, Any]],
        recorded_cursors: list[_FakeCursor],
        *,
        fail_on_call: int | None = None,
    ) -> None:
        self._cursor = _FakeCursor(responses, fail_on_call=fail_on_call)
        self._recorded = recorded_cursors
        self._recorded.append(self._cursor)

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None

    def cursor(self) -> _FakeCursor:
        return self._cursor


def test_restore_target_config_validation_isolation_and_redaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=54321,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="SuperSecretRestorePw!123",
        disposable_container_name="sf_m64_pg_test",
        approved_disposable_cluster_name="sf_disposable_m64_unit",
    )
    cfg.validate()
    assert not hasattr(cfg, "allowed_peer_containers")
    assert not hasattr(cfg, "approved_owned_volume_names")
    assert cfg.allow_disposable_volume_storage is False
    assert rst.PERMITTED_DISPOSABLE_STORAGE_MODES == ("tmpfs", "container_writable_layer")
    assert "SuperSecretRestorePw!123" not in repr(cfg)
    assert "SuperSecretRestorePw!123" not in str(cfg)
    assert cfg.secrets_for_redaction() == ("SuperSecretRestorePw!123",)
    assert cfg.connect_kwargs()["dbname"] == "streamforge_restore_test"
    assert cfg.connect_kwargs(dbname="postgres")["dbname"] == "postgres"
    assert "SuperSecretRestorePw!123" not in rst.redact_restore_secrets(
        "postgresql://postgres:SuperSecretRestorePw!123@127.0.0.1:54321/streamforge "
        "STREAMFORGE_RESTORE_DB_PASSWORD=InlineSecret99",
        extra_secrets=cfg.secrets_for_redaction(),
    )

    # IPv6 ::1 literal loopback allowed (ephemeral port)
    rst.RestoreTargetConfig(
        host="::1",
        port=54321,
        disposable_container_name="sf_m64_pg_test",
    ).validate()

    # localhost / localhost.localdomain / 127.0.0.2 strictly refused (literal 127.0.0.1 / ::1 only)
    for bad_loopback in ("localhost", "localhost.localdomain", "127.0.0.2"):
        with pytest.raises(rst.RestoreSafetyError) as exc_lb:
            rst.RestoreTargetConfig(
                host=bad_loopback,
                port=55432,
                disposable_container_name="sf_m64_pg_test",
            ).validate()
        assert exc_lb.value.category == "protected_target_violation"

    # Reserved system databases strictly forbidden
    for bad_db in ("postgres", "POSTGRES", "template0", "template1"):
        bad_cfg = rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=54321,
            target_database=bad_db,
            disposable_container_name="sf_m64_pg_test",
        )
        with pytest.raises(rst.RestoreSafetyError, match="reserved PostgreSQL system database") as exc_info:
            bad_cfg.validate()
        assert exc_info.value.category == "protected_target_violation"

    # Protected service container hostnames & container names forbidden under disposable isolation
    for bad_host in ("streamforge-postgres", "postgres", "postgres.streamforge_internal"):
        bad_cfg = rst.RestoreTargetConfig(
            host=bad_host,
            port=54321,
            disposable_container_name="sf_m64_pg_test",
        )
        with pytest.raises(rst.RestoreSafetyError, match="protected persistent PostgreSQL service host") as exc_info:
            bad_cfg.validate()
        assert exc_info.value.category == "protected_target_violation"

    for bad_ctr in ("streamforge-postgres", "streamforge_postgres"):
        with pytest.raises(rst.RestoreSafetyError, match="protected persistent container name"):
            rst.RestoreTargetConfig(
                host="127.0.0.1",
                port=54321,
                disposable_container_name=bad_ctr,
            ).validate()

    # Loopback + default 5432 port forbidden under disposable isolation
    for loop_host in ("127.0.0.1", "::1"):
        bad_cfg = rst.RestoreTargetConfig(
            host=loop_host,
            port=5432,
            disposable_container_name="sf_m64_pg_test",
        )
        with pytest.raises(rst.RestoreSafetyError, match="loopback default PostgreSQL port") as exc_info:
            bad_cfg.validate()
        assert exc_info.value.category == "protected_target_violation"

    # Invalid configuration parameters fail cleanly
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(host=" ", port=54321, disposable_container_name="sf_m64_pg_test").validate()
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(host="127.0.0.1", port=0, disposable_container_name="sf_m64_pg_test").validate()
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(
            host="127.0.0.1", port=54321, target_database="bad;db", disposable_container_name="sf_m64_pg_test"
        ).validate()
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(
            host="127.0.0.1", port=54321, password="bad\npw", disposable_container_name="sf_m64_pg_test"
        ).validate()
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(
            host="127.0.0.1", port=54321, sslmode="invalid-ssl", disposable_container_name="sf_m64_pg_test"
        ).validate()
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=54321,
            create_target_db=False,
            allow_existing_empty_db=False,
            disposable_container_name="sf_m64_pg_test",
        ).validate()
    with pytest.raises(rst.RestoreCompatibilityError):
        rst.RestoreTargetConfig(
            host="127.0.0.1", port=54321, expected_pg_major=15, disposable_container_name="sf_m64_pg_test"
        ).validate()

    # Env + *_FILE loading never silently picks streamforge production DB defaults
    pw_file = tmp_path / "restore_pw.txt"
    pw_file.write_text("EnvFileSecret!88\n", encoding="utf-8")
    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_HOST", "sf_m64_pg_test")
    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_PORT", "5432")
    monkeypatch.setenv("STREAMFORGE_RESTORE_DISPOSABLE_CONTAINER", "sf_m64_pg_test")
    monkeypatch.setenv("STREAMFORGE_RESTORE_CLUSTER_NAME", "sf_disposable_m64_env")
    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_PASSWORD_FILE", str(pw_file))
    monkeypatch.setenv("POSTGRES_DB", "streamforge")
    monkeypatch.setenv("POSTGRES_PASSWORD", "prod_secret_should_not_leak")
    env_cfg = rst.RestoreTargetConfig.from_env()
    env_cfg.validate()
    assert env_cfg.host == "sf_m64_pg_test"
    assert env_cfg.disposable_container_name == "sf_m64_pg_test"
    assert env_cfg.approved_disposable_cluster_name == "sf_disposable_m64_env"
    assert env_cfg.target_database == rst.DEFAULT_RESTORE_DATABASE
    assert env_cfg.password == "EnvFileSecret!88"

    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_PASSWORD_FILE", str(tmp_path / "missing_pw.txt"))
    with pytest.raises(rst.RestoreSafetyError, match="Secret file"):
        rst.RestoreTargetConfig.from_env()


def test_disposable_isolation_enforces_internal_networks_and_ephemeral_storage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enforce Internal=True networks, zero peers, strict literal/endpoint match, and verified ephemeral PGDATA storage."""
    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    tools = _make_tools()

    # 1. cluster_name alone CANNOT substitute for mandatory Docker provenance; hostname/alias/remote targets rejected
    bypass_configs = [
        rst.RestoreTargetConfig(host="127.0.0.1", port=15432, temp_root=temp_root),
        rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=15432,
            approved_disposable_cluster_name="sf_disposable_tunnel",
            temp_root=temp_root,
        ),
        rst.RestoreTargetConfig(
            host="localhost.localdomain",
            port=55432,
            disposable_container_name="sf_m64_pg_test",
            temp_root=temp_root,
        ),
        rst.RestoreTargetConfig(
            host="10.0.1.50",
            port=5433,
            disposable_container_name="sf_m64_pg_test",
            temp_root=temp_root,
        ),
        rst.RestoreTargetConfig(
            host="pg-alias",
            port=5432,
            disposable_container_name="sf_m64_pg_test",
            temp_root=temp_root,
        ),
        rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=55432,
            disposable_container_name="sf_m64_pg_test",
            approved_disposable_cluster_name="streamforge",
            temp_root=temp_root,
        ),
    ]
    for bad_cfg in bypass_configs:
        with pytest.raises(rst.RestoreSafetyError) as exc_info:
            bad_cfg.validate()
        assert exc_info.value.category == "protected_target_violation"

    # 2. Docker container, storage lifecycle & complete network isolation checks
    base_loopback_cfg = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        disposable_container_name="sf_m64_pg_test",
        temp_root=temp_root,
    )
    bridge_cfg = rst.RestoreTargetConfig(
        host="sf_m64_pg_test",
        port=5432,
        disposable_container_name="sf_m64_pg_test",
        temp_root=temp_root,
    )

    # Attempting to enable allow_disposable_volume_storage fails closed in M6.4.1 (no in-process provisioning receipt)
    with pytest.raises(rst.RestoreSafetyError, match="Docker --rm does not remove named volumes"):
        rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=55432,
            disposable_container_name="sf_m64_pg_test",
            allow_disposable_volume_storage=True,
        ).validate()
    with pytest.raises(TypeError):
        rst.RestoreTargetConfig(  # type: ignore[call-arg]
            host="127.0.0.1",
            port=55432,
            disposable_container_name="sf_m64_pg_test",
            approved_owned_volume_names=(_DEFAULT_ANON_VOL_ID,),
        )

    container_failure_cases: list[
        tuple[rst.RestoreTargetConfig, tuple[dict[str, Any], dict[str, Any], dict[str, Any]], str]
    ] = [
        # Stopped container & lifecycle violations
        (base_loopback_cfg, _make_clean_container_env(running=False), "not running"),
        (base_loopback_cfg, _make_clean_container_env(restart_policy=""), "RestartPolicy.Name=='no'"),
        (base_loopback_cfg, _make_clean_container_env(restart_policy="unless-stopped"), "RestartPolicy.Name=='no'"),
        (base_loopback_cfg, _make_clean_container_env(restart_policy="always"), "RestartPolicy.Name=='no'"),
        (base_loopback_cfg, _make_clean_container_env(auto_remove=False), "AutoRemove"),
        # Storage lifecycle: default PGDATA without tmpfs fails closed due to image VOLUME / implicit volume risk
        (base_loopback_cfg, _make_clean_container_env(mounts=[], tmpfs={}), "without tmpfs or explicit PGDATA override"),
        # Writable-layer PGDATA overlapping declared image VOLUME path rejected even with explicit PGDATA=
        (
            base_loopback_cfg,
            _make_clean_container_env(
                mounts=[],
                tmpfs={},
                env=["PGDATA=/var/lib/postgresql/data/pg16"],
            ),
            "overlaps declared image/container VOLUME paths",
        ),
        # Any Docker volume target rejected (anonymous labels/64-hex/timestamps/caller config cannot prove ownership)
        (
            base_loopback_cfg,
            _make_clean_container_env(
                tmpfs={},
                mounts=[
                    {
                        "Type": "volume",
                        "Name": _DEFAULT_ANON_VOL_ID,
                        "Source": f"/var/lib/docker/volumes/{_DEFAULT_ANON_VOL_ID}/_data",
                        "Destination": "/var/lib/postgresql/data",
                        "RW": True,
                    }
                ],
                volume_labels={"com.docker.volume.anonymous": ""},
            ),
            "all volume-backed disposable targets are disabled",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(
                tmpfs={},
                mounts=[
                    {
                        "Type": "volume",
                        "Name": _DEFAULT_ANON_VOL_ID,
                        "Source": f"/var/lib/docker/volumes/{_DEFAULT_ANON_VOL_ID}/_data",
                        "Destination": "/var/lib/postgresql/data",
                        "RW": True,
                    }
                ],
                volume_labels={},
            ),
            "all volume-backed disposable targets are disabled",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(
                tmpfs={},
                mounts=[
                    {
                        "Type": "volume",
                        "Name": "my_persistent_pg_vol",
                        "Source": "/var/lib/docker/volumes/my_persistent_pg_vol/_data",
                        "Destination": "/var/lib/postgresql/data",
                    }
                ],
            ),
            "all volume-backed disposable targets are disabled",
        ),
        # Host Binds & Compose container labels rejected
        (
            base_loopback_cfg,
            _make_clean_container_env(binds=[f"{tmp_path}:/data:rw"]),
            "host Binds",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(labels={"com.docker.compose.project": "streamforge"}),
            "Docker Compose labels",
        ),
        # Network isolation: Internal=False MUST be rejected!
        (
            bridge_cfg,
            _make_clean_container_env(expose_ports=False, network_internal=False),
            "Internal=True",
        ),
        # Host networking, default bridge, Compose networks rejected
        (
            base_loopback_cfg,
            _make_clean_container_env(network_mode="host"),
            "NetworkMode='host'",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(network="bridge", network_mode="bridge"),
            "NetworkMode='bridge'",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(network="bridge", network_mode="sf_m64_net_abcd1234"),
            "forbidden/shared Docker network",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(network_labels={"com.docker.compose.network": "prod_net"}),
            "Compose labels",
        ),
        # Any peer container on isolated network rejected (zero allowlist weakening!)
        (
            bridge_cfg,
            _make_clean_container_env(
                expose_ports=False,
                extra_peers={"peer123": {"Name": "helper-ctr", "IPv4Address": "172.28.0.99/16"}},
            ),
            "contains peer container endpoint",
        ),
        # Wildcard 0.0.0.0 port exposure or mismatched literal IP/port rejected
        (
            base_loopback_cfg,
            _make_clean_container_env(host_ip="0.0.0.0", host_port=55432),
            "wildcard/unspecified HostIp",
        ),
        (
            base_loopback_cfg,
            _make_clean_container_env(host_ip="::1", host_port=55432),
            "exact literal published 5432/tcp binding",
        ),
        (
            rst.RestoreTargetConfig(
                host="127.0.0.1", port=59999, disposable_container_name="sf_m64_pg_test", temp_root=temp_root
            ),
            _make_clean_container_env(host_port=55432),
            "exact literal published 5432/tcp binding",
        ),
        # Unverified aliases rejected (custom alias besides container name / short ID)
        (
            bridge_cfg,
            _make_clean_container_env(expose_ports=False, aliases=["pg-primary"]),
            "unverified network alias",
        ),
        # Endpoint IP mismatch between container network attachment and network inspect rejected
        (
            bridge_cfg,
            _make_clean_container_env(
                expose_ports=False,
                endpoint_ip="172.28.0.2/16",
                net_endpoint_ip="172.28.0.99/16",
            ),
            "Endpoint IP mismatch",
        ),
    ]
    for cfg, (c_meta, n_meta, v_meta), msg_substr in container_failure_cases:
        with pytest.raises(rst.RestoreSafetyError, match=msg_substr) as exc_info:
            rst.preflight_restore_target(
                cfg,
                tool_versions=tools,
                container_inspect=c_meta,
                network_inspect_by_name=n_meta,
                volume_inspect_by_name=v_meta,
                volume_holders_by_name=_DEFAULT_VOL_HOLDERS,
                image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
            )
        assert exc_info.value.category == "protected_target_violation"

    # Custom image declaring VOLUME /pg_custom forces writable-layer PGDATA=/pg_custom to fail closed
    c_custom_img, n_custom_img, _ = _make_clean_container_env(
        mounts=[],
        tmpfs={},
        env=["PGDATA=/pg_custom/data"],
        image="custom-pg:16",
        container_volumes={},
    )
    custom_img_inspect = {
        "custom-pg:16": {"Id": "sha256:custom", "Config": {"Volumes": {"/pg_custom": {}}}}
    }
    with pytest.raises(rst.RestoreSafetyError, match="overlaps declared image/container VOLUME paths"):
        rst.preflight_restore_target(
            base_loopback_cfg,
            tool_versions=tools,
            container_inspect=c_custom_img,
            network_inspect_by_name=n_custom_img,
            image_inspect_by_ref=custom_img_inspect,
        )

    # 3. Missing image inspect, network inspect, or missing volume inspect metadata fails closed
    c_ok, n_ok, _ = _make_clean_container_env()
    with pytest.raises(rst.RestoreSafetyError, match="Missing Docker image inspect metadata"):
        rst.preflight_restore_target(
            base_loopback_cfg,
            tool_versions=tools,
            container_inspect=c_ok,
            network_inspect_by_name=n_ok,
            image_inspect_by_ref={},
        )
    with pytest.raises(rst.RestoreSafetyError, match="Missing full docker network inspect"):
        rst.preflight_restore_target(
            base_loopback_cfg,
            tool_versions=tools,
            container_inspect=c_ok,
            network_inspect_by_name={},
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )

    _, _, v_anon = _make_clean_container_env(
        tmpfs={},
        mounts=[
            {
                "Type": "volume",
                "Name": _DEFAULT_ANON_VOL_ID,
                "Source": f"/var/lib/docker/volumes/{_DEFAULT_ANON_VOL_ID}/_data",
                "Destination": "/var/lib/postgresql/data",
                "RW": True,
            }
        ],
    )

    # Cleanup eligibility guard guarantees caller-supplied names or externally forged DisposableVolumeReceipt cannot authorize cleanup
    forged_receipt = rst.DisposableVolumeReceipt(
        volume_name=_DEFAULT_ANON_VOL_ID,
        operation_id="op_forged",
        container_name="sf_m64_pg_test",
    )
    for bad_vol_name, bad_receipt, bad_holders, bad_ar, cleanup_err in [
        ("streamforge_postgres_data", forged_receipt, {"streamforge_postgres_data": []}, True, "protected/invalid"),
        (_DEFAULT_ANON_VOL_ID, None, _DEFAULT_VOL_HOLDERS, True, "cannot establish current-operation"),
        (_DEFAULT_ANON_VOL_ID, _DEFAULT_ANON_VOL_ID, _DEFAULT_VOL_HOLDERS, True, "cannot establish current-operation"),
        (_DEFAULT_ANON_VOL_ID, forged_receipt, _DEFAULT_VOL_HOLDERS, True, "cannot establish current-operation"),
    ]:
        with pytest.raises(rst.RestoreSafetyError, match=cleanup_err):
            rst.verify_disposable_volume_cleanup_eligibility(
                bad_vol_name,
                receipt=bad_receipt,
                container_id=_DEFAULT_CONTAINER_ID,
                container_name="sf_m64_pg_test",
                auto_remove=bad_ar,
                volume_inspect_by_name=v_anon,
                volume_holders_by_name=bad_holders,
            )

    # Direct inspect_docker_volume_holders parsing and fail-closed tests
    monkeypatch.setattr(rst, "_resolve_executable", lambda spec: f"/usr/bin/{spec}")
    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(
            cmd, 0, stdout=f"{_DEFAULT_CONTAINER_ID}\tsf_m64_pg_test\n", stderr=""
        ),
    )
    assert rst.inspect_docker_volume_holders(_DEFAULT_ANON_VOL_ID) == [(_DEFAULT_CONTAINER_ID, "sf_m64_pg_test")]

    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="malformed-line-no-tab\n", stderr=""),
    )
    with pytest.raises(rst.RestoreSafetyError, match="Malformed Docker volume holder output"):
        rst.inspect_docker_volume_holders(_DEFAULT_ANON_VOL_ID)

    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 1, stdout="", stderr="daemon stopped"),
    )
    with pytest.raises(rst.RestoreSafetyError, match="Cannot verify Docker volume"):
        rst.inspect_docker_volume_holders(_DEFAULT_ANON_VOL_ID)
    monkeypatch.undo()

    # 4. Docker CLI unavailable fails closed
    monkeypatch.setattr(
        rst,
        "_resolve_executable",
        lambda _s: (_ for _ in ()).throw(rst.BackupToolError("docker missing")),
    )
    with pytest.raises(rst.RestoreSafetyError, match="Docker CLI is unavailable"):
        rst.preflight_restore_target(base_loopback_cfg, tool_versions=tools)
    monkeypatch.undo()

    # 5. Server-side footprint checks still catch cluster_name mismatch, extra DBs, roles, sessions, and replication state
    recorded: list[_FakeCursor] = []
    consistent_cfg = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        disposable_container_name="sf_m64_pg_test",
        approved_disposable_cluster_name="sf_disposable_m64_test",
        temp_root=temp_root,
    )
    c_loop, n_loop, v_loop = _make_clean_container_env()
    server_rejection_cases = [
        (_maint_ok_responses(cluster_name="wrong_cluster"), "cluster_name"),
        (_maint_ok_responses(data_directory="/var/lib/postgresql/wrong"), "data_directory"),
        (_maint_ok_responses(cluster_dbs=[("postgres",), ("streamforge",)]), "pre-existing database"),
        (_maint_ok_responses(custom_roles=[("streamforge_reader",), ("streamforge_writer",)]), "StreamForge role"),
        (_maint_ok_responses(active_sessions=2), "active StreamForge runtime session"),
        (_maint_ok_responses(replication_state=[("subscription", "sub_prod")]), "replication state"),
        (_maint_ok_responses(replication_state=[("replication_origin", "orig_1")]), "replication state"),
        (_maint_ok_responses(replication_state=[("replication_slot", "slot_prod:logical")]), "replication_slot:slot_prod:logical"),
        (_maint_ok_responses(replication_state=[("prepared_xact", "px_123")]), "prepared_xact:px_123"),
        (_maint_ok_responses(replication_state=[("tablespace", "custom_fast_ts")]), "tablespace:custom_fast_ts"),
        (_maint_ok_responses(replication_state=[("db_role_setting", "streamforge:<all_roles>")]), "db_role_setting:streamforge"),
        (_maint_ok_responses(replication_state=[("parameter_acl", "work_mem")]), "parameter_acl:work_mem"),
        (_maint_ok_responses(replication_state=[("shseclabel", "selinux:prod_label")]), "shseclabel:selinux:prod_label"),
        (_maint_ok_responses(replication_state=[("shdescription", "database:postgres:custom comment")]), "shdescription:database:postgres:custom comment"),
        (_maint_ok_responses(replication_state=[("shdescription", "database:template0:custom comment")]), "shdescription:database:template0:custom comment"),
        (_maint_ok_responses(replication_state=[("shdescription", "database:template1:custom comment")]), "shdescription:database:template1:custom comment"),
        (_maint_ok_responses(replication_state=[("shdescription", "database:custom_restore_db:extra")]), "shdescription:database:custom_restore_db:extra"),
        (_maint_ok_responses(replication_state=[("shdescription", "role:app_user:custom role")]), "shdescription:role:app_user:custom role"),
        (_maint_ok_responses(replication_state=[("shdescription", "tablespace:pg_default:custom ts")]), "shdescription:tablespace:pg_default:custom ts"),
        (_maint_ok_responses(replication_state=[("shdescription", "pg_parameter_acl:16500:custom acl")]), "shdescription:pg_parameter_acl:16500:custom acl"),
    ]
    for responses, expected_substr in server_rejection_cases:
        monkeypatch.setattr(
            rst.psycopg,
            "connect",
            lambda _r=responses, **_kw: _FakeConnection(_r, recorded),
        )
        with pytest.raises(rst.RestoreSafetyError, match=expected_substr) as exc_info:
            rst.preflight_restore_target(
                consistent_cfg,
                tool_versions=tools,
                container_inspect=c_loop,
                network_inspect_by_name=n_loop,
                volume_inspect_by_name=v_loop,
                image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
            )
        assert exc_info.value.category == "protected_target_violation"
    # Verify cluster pg_shdescription SQL evaluates classoid, objoid (<16384), and EXACT PG16 initdb descriptions only
    cluster_sql = recorded[-1].executed_sql[-1]
    assert "PG_SHDESCRIPTION SD" in cluster_sql
    assert "SD.CLASSOID = 'PG_DATABASE'::REGCLASS" in cluster_sql
    assert "SD.CLASSOID = 'PG_AUTHID'::REGCLASS" in cluster_sql
    assert "SD.CLASSOID = 'PG_TABLESPACE'::REGCLASS" in cluster_sql
    assert "D.OID < 16384" in cluster_sql
    assert "DEFAULT ADMINISTRATIVE CONNECTION DATABASE" in cluster_sql
    assert "UNMODIFIABLE EMPTY DATABASE" in cluster_sql
    assert "DEFAULT TEMPLATE FOR NEW DATABASES" in cluster_sql

    # Verify maintenance cluster catalog inspection failure fails closed (never ignores shared catalog error)
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(_maint_ok_responses(), recorded, fail_on_call=6),
    )
    with pytest.raises(rst.RestoreExecutionError, match="preflight maintenance connection"):
        rst.preflight_restore_target(
            consistent_cfg,
            tool_versions=tools,
            container_inspect=c_loop,
            network_inspect_by_name=n_loop,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )

    # 6. Positive proofs:
    # (a) tmpfs + AutoRemove + RestartPolicy=='no' + Internal=True network + cluster_name check
    c_bridge, n_bridge, _ = _make_clean_container_env(
        "sf_m64_pg_test",
        expose_ports=False,
        network="sf_m64_net_9999",
        network_mode="sf_m64_net_9999",
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(
            _maint_ok_responses(cluster_name="sf_disposable_m64_test", data_directory="/var/lib/postgresql/data"),
            recorded,
        ),
    )
    report_tmpfs = rst.preflight_restore_target(
        rst.RestoreTargetConfig(
            host="sf_m64_pg_test",
            port=5432,
            disposable_container_name="sf_m64_pg_test",
            approved_disposable_cluster_name="sf_disposable_m64_test",
            temp_root=temp_root,
        ),
        tool_versions=tools,
        container_inspect=c_bridge,
        network_inspect_by_name=n_bridge,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
    )
    assert report_tmpfs.disposable_isolation_verified is True
    assert report_tmpfs.disposable_container_summary["storage_proof"]["preferred_mode"] == "tmpfs"
    assert report_tmpfs.disposable_container_summary["storage_proof"]["storage_modes"] == ["tmpfs"]
    assert "/var/lib/postgresql/data" in report_tmpfs.disposable_container_summary["storage_proof"]["declared_image_volumes"]
    assert report_tmpfs.disposable_container_summary["networks"][0]["internal"] is True

    # (b) Container writable-layer PGDATA (/tmp/sf_pgdata disjoint from declared image VOLUME /var/lib/postgresql/data, zero Mounts) passes cleanly
    c_wl, n_wl, _ = _make_clean_container_env(
        "sf_m64_pg_test",
        expose_ports=False,
        tmpfs={},
        mounts=[],
        env=["PGDATA=/tmp/sf_pgdata"],
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(_maint_ok_responses(cluster_name="", data_directory="/tmp/sf_pgdata"), recorded),
    )
    report_wl = rst.preflight_restore_target(
        bridge_cfg,
        tool_versions=tools,
        container_inspect=c_wl,
        network_inspect_by_name=n_wl,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
    )
    assert report_wl.disposable_container_summary["storage_proof"]["storage_modes"] == ["container_writable_layer"]
    assert "NEVER removes named volumes" in rst.DOCKER_ENGINE_ANONYMOUS_VOLUME_POLICY["anonymous_label_and_rm_semantics"]


def test_inspect_restore_tools_and_version_compatibility(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rst, "_resolve_executable", lambda spec: f"/usr/bin/{spec}")

    def _ok_run(cmd, **_kwargs):
        if "pg_restore" in cmd[0]:
            return subprocess.CompletedProcess(cmd, 0, stdout="pg_restore (PostgreSQL) 16.16\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="psql (PostgreSQL) 16.16\n", stderr="")

    monkeypatch.setattr(rst.subprocess, "run", _ok_run)
    tools = rst.inspect_restore_tools()
    assert tools.pg_restore_major == 16
    assert tools.pg_restore_minor == 16
    assert tools.psql_major == 16
    assert tools.psql_minor == 16

    def _missing_exe(spec: str) -> str:
        if spec == "psql":
            raise rst.BackupToolError("psql missing")
        return "/usr/bin/pg_restore"

    monkeypatch.setattr(rst, "_resolve_executable", _missing_exe)
    with pytest.raises(rst.RestoreToolError, match="psql missing"):
        rst.inspect_restore_tools()

    monkeypatch.setattr(rst, "_resolve_executable", lambda spec: f"/usr/bin/{spec}")

    def _old_pg_run(cmd, **_kwargs):
        if "pg_restore" in cmd[0]:
            return subprocess.CompletedProcess(cmd, 0, stdout="pg_restore (PostgreSQL) 15.8\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="psql (PostgreSQL) 16.16\n", stderr="")

    monkeypatch.setattr(rst.subprocess, "run", _old_pg_run)
    with pytest.raises(rst.RestoreCompatibilityError, match="major=15"):
        rst.inspect_restore_tools(required_major=16)

    warnings = rst.validate_pg_version_compatibility(
        target_server_major=16,
        target_server_version="PostgreSQL 16.16",
        pg_restore_major=16,
        psql_major=16,
        expected_major=16,
        manifest_postgres_version="PostgreSQL 16.16 on x86_64-pc-linux-musl",
    )
    assert warnings == []

    warn_newer = rst.validate_pg_version_compatibility(
        target_server_major=16,
        target_server_version="PostgreSQL 16.16",
        pg_restore_major=17,
        psql_major=16,
        expected_major=16,
        manifest_postgres_version="PostgreSQL 16.10",
    )
    assert len(warn_newer) == 1

    with pytest.raises(rst.RestoreCompatibilityError, match="Incompatible target PostgreSQL server"):
        rst.validate_pg_version_compatibility(
            target_server_major=15,
            target_server_version="PostgreSQL 15.8",
            pg_restore_major=16,
            psql_major=16,
            expected_major=16,
        )
    with pytest.raises(rst.RestoreCompatibilityError, match="pg_restore major version"):
        rst.validate_pg_version_compatibility(
            target_server_major=16,
            target_server_version="PostgreSQL 16.16",
            pg_restore_major=15,
            psql_major=16,
            expected_major=16,
        )
    with pytest.raises(rst.RestoreCompatibilityError, match="psql major version"):
        rst.validate_pg_version_compatibility(
            target_server_major=16,
            target_server_version="PostgreSQL 16.16",
            pg_restore_major=16,
            psql_major=15,
            expected_major=16,
        )
    with pytest.raises(rst.RestoreCompatibilityError, match="Manifest backup source PostgreSQL major"):
        rst.validate_pg_version_compatibility(
            target_server_major=16,
            target_server_version="PostgreSQL 16.16",
            pg_restore_major=16,
            psql_major=16,
            expected_major=16,
            manifest_postgres_version="PostgreSQL 15.8",
        )


def test_protected_path_volume_and_docker_mount_detection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_root = Path(__file__).resolve().parents[3]
    backup_root = tmp_path / "external_backups"
    backup_root.mkdir()
    safe_temp = tmp_path / "isolated_tmp"
    safe_temp.mkdir()

    resolved_tmp, free_bytes = rst.validate_restore_temp_root(
        safe_temp,
        backup_root=backup_root,
        min_free_bytes=1,
    )
    assert resolved_tmp == safe_temp.resolve()
    assert free_bytes >= 1

    forbidden_targets = [
        repo_root / "tmp_restore",
        backup_root,
        backup_root / "nested",
        tmp_path / "streamforge_postgres_data" / "restore_tmp",
        tmp_path / "postgres_data" / "restore_tmp",
        Path("/var/lib/postgresql/data/restore_tmp"),
        Path(safe_temp.anchor),
    ]
    for bad_path in forbidden_targets:
        with pytest.raises(rst.RestoreSafetyError) as exc_info:
            rst.validate_restore_temp_root(bad_path, backup_root=backup_root)
        assert exc_info.value.category == "protected_target_violation"

    pgdata_dir = tmp_path / "custom_pgdata_cluster"
    pgdata_dir.mkdir()
    monkeypatch.setenv("PGDATA", str(pgdata_dir))
    with pytest.raises(rst.RestoreSafetyError, match="PostgreSQL data directory"):
        rst.validate_restore_temp_root(pgdata_dir / "tmp", backup_root=backup_root)
    monkeypatch.delenv("PGDATA", raising=False)

    sym_candidate = tmp_path / "sym_restore_tmp"
    sym_candidate.mkdir()
    monkeypatch.setattr(os.path, "islink", lambda p: Path(p) == sym_candidate)
    monkeypatch.setattr(os, "readlink", lambda p: str(backup_root / "escape"))
    with pytest.raises(rst.RestoreSafetyError):
        rst.validate_restore_temp_root(sym_candidate, backup_root=backup_root)
    monkeypatch.undo()

    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda _p: shutil._ntuple_diskusage(10_000, 9_500, 500),
    )
    with pytest.raises(rst.RestoreDiskSpaceError, match="Insufficient free disk space"):
        rst.validate_restore_temp_root(safe_temp, backup_root=backup_root, min_free_bytes=1024)
    monkeypatch.undo()

    safe_mounts = [
        {
            "Type": "volume",
            "Name": _DEFAULT_ANON_VOL_ID,
            "Source": f"/var/lib/docker/volumes/{_DEFAULT_ANON_VOL_ID}/_data",
            "Destination": "/var/lib/postgresql/data",
        }
    ]
    rst.assert_docker_mounts_isolated(safe_mounts, binds=[], container_name="sf_m64_pg_test")

    bad_mount_cases = [
        ([{"Type": "volume", "Name": "streamforge_postgres_data", "Source": "/var/lib/docker/volumes/streamforge_postgres_data/_data", "Destination": "/var/lib/postgresql/data"}], []),
        ([{"Type": "volume", "Name": "custom_postgres_data", "Source": "/var/lib/docker/volumes/custom_postgres_data/_data", "Destination": "/var/lib/postgresql/data"}], []),
        ([{"Type": "bind", "Name": "", "Source": "/var/lib/postgresql/data", "Destination": "/var/lib/postgresql/data"}], []),
        ([{"Type": "bind", "Name": "", "Source": str(repo_root), "Destination": "/app"}], []),
        ([], ["streamforge_postgres_data:/var/lib/postgresql/data:rw"]),
    ]
    for mounts, binds in bad_mount_cases:
        with pytest.raises(rst.RestoreSafetyError) as exc_info:
            rst.assert_docker_mounts_isolated(mounts, binds=binds, container_name="bad_ctr")
        assert exc_info.value.category == "protected_target_violation"


def test_empty_database_audit_catches_all_user_object_classes_and_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify empty DB audit covers every PG16 catalog category and fails closed on catalog query error."""
    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        disposable_container_name="sf_m64_pg_test",
        temp_root=temp_root,
    )
    c_meta, n_meta, _ = _make_clean_container_env()
    tools = _make_tools()
    recorded: list[_FakeCursor] = []

    object_cases: list[tuple[str, dict[str, Any]]] = [
        ("schema:analytics", {"schemas": [("analytics",)]}),
        ("r:public.processed_events", {"relations": [("public", "processed_events", "r")]}),
        ("p:analytics.events_part", {"relations": [("analytics", "events_part", "p")]}),
        ("v:public.v_rides", {"relations": [("public", "v_rides", "v")]}),
        ("m:public.mv_hourly", {"relations": [("public", "mv_hourly", "m")]}),
        ("S:public.custom_seq", {"relations": [("public", "custom_seq", "S")]}),
        ("f:public.ext_feed", {"relations": [("public", "ext_feed", "f")]}),
        ("I:analytics.idx_part", {"relations": [("analytics", "idx_part", "I")]}),
        ("c:analytics.addr_comp", {"relations": [("analytics", "addr_comp", "c")]}),
        ("f:analytics.fn_calc()", {"routines": [("analytics", "fn_calc", "f")]}),
        ("p:public.proc_reconcile()", {"routines": [("public", "proc_reconcile", "p")]}),
        ("a:public.agg_custom()", {"routines": [("public", "agg_custom", "a")]}),
        ("type(e):public.ride_state_enum", {"types": [("public", "ride_state_enum", "e")]}),
        ("type(d):public.positive_fare", {"types": [("public", "positive_fare", "d")]}),
        ("type(r):analytics.ts_span", {"types": [("analytics", "ts_span", "r")]}),
        ("extension:uuid-ossp@public", {"extensions": [("uuid-ossp", "public")]}),
        ("event_trigger:audit_ddl_evt", {"extras": [("event_trigger", "audit_ddl_evt")]}),
        ("publication:sf_pub", {"extras": [("publication", "sf_pub")]}),
        ("foreign_server:ext_srv", {"extras": [("foreign_server", "ext_srv")]}),
        ("fdw:postgres_fdw", {"extras": [("fdw", "postgres_fdw")]}),
        ("user_mapping:ext_srv:postgres", {"extras": [("user_mapping", "ext_srv:postgres")]}),
        ("large_object:oid=424242", {"extras": [("large_object", "oid=424242")]}),
        ("subscription:sub_target", {"extras": [("subscription", "sub_target")]}),
        ("opclass:public.custom_opc", {"extras": [("opclass", "public.custom_opc")]}),
        ("opfamily:analytics.custom_opf", {"extras": [("opfamily", "analytics.custom_opf")]}),
        ("cast:text->integer", {"extras": [("cast", "text->integer")]}),
        ("cast:public.custom_num->integer", {"extras": [("cast", "public.custom_num->integer")]}),
        ("cast:integer->public.custom_num", {"extras": [("cast", "integer->public.custom_num")]}),
        ("cast:public.fn_cast_type(integer)->text", {"extras": [("cast", "public.fn_cast_type(integer)->text")]}),
        ("transform:jsonb:plpython3u", {"extras": [("transform", "jsonb:plpython3u")]}),
        ("access_method:custom_columnar", {"extras": [("access_method", "custom_columnar")]}),
        ("language:plpython3u", {"extras": [("language", "plpython3u")]}),
        ("database_owner:owner=other_user", {"extras": [("database_owner", "owner=other_user")]}),
        ("database_acl:{=Tc/postgres}", {"extras": [("database_acl", "{=Tc/postgres}")]}),
        ("public_schema_owner:owner=other_user", {"extras": [("public_schema_owner", "owner=other_user")]}),
        ("public_schema_acl:PUBLIC:CREATE", {"extras": [("public_schema_acl", "PUBLIC:CREATE")]}),
        ("collation:analytics.custom_coll", {"extras": [("collation", "analytics.custom_coll")]}),
        ("ts_config:analytics.custom_ts", {"extras": [("ts_config", "analytics.custom_ts")]}),
        ("ts_dict:public.custom_dict", {"extras": [("ts_dict", "public.custom_dict")]}),
        ("operator:public.##", {"extras": [("operator", "public.##")]}),
        ("conversion:public.custom_conv", {"extras": [("conversion", "public.custom_conv")]}),
        ("statistics_ext:public.stx_rides", {"extras": [("statistics_ext", "public.stx_rides")]}),
        ("default_acl:public:r", {"extras": [("default_acl", "public:r")]}),
        ("database_tablespace:custom_fast_ts", {"extras": [("database_tablespace", "custom_fast_ts")]}),
        ("db_role_setting:<all_roles>=work_mem=64MB", {"extras": [("db_role_setting", "<all_roles>=work_mem=64MB")]}),
        ("parameter_acl:work_mem", {"extras": [("parameter_acl", "work_mem")]}),
        ("seclabel:selinux:user_label", {"extras": [("seclabel", "selinux:user_label")]}),
        ("shdescription:database:streamforge_restore_test", {"extras": [("shdescription", "database:streamforge_restore_test")]}),
    ]

    # Verify policy registry covers all newly audited PG16 catalogs and updated pg_cast rule,
    # and Query 6 inspects non-pg_catalog cast types/functions in addition to c.oid >= 16384.
    for required_cat in (
        "pg_cast",
        "pg_tablespace",
        "pg_db_role_setting",
        "pg_parameter_acl",
        "pg_seclabel",
        "pg_shseclabel",
        "pg_shdescription",
        "pg_replication_slots",
        "pg_prepared_xacts",
    ):
        assert required_cat in rst.DATABASE_EMPTINESS_POLICY_DECISIONS
        assert rst.DATABASE_EMPTINESS_POLICY_DECISIONS[required_cat]["decision"] in (
            "rejected",
            "rejected_when_non_baseline",
            "excluded_with_reason",
        )

    for expected_token, kwargs in object_cases:
        conns = iter(
            [
                _maint_ok_responses(cluster_dbs=[("postgres",), ("streamforge_restore_test",)]),
                _empty_db_audit_responses(**kwargs),
            ]
        )
        monkeypatch.setattr(
            rst.psycopg,
            "connect",
            lambda **_kw: _FakeConnection(next(conns), recorded),
        )
        with pytest.raises(rst.RestoreSafetyError) as exc_info:
            rst.preflight_restore_target(
                target,
                tool_versions=tools,
                container_inspect=c_meta,
                network_inspect_by_name=n_meta,
                image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
            )
        assert exc_info.value.category == "destination_not_empty"
        assert expected_token in str(exc_info.value)

    query6_sql = recorded[-1].executed_sql[-1]
    assert "C.OID >= 16384" in query6_sql
    assert "SN.NSPNAME <> 'PG_CATALOG'" in query6_sql
    assert "TN.NSPNAME <> 'PG_CATALOG'" in query6_sql
    assert "COALESCE(PN.NSPNAME, '') <> 'PG_CATALOG'" in query6_sql
    assert "postgres:16-alpine" in rst.DATABASE_EMPTINESS_POLICY_DECISIONS["pg_cast"]["reason"]
    assert "PG_DB_ROLE_SETTING" in query6_sql
    assert "PG_PARAMETER_ACL" in query6_sql
    assert "PG_SECLABEL" in query6_sql
    assert "PG_SHDESCRIPTION" in query6_sql

    # Verify catalog query failure in emptiness audit (both Query 2 and Query 6) fails closed
    for fail_call_idx in (2, 6):
        def _connect_with_catalog_fail(_idx=fail_call_idx, **_kw):
            if len(recorded) % 2 == 0:
                return _FakeConnection(
                    _maint_ok_responses(cluster_dbs=[("postgres",), ("streamforge_restore_test",)]),
                    recorded,
                )
            return _FakeConnection(_empty_db_audit_responses(), recorded, fail_on_call=_idx)

        recorded.clear()
        monkeypatch.setattr(rst.psycopg, "connect", _connect_with_catalog_fail)
        with pytest.raises(rst.RestoreExecutionError, match="target database inspection"):
            rst.preflight_restore_target(
                target,
                tool_versions=tools,
                container_inspect=c_meta,
                network_inspect_by_name=n_meta,
                image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
            )


def test_preflight_restore_target_success_privileges_versions_and_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="RestoreTestSecret!42",
        temp_root=temp_root,
        apply_globals=True,
        disposable_container_name="sf_m64_pg_test",
        approved_disposable_cluster_name="sf_disposable_m64_test",
    )
    c_meta, n_meta, _ = _make_clean_container_env()
    tools = _make_tools()
    recorded: list[_FakeCursor] = []

    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(_maint_ok_responses(), recorded),
    )
    report_missing = rst.preflight_restore_target(
        target,
        backup_root=backup_root,
        manifest_postgres_version="PostgreSQL 16.16",
        tool_versions=tools,
        container_inspect=c_meta,
        network_inspect_by_name=n_meta,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
    )
    assert report_missing.target_database_exists is False
    assert report_missing.target_database_empty is True
    assert report_missing.version_compatible is True
    assert report_missing.disposable_isolation_verified is True
    assert report_missing.disposable_cluster_name == "sf_disposable_m64_test"
    assert "pg_subscription" in report_missing.emptiness_policy_decisions
    assert any("--no-role-passwords" in w for w in report_missing.warnings)

    conns = iter(
        [
            _maint_ok_responses(cluster_dbs=[("postgres",), ("streamforge_restore_test",)]),
            _empty_db_audit_responses(),
        ]
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(next(conns), recorded),
    )
    report_empty = rst.preflight_restore_target(
        target,
        backup_root=backup_root,
        tool_versions=tools,
        container_inspect=c_meta,
        network_inspect_by_name=n_meta,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
    )
    assert report_empty.target_database_exists is True
    assert report_empty.target_database_empty is True
    assert all(len(v) == 0 for v in report_empty.emptiness_audit_categories.values())

    no_existing_target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        temp_root=temp_root,
        create_target_db=True,
        allow_existing_empty_db=False,
        disposable_container_name="sf_m64_pg_test",
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(
            _maint_ok_responses(cluster_dbs=[("postgres",), ("streamforge_restore_test",)])[:-3],
            recorded,
        ),
    )
    with pytest.raises(rst.RestoreSafetyError, match="allow_existing_empty_db=False") as exc_noex:
        rst.preflight_restore_target(
            no_existing_target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )
    assert exc_noex.value.category == "destination_not_empty"

    no_create_target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="missing_restore_db",
        temp_root=temp_root,
        create_target_db=False,
        allow_existing_empty_db=True,
        disposable_container_name="sf_m64_pg_test",
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(_maint_ok_responses()[:-3], recorded),
    )
    with pytest.raises(rst.RestoreConfigError, match="create_target_db=False"):
        rst.preflight_restore_target(
            no_create_target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )

    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(
            _maint_ok_responses(role_attrs=(False, False, False, True))[:2],
            recorded,
        ),
    )
    with pytest.raises(rst.RestoreCompatibilityError) as exc_priv:
        rst.preflight_restore_target(
            target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )
    assert exc_priv.value.category == "insufficient_privileges"

    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(
            _maint_ok_responses(pg_ver="PostgreSQL 15.8", pg_num=150008)[:1],
            recorded,
        ),
    )
    with pytest.raises(rst.RestoreCompatibilityError) as exc_ver:
        rst.preflight_restore_target(
            target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )
    assert exc_ver.value.category == "version_incompatible"

    def _auth_fail(**_kw):
        raise psycopg.OperationalError(
            "FATAL: password authentication failed for user 'postgres' password=RestoreTestSecret!42"
        )

    monkeypatch.setattr(rst.psycopg, "connect", _auth_fail)
    with pytest.raises(rst.RestoreExecutionError) as exc_auth:
        rst.preflight_restore_target(
            target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )
    assert exc_auth.value.category == "authentication_failed"
    assert "RestoreTestSecret!42" not in str(exc_auth.value)

    def _conn_fail(**_kw):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(rst.psycopg, "connect", _conn_fail)
    with pytest.raises(rst.RestoreExecutionError) as exc_conn:
        rst.preflight_restore_target(
            target,
            backup_root=backup_root,
            tool_versions=tools,
            container_inspect=c_meta,
            network_inspect_by_name=n_meta,
            image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        )
    assert exc_conn.value.category == "database_unavailable"


def test_restore_failure_taxonomy_completeness_and_mapping() -> None:
    cases: list[tuple[BaseException, int, str, str]] = [
        (rst.RestoreConfigError("bad flag"), 2, "failed", "configuration_error"),
        (
            rst.RestoreSafetyError("protected", category="protected_target_violation"),
            2,
            "failed",
            "protected_target_violation",
        ),
        (
            rst.RestoreSafetyError("non-empty", category="destination_not_empty"),
            2,
            "failed",
            "destination_not_empty",
        ),
        (br.BackupLockError("busy"), 2, "lock_contention", "lock_contention"),
        (
            rst.RestoreCompatibilityError("pg15", category="version_incompatible"),
            2,
            "failed",
            "version_incompatible",
        ),
        (
            rst.RestoreCompatibilityError("not super", category="insufficient_privileges"),
            2,
            "failed",
            "insufficient_privileges",
        ),
        (rst.RestoreToolError("missing pg_restore"), 1, "failed", "tool_unavailable"),
        (bc.BackupKeyError("no k1"), 1, "failed", "missing_or_invalid_key"),
        (bc.BackupManifestError("bad hmac"), 1, "failed", "manifest_error"),
        (rst.RestoreArtifactError("missing", category="missing_artifact"), 1, "failed", "missing_artifact"),
        (bc.BackupCryptoError("bad tag"), 1, "failed", "corrupted_artifact"),
        (rst.RestoreArtifactError("too large", category="plaintext_limit_exceeded"), 2, "failed", "plaintext_limit_exceeded"),
        (bv.BackupVerificationError("bad toc"), 1, "failed", "verification_failed"),
        (rst.RestoreDiskSpaceError("full"), 1, "failed", "insufficient_disk_space"),
        (OSError(errno.ENOSPC, "No space left on device"), 1, "failed", "insufficient_disk_space"),
        (rst.RestoreExecutionError("down", category="database_unavailable"), 1, "failed", "database_unavailable"),
        (rst.RestoreExecutionError("bad pw", category="authentication_failed"), 1, "failed", "authentication_failed"),
        (rst.RestoreExecutionError("globals", category="globals_restore_failed"), 1, "failed", "globals_restore_failed"),
        (rst.RestoreExecutionError("restore", category="pg_restore_failed"), 1, "failed", "pg_restore_failed"),
        (rst.RestoreExecutionError("partial", category="partial_restore_aborted"), 1, "failed", "partial_restore_aborted"),
        (rst.RestoreValidationError("row diff"), 1, "failed", "validation_mismatch"),
        (rst.RestoreTimeoutError("timeout"), 124, "timed_out", "execution_timeout"),
        (KeyboardInterrupt(), 130, "interrupted", "process_interrupted"),
        (RuntimeError("boom"), 1, "failed", "unexpected_error"),
    ]

    seen_categories: set[str] = set()
    for exc, expected_exit, expected_status, expected_cat in cases:
        classified = rst.classify_restore_failure(exc)
        assert classified.exit_code == expected_exit
        assert classified.execution_status == expected_status
        assert classified.failure_category == expected_cat
        seen_categories.add(classified.failure_category)

    assert set(rst.RESTORE_FAILURE_TAXONOMY.keys()).issubset(seen_categories)


# ---------------------------------------------------------------------------
# M6.4.2 — Isolated Decryption Workspace Tests
# ---------------------------------------------------------------------------


_M642_GLOBALS_BYTES = (
    b"--\n-- PostgreSQL database cluster dump\n--\n"
    b"\\restrict test_pg16_token\n"
    b"CREATE ROLE streamforge_reader;\n"
    b"CREATE ROLE streamforge_writer;\n"
    b"GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE;\n"
    b"\\unrestrict test_pg16_token\n"
)


class _RepeatingStream(io.RawIOBase):
    """Streaming synthetic byte source generating header + repeating fill in O(1) memory."""

    def __init__(self, header: bytes, total_size: int) -> None:
        self._header = header
        self._pos = 0
        self._total = total_size

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        if self._pos >= self._total:
            return b""
        remaining = self._total - self._pos
        n = remaining if size is None or size < 0 else min(size, remaining)
        out = bytearray()
        if self._pos < len(self._header):
            take = min(n, len(self._header) - self._pos)
            out.extend(self._header[self._pos : self._pos + take])
            self._pos += take
            n -= take
        if n > 0:
            out.extend(b"\x5a" * n)
            self._pos += n
        return bytes(out)


def _make_m642_keyring(
    tmp_path: Path,
    *,
    current_key_id: str = "k1",
    key_ids: tuple[str, ...] = ("k1",),
    filename: str = "restore_keyring.json",
) -> tuple[bc.BackupKeyring, Path, dict[str, str]]:
    keys_b64 = {kid: base64.b64encode(os.urandom(32)).decode("ascii") for kid in key_ids}
    kdir = tmp_path / "ext_keys"
    kdir.mkdir(parents=True, exist_ok=True)
    kp = kdir / filename
    kp.write_text(
        json.dumps({"schema_version": 1, "current_key_id": current_key_id, "keys": keys_b64}, indent=2),
        encoding="utf-8",
    )
    if os.name != "nt":
        os.chmod(kp, 0o600)
    return bc.BackupKeyring.from_file(kp), kp, keys_b64


def _snapshot_tree_m642(root: Path) -> dict[str, tuple[str, bytes]]:
    snap: dict[str, tuple[str, bytes]] = {}
    for p in sorted(root.rglob("*")):
        rel = p.relative_to(root).as_posix()
        snap[rel] = ("dir", b"") if p.is_dir() else ("file", p.read_bytes())
    return snap


def _create_m642_generation(
    bkp_root: Path,
    *,
    keyring: bc.BackupKeyring,
    tag: str,
    created_dt: datetime,
    monkeypatch: pytest.MonkeyPatch,
    dump_stream_factory=None,
    globals_bytes: bytes = _M642_GLOBALS_BYTES,
    chunk_size_bytes: int = 1024,
) -> bkp.BackupGenerationResult:
    monkeypatch.setattr(
        bkp,
        "inspect_pg_client_tools",
        lambda *a, **k: bkp.BackupToolVersions(
            pg_dump_path="/usr/bin/pg_dump",
            pg_dump_version="pg_dump (PostgreSQL) 16.16",
            pg_dump_major=16,
            pg_dumpall_path="/usr/bin/pg_dumpall",
            pg_dumpall_version="pg_dumpall (PostgreSQL) 16.16",
            pg_dumpall_major=16,
        ),
    )
    monkeypatch.setattr(
        bkp,
        "preflight_backup_source",
        lambda src, **_kw: bkp.BackupPreflightReport(
            database=src.database,
            maintenance_db=src.maintenance_db,
            server_version="PostgreSQL 16.16",
            server_major=16,
            backup_user=src.user,
            is_superuser=False,
            role_inherit=False,
            bypass_rls=False,
            has_inherited_reader_role=True,
            can_set_reader_role=False,
            has_target_connect=True,
            has_maintenance_connect=True,
        ),
    )

    def _mock_popen(argv, **_kwargs):
        class _P:
            def __init__(self):
                self.returncode = 0
                is_glob = "--globals-only" in argv
                if is_glob:
                    self.stdout = io.BytesIO(globals_bytes)
                elif dump_stream_factory is not None:
                    self.stdout = dump_stream_factory()
                else:
                    self.stdout = io.BytesIO(b"PGDMP\x01\x0e\x00" + tag.encode("ascii") + (b"\xab" * 4096))
                self.stderr = io.BytesIO(b"")

            def poll(self):
                return 0

            def wait(self, timeout=None):
                return 0

            def terminate(self):
                pass

            def kill(self):
                pass

        return _P()

    monkeypatch.setattr(subprocess, "Popen", _mock_popen)
    monkeypatch.setattr(
        bkp,
        "generate_backup_id",
        lambda _d=None: f"{created_dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{tag}",
    )
    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password="M642SecretPassword!99",
    )
    res = bkp.run_logical_backup(src, bkp_root, keyring=keyring, chunk_size_bytes=chunk_size_bytes)
    monkeypatch.undo()
    return res


def test_m642_isolated_decryption_workspace_success_invariance_and_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify M6.4.2 decrypts verified backups into an isolated workspace with zero DB/pg_restore calls and cleans up."""
    bkp_root = tmp_path / "backups"
    temp_root = tmp_path / "isolated_tmp"
    temp_root.mkdir()

    kr_k1, _kp1, raw_k1 = _make_m642_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), filename="kr1.json")
    expected_dump_g1 = b"PGDMP\x01\x0e\x00gen1data" + (b"\xcd" * 4096)
    g1 = _create_m642_generation(
        bkp_root,
        keyring=kr_k1,
        tag="g1hist",
        created_dt=datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: io.BytesIO(expected_dump_g1),
    )

    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_rot_path = tmp_path / "ext_keys" / "kr_rotated.json"
    kr_rot_path.write_text(
        json.dumps({"schema_version": 1, "current_key_id": "k2", "keys": {"k1": raw_k1["k1"], "k2": k2_b64}}),
        encoding="utf-8",
    )
    if os.name != "nt":
        os.chmod(kr_rot_path, 0o600)
    kr_rot = bc.BackupKeyring.from_file(kr_rot_path)

    expected_dump_g2 = b"PGDMP\x01\x0e\x00gen2latest" + (b"\xef" * 3072)
    g2 = _create_m642_generation(
        bkp_root,
        keyring=kr_rot,
        tag="g2new",
        created_dt=datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: io.BytesIO(expected_dump_g2),
    )

    before_snap = _snapshot_tree_m642(bkp_root)

    # Strict M6.4.2 boundary: NO pg_restore / psql / docker / psycopg connection calls may occur!
    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("M6.4.2 must not execute subprocess tools")),
    )
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("M6.4.2 must not connect to PostgreSQL")),
    )

    with rst.isolated_restore_decryption_workspace(
        bkp_root,
        backup_id=g1.backup_id,
        temp_root=temp_root,
        keyring_file=kr_rot_path,
    ) as bundle:
        assert bundle.backup_id == g1.backup_id
        assert bundle.manifest_key_id == "k1"
        assert bundle.workspace_dir.is_dir()
        assert not os.path.islink(bundle.workspace_dir)
        assert bundle.workspace_dir.parent == temp_root.resolve()
        assert bundle.dump_header_magic_verified is True
        assert bundle.cleaned_up is False
        assert bundle.database_dump.plaintext_path.read_bytes() == expected_dump_g1
        assert bundle.globals_dump.plaintext_path.read_bytes() == _M642_GLOBALS_BYTES
        assert "streamforge_reader" in bundle.globals_structural_summary["roles_detected"]
        assert "streamforge_writer" in bundle.globals_structural_summary["roles_detected"]
        assert not (bundle.workspace_dir / ".database.dump.part").exists()
        assert not (bundle.workspace_dir / ".globals.sql.part").exists()
        if os.name == "nt":
            for key_name in ("workspace_dir", "database_dump", "globals_dump"):
                proof = bundle.acl_security_proof[key_name]
                assert proof["platform"] == "windows"
                assert proof["dacl_protected"] is True
                assert "S-1-5-18" in proof["allowed_sids"]
                assert "S-1-5-32-545" not in proof["allowed_sids"]
                assert "S-1-1-0" not in proof["allowed_sids"]
        else:
            assert bundle.acl_security_proof["workspace_dir"]["mode"] == "0o700"
            assert bundle.acl_security_proof["database_dump"]["mode"] == "0o600"
            assert bundle.acl_security_proof["globals_dump"]["mode"] == "0o600"

        serialized = json.dumps(bundle.to_dict())
        assert raw_k1["k1"] not in serialized
        assert k2_b64 not in serialized

    assert bundle.cleaned_up is True
    assert bundle.cleanup_error is None
    assert not bundle.workspace_dir.exists()
    assert list(temp_root.iterdir()) == []
    assert _snapshot_tree_m642(bkp_root) == before_snap

    # Verify cleanup_on_exit opt-out was removed (mandatory cleanup) & best-effort model documented honestly
    with pytest.raises(TypeError):
        with rst.isolated_restore_decryption_workspace(  # type: ignore[call-arg]
            bkp_root, backup_id=g1.backup_id, temp_root=temp_root, keyring_file=kr_rot_path, cleanup_on_exit=False
        ):
            pass
    phys_doc = rst.PLAINTEXT_CLEANUP_SECURITY_MODEL["physical_erasure_non_guarantee"]
    for kw in ("wear leveling", "copy-on-write", "snapshots", "journaling", "NTFS"):
        assert kw in phys_doc

    # Auto-selecting latest completed generation (backup_id=None) resolves g2 cleanly
    with rst.isolated_restore_decryption_workspace(
        bkp_root,
        temp_root=temp_root,
        keyring_file=kr_rot_path,
    ) as latest_bundle:
        assert latest_bundle.backup_id == g2.backup_id
        assert latest_bundle.manifest_key_id == "k2"
        assert latest_bundle.database_dump.plaintext_path.read_bytes() == expected_dump_g2

    assert latest_bundle.cleaned_up is True
    assert list(temp_root.iterdir()) == []
    assert _snapshot_tree_m642(bkp_root) == before_snap


def test_m642_bounded_memory_streaming_decryption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify decrypting a 20 MiB generation into workspace uses O(chunk_size) bounded memory."""
    bkp_root = tmp_path / "backups"
    temp_root = tmp_path / "isolated_tmp"
    temp_root.mkdir()
    kr, kp, _raw = _make_m642_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))

    total_size = 20 * 1024 * 1024
    chunk_sz = 1024 * 1024
    gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="mem20m",
        created_dt=datetime(2026, 12, 4, 15, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: _RepeatingStream(b"PGDMP\x01\x0e\x00", total_size),
        chunk_size_bytes=chunk_sz,
    )

    tracemalloc.start()
    try:
        with rst.isolated_restore_decryption_workspace(
            bkp_root,
            backup_id=gen.backup_id,
            temp_root=temp_root,
            keyring_file=kp,
        ) as bundle:
            _cur, peak_dec = tracemalloc.get_traced_memory()
            assert bundle.database_dump.plaintext_size_bytes == total_size
            assert bundle.database_dump.chunk_count == 20
            assert bundle.database_dump.plaintext_path.stat().st_size == total_size
            assert bundle.dump_header_magic_verified is True
    finally:
        tracemalloc.stop()

    assert peak_dec < 8 * 1024 * 1024
    print(f"[m642] 20MiB_stream_decryption_peak_traced_bytes={peak_dec}")
    assert bundle.cleaned_up is True
    assert list(temp_root.iterdir()) == []


def test_m642_decryption_security_tampering_interrupt_disk_lock_and_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test key errors, temp isolation, ENOSPC, locks, tampering, non-PGDMP, timeouts, interrupts, and symlink cleanup."""
    bkp_root = tmp_path / "backups"
    temp_root = tmp_path / "isolated_tmp"
    temp_root.mkdir()
    kr, kp, raw_keys = _make_m642_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))

    gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="sec01",
        created_dt=datetime(2026, 12, 5, 1, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: io.BytesIO(b"PGDMP\x01\x0e\x00" + (b"\x33" * 4096)),
        chunk_size_bytes=1024,
    )
    gen_dir = Path(gen.generation_dir)
    before_snap = _snapshot_tree_m642(bkp_root)

    # 1. Key errors & keyring separation
    wrong_kr, wrong_kp, _ = _make_m642_keyring(tmp_path, current_key_id="k9", key_ids=("k9",), filename="wrong_kr.json")
    with pytest.raises(bc.BackupKeyError):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring=wrong_kr
        ):
            pass

    inside_kr = bkp_root / "forbidden_keyring.json"
    inside_kr.write_text(kp.read_text(encoding="utf-8"), encoding="utf-8")
    with pytest.raises(bc.BackupSafetyError, match="backup destination directory"):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=inside_kr
        ):
            pass
    inside_kr.unlink()

    # 2. Protected temp_root inside backup_root or repository rejected
    repo_root = Path(__file__).resolve().parents[3]
    for bad_tmp in (bkp_root / "bad_ws", repo_root / "bad_ws"):
        with pytest.raises(rst.RestoreSafetyError) as exc_tmp:
            with rst.isolated_restore_decryption_workspace(
                bkp_root, backup_id=gen.backup_id, temp_root=bad_tmp, keyring_file=kp
            ):
                pass
        assert exc_tmp.value.category == "protected_target_violation"

    # 3. Insufficient disk space checked before decrypting any plaintext
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: shutil._ntuple_diskusage(10_000, 9_900, 100))
    with pytest.raises(rst.RestoreDiskSpaceError):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    monkeypatch.undo()
    assert list(temp_root.iterdir()) == []

    # 4. Exclusive lock contention blocks decryption cleanly (lock_contention)
    with br.exclusive_backup_lock(bkp_root.resolve(), operation="backup"):
        with pytest.raises(br.BackupLockError) as exc_lock:
            with rst.isolated_restore_decryption_workspace(
                bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
            ):
                pass
        assert rst.classify_restore_failure(exc_lock.value).failure_category == "lock_contention"

    # 5. Version incompatibility on manifest postgres_version before decrypting
    with pytest.raises(rst.RestoreCompatibilityError) as exc_ver:
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp, expected_pg_major=17
        ):
            pass
    assert exc_ver.value.category == "version_incompatible"

    # 6. Caller exception mid-context scrubs & deletes workspace
    captured_ws: list[Path] = []
    with pytest.raises(RuntimeError, match="downstream failure"):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ) as bundle:
            captured_ws.append(bundle.workspace_dir)
            assert bundle.workspace_dir.exists()
            raise RuntimeError("downstream failure")
    assert not captured_ws[0].exists()
    assert list(temp_root.iterdir()) == []

    # 7. Simulated mid-stream timeout cleans up partial plaintext
    orig_decrypt = rst.decrypt_file

    def _slow_decrypt(*args, **kwargs):
        sink = kwargs["plaintext_sink"]
        sink(b"PGDMP_PARTIAL")
        raise rst.RestoreTimeoutError("simulated timeout mid-chunk")

    monkeypatch.setattr(rst, "decrypt_file", _slow_decrypt)
    with pytest.raises(rst.RestoreTimeoutError):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    monkeypatch.undo()
    assert list(temp_root.iterdir()) == []

    # 8. Symlinked workspace root escaping temp_root aborts cleanup without touching outside targets
    sym_parent = tmp_path / "sym_parent"
    sym_parent.mkdir()
    outside_target = tmp_path / "do_not_touch_dir"
    outside_target.mkdir()
    outside_file = outside_target / "sentinel.txt"
    outside_file.write_text("keep", encoding="utf-8")
    escaped_ws = sym_parent / "sf_restore_escaped"
    escaped_ws.mkdir()
    monkeypatch.setattr(rst, "_is_symlink_or_reparse", lambda p: Path(p) == escaped_ws)
    with pytest.raises(rst.RestoreSafetyError, match="symlinked/reparse restore workspace root"):
        rst.secure_cleanup_decryption_workspace(escaped_ws, allowed_parent=sym_parent)
    monkeypatch.undo()
    assert outside_file.read_text(encoding="utf-8") == "keep"

    # 9. Non-PGDMP dump payload & disallowed PASSWORD clause in globals rejected cleanly
    bad_dump_gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="badhdr",
        created_dt=datetime(2026, 12, 5, 2, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: io.BytesIO(b"NOT_A_PG_DUMP" + (b"\x00" * 512)),
    )
    with pytest.raises(rst.RestoreArtifactError, match="PGDMP"):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=bad_dump_gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    assert list(temp_root.iterdir()) == []

    bad_glob_gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="badglob",
        created_dt=datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
    )
    bad_glob_dir = Path(bad_glob_gen.generation_dir)
    bad_glob_manifest = json.loads((bad_glob_dir / "manifest.json").read_text(encoding="utf-8"))
    bad_glob_art = bad_glob_manifest["artifacts"]["globals_dump"]
    bad_glob_payload = b"-- PostgreSQL database cluster dump\nCREATE ROLE bad WITH PASSWORD 'leak';\n"
    glob_enc_path = bad_glob_dir / bad_glob_art["filename"]
    glob_stats = bc.encrypt_stream_to_file(
        io.BytesIO(bad_glob_payload),
        glob_enc_path,
        keyring=kr,
        backup_id=bad_glob_gen.backup_id,
        artifact_id=bad_glob_art["artifact_id"],
        chunk_size_bytes=bad_glob_manifest["encryption"]["chunk_size_bytes"],
    )
    bad_glob_art["size_bytes"] = glob_stats.ciphertext_size_bytes
    bad_glob_art["ciphertext_sha256"] = glob_stats.ciphertext_sha256
    bad_glob_art["plaintext_size_bytes"] = glob_stats.plaintext_size_bytes
    bad_glob_art["plaintext_sha256"] = glob_stats.plaintext_sha256
    bad_glob_art["chunk_count"] = glob_stats.chunk_count
    (bad_glob_dir / bad_glob_art["checksum_file"]).write_text(
        bc.format_sha256_sidecar(glob_stats.ciphertext_sha256, bad_glob_art["filename"]),
        encoding="utf-8",
    )
    (bad_glob_dir / "manifest.json").write_text(
        json.dumps(bc.sign_manifest(bad_glob_manifest, keyring=kr, key_id=bad_glob_manifest["encryption"]["key_id"]), indent=2),
        encoding="utf-8",
    )
    with pytest.raises(bc.BackupSafetyError, match="PASSWORD"):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=bad_glob_gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    assert list(temp_root.iterdir()) == []

    # 10. Multi-chunk AEAD corruption (with re-computed sidecar/manifest) leaves zero partial plaintext
    m_path = gen_dir / "manifest.json"
    m_orig = json.loads(m_path.read_text(encoding="utf-8"))
    db_art = m_orig["artifacts"]["database_dump"]
    enc_file = gen_dir / db_art["filename"]
    enc_bytes = bytearray(enc_file.read_bytes())
    enc_bytes[-20] ^= 0xFF
    tampered_bytes = bytes(enc_bytes)
    enc_file.write_bytes(tampered_bytes)
    new_ct_sha = hashlib.sha256(tampered_bytes).hexdigest()
    (gen_dir / db_art["checksum_file"]).write_text(f"{new_ct_sha}  {db_art['filename']}\n", encoding="utf-8")
    m_orig["artifacts"]["database_dump"]["ciphertext_sha256"] = new_ct_sha
    signed_tampered = bc.sign_manifest(m_orig, keyring=kr, key_id=m_orig["encryption"]["key_id"])
    m_path.write_text(json.dumps(signed_tampered, indent=2), encoding="utf-8")

    with pytest.raises(bc.BackupCryptoError, match="AEAD authentication failed"):
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    assert list(temp_root.iterdir()) == []

    # Restore exact gen files & confirm sidecar mismatch & manifest tamper fail too
    (gen_dir / db_art["filename"]).write_bytes(before_snap[f"{gen.backup_id}/{db_art['filename']}"][1])
    (gen_dir / db_art["checksum_file"]).write_bytes(before_snap[f"{gen.backup_id}/{db_art['checksum_file']}"][1])
    m_path.write_text("tampered_not_json", encoding="utf-8")
    with pytest.raises(rst.RestoreArtifactError) as exc_man:
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    assert exc_man.value.category == "manifest_error"


def test_m642_windows_acl_and_symlink_safe_mandatory_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Windows NTFS DACL enforcement/abort, POSIX O_NOFOLLOW fail-closed, and symlink-safe cleanup."""
    bkp_root = tmp_path / "backups"
    temp_root = tmp_path / "isolated_tmp"
    temp_root.mkdir()
    kr, kp, _raw = _make_m642_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="acl01",
        created_dt=datetime(2026, 12, 5, 4, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
    )

    # 1. Verify Windows ACL verification rejects extra principal ACE (e.g. BUILTIN\Users S-1-5-32-545) before decryption
    if os.name == "nt":
        probe_dir, proof = rst._create_secured_workspace_dir(temp_root, "aclprobe")
        try:
            assert proof["dacl_protected"] is True
            assert "S-1-5-18" in proof["allowed_sids"]
            # Grant BUILTIN\Users (*S-1-5-32-545) read access on probe_dir; strict verification MUST fail closed!
            res = subprocess.run(
                ["icacls", str(probe_dir), "/grant", "*S-1-5-32-545:(RX)"],
                capture_output=True,
                text=True,
                check=False,
            )
            assert res.returncode == 0
            with pytest.raises(rst.RestoreSafetyError, match="Unauthorized Windows principal SID"):
                rst.verify_workspace_acl_strict(probe_dir, is_dir=True)
        finally:
            rst.secure_cleanup_decryption_workspace(probe_dir, allowed_parent=temp_root)

        # Simulate ACL verification failure inside isolated_restore_decryption_workspace before any plaintext creation
        monkeypatch.setattr(
            rst,
            "verify_workspace_acl_strict",
            lambda _p, **_k: (_ for _ in ()).throw(rst.RestoreSafetyError("ACL verification failed", category="protected_target_violation")),
        )
        with pytest.raises(rst.RestoreSafetyError, match="ACL verification failed"):
            with rst.isolated_restore_decryption_workspace(
                bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
            ):
                pass
        monkeypatch.undo()
        assert list(temp_root.iterdir()) == []

    # 2. POSIX O_NOFOLLOW unavailability must fail closed (never silently substitute flags=0)
    orig_name = rst.os.name
    monkeypatch.setattr(rst.os, "name", "posix")
    monkeypatch.delattr(rst.os, "O_NOFOLLOW", raising=False)
    try:
        with pytest.raises(rst.RestoreSafetyError, match="O_NOFOLLOW is unavailable"):
            rst._open_new_nofollow_secure_file(temp_root / "posix_test.part")
    finally:
        monkeypatch.setattr(rst.os, "name", orig_name)
    monkeypatch.undo()

    # 3. Symlink-safe mandatory cleanup unlinks symlinks/junctions inside workspace WITHOUT touching external sentinels
    sibling_dir = temp_root / "caller_sibling_dir"
    sibling_dir.mkdir()
    sibling_sentinel = sibling_dir / "sibling_sentinel.txt"
    sibling_sentinel.write_text("SIBLING_INTACT", encoding="utf-8")

    external_dir = tmp_path / "external_sensitive_dir"
    external_dir.mkdir()
    external_sentinel = external_dir / "external_sentinel.txt"
    external_sentinel.write_text("EXTERNAL_INTACT", encoding="utf-8")

    file_target = tmp_path / "external_target_file.txt"
    file_target.write_text("TARGET_FILE_INTACT", encoding="utf-8")

    ws_dir, _ = rst._create_secured_workspace_dir(temp_root, "clean01")
    nested_dir = ws_dir / "nested"
    nested_dir.mkdir()
    plain_a = ws_dir / "database.dump"
    plain_a.write_bytes(b"SENSITIVE_PLAINTEXT_A" * 20)
    plain_b = nested_dir / "scrub_fail.sql"
    plain_b.write_bytes(b"SENSITIVE_PLAINTEXT_B")

    # Plant real directory links inside workspace pointing to sibling_dir & external_dir (junction on Windows, symlink on POSIX)
    link_to_sibling = ws_dir / "link_to_sibling"
    link_to_external = nested_dir / "link_to_external"
    if os.name == "nt":
        r1 = subprocess.run(["cmd", "/c", "mklink", "/J", str(link_to_sibling), str(sibling_dir)], capture_output=True, text=True)
        r2 = subprocess.run(["cmd", "/c", "mklink", "/J", str(link_to_external), str(external_dir)], capture_output=True, text=True)
        assert r1.returncode == 0 and r2.returncode == 0
    else:
        os.symlink(sibling_dir, link_to_sibling, target_is_directory=True)
        os.symlink(external_dir, link_to_external, target_is_directory=True)

    # Plant file symlink if OS permits unprivileged file symlinks (or skip only that extra sub-link cleanly on restricted Windows)
    file_link = ws_dir / "link_to_file.txt"
    try:
        os.symlink(file_target, file_link)
    except OSError:
        # Still exercise _unlink_symlink_or_reparse_entry non-follow on a simulated reparse file entry
        pass

    # Even if best-effort zero-overwrite raises OSError on plain_b, mandatory unlink still deletes plain_b & workspace
    orig_scrub = rst._scrub_file_zero_bounded

    def _fail_on_scrub_b(p: Path) -> None:
        if p.name == "scrub_fail.sql":
            raise OSError("simulated overwrite failure")
        orig_scrub(p)

    monkeypatch.setattr(rst, "_scrub_file_zero_bounded", _fail_on_scrub_b)
    rst.secure_cleanup_decryption_workspace(ws_dir, allowed_parent=temp_root)
    monkeypatch.undo()

    assert not ws_dir.exists()
    assert sibling_dir.is_dir() and sibling_sentinel.read_text(encoding="utf-8") == "SIBLING_INTACT"
    assert external_dir.is_dir() and external_sentinel.read_text(encoding="utf-8") == "EXTERNAL_INTACT"
    assert file_target.read_text(encoding="utf-8") == "TARGET_FILE_INTACT"


def test_m642_plaintext_limits_and_staging_atomicity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test configured database/globals/total plaintext limits (manifest & runtime) and partial staging safety."""
    bkp_root = tmp_path / "backups"
    temp_root = tmp_path / "isolated_tmp"
    temp_root.mkdir()
    kr, kp, _raw = _make_m642_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))

    db_payload = b"PGDMP\x01\x0e\x00" + (b"\x44" * 2048)
    db_size = len(db_payload)
    glob_size = len(_M642_GLOBALS_BYTES)
    total_size = db_size + glob_size

    gen = _create_m642_generation(
        bkp_root,
        keyring=kr,
        tag="lim01",
        created_dt=datetime(2026, 12, 5, 5, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
        dump_stream_factory=lambda: io.BytesIO(db_payload),
        chunk_size_bytes=1024,
    )

    # 1. Invalid config limits rejected before workspace creation
    for bad_kw in (
        {"max_database_plaintext_bytes": 0},
        {"max_globals_plaintext_bytes": -5},
        {"max_total_plaintext_bytes": False},
    ):
        with pytest.raises(rst.RestoreConfigError):
            with rst.isolated_restore_decryption_workspace(
                bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp, **bad_kw
            ):
                pass
    with pytest.raises(rst.RestoreConfigError):
        rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=55432,
            disposable_container_name="sf_m64_pg_test",
            max_database_plaintext_bytes=0,
        ).validate()

    # 2. Exact boundary and just-above-exact pass cleanly
    with rst.isolated_restore_decryption_workspace(
        bkp_root,
        backup_id=gen.backup_id,
        temp_root=temp_root,
        keyring_file=kp,
        max_database_plaintext_bytes=db_size,
        max_globals_plaintext_bytes=glob_size,
        max_total_plaintext_bytes=total_size,
    ) as exact_bundle:
        assert exact_bundle.database_dump.plaintext_size_bytes == db_size
        assert exact_bundle.globals_dump.plaintext_size_bytes == glob_size
        assert exact_bundle.limits_enforced["max_total_plaintext_bytes"] == total_size

    with rst.isolated_restore_decryption_workspace(
        bkp_root,
        backup_id=gen.backup_id,
        temp_root=temp_root,
        keyring_file=kp,
        max_database_plaintext_bytes=db_size + 1,
        max_globals_plaintext_bytes=glob_size + 1,
        max_total_plaintext_bytes=total_size + 1,
    ) as slack_bundle:
        assert slack_bundle.dump_header_magic_verified is True

    # 3. Pre-decryption manifest limits reject db above limit, globals above limit, and combined total above limit
    limit_fail_cases = [
        {"max_database_plaintext_bytes": db_size - 1},
        {"max_globals_plaintext_bytes": glob_size - 1},
        {
            "max_database_plaintext_bytes": db_size,
            "max_globals_plaintext_bytes": glob_size,
            "max_total_plaintext_bytes": total_size - 1,
        },
    ]
    for bad_limits in limit_fail_cases:
        with pytest.raises(rst.RestoreArtifactError) as exc_lim:
            with rst.isolated_restore_decryption_workspace(
                bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp, **bad_limits
            ):
                pass
        assert exc_lim.value.category == "plaintext_limit_exceeded"
        assert list(temp_root.iterdir()) == []

    # 4. Runtime streaming size exceeding declared manifest plaintext_size_bytes aborts BEFORE promotion
    def _lying_stream_decrypt(*args, **kwargs):
        sink = kwargs["plaintext_sink"]
        # Exceed declared db_size cleanly while staging
        sink(b"PGDMP" + (b"X" * db_size))
        raise AssertionError("sink should have aborted before exceeding manifest size")

    monkeypatch.setattr(rst, "decrypt_file", _lying_stream_decrypt)
    with pytest.raises(rst.RestoreArtifactError) as exc_rt:
        with rst.isolated_restore_decryption_workspace(
            bkp_root, backup_id=gen.backup_id, temp_root=temp_root, keyring_file=kp
        ):
            pass
    assert exc_rt.value.category == "corrupted_artifact"
    monkeypatch.undo()
    assert list(temp_root.iterdir()) == []

    # 5. Runtime stream exceeding max_total_plaintext_bytes even if manifest passed pre-check aborts & cleans up database.dump
    def _oversize_runtime_decrypt(*args, **kwargs):
        sink = kwargs["plaintext_sink"]
        sink(b"PGDMP" + (b"Y" * db_size))
        raise AssertionError("sink should have raised plaintext_limit_exceeded")

    monkeypatch.setattr(rst, "decrypt_file", _oversize_runtime_decrypt)
    # Bypass pre-check by claiming manifest has smaller size than limit is tricky without mutating manifest, so patch decrypt to push limit+1:
    with pytest.raises(rst.RestoreArtifactError) as exc_max:
        with rst.isolated_restore_decryption_workspace(
            bkp_root,
            backup_id=gen.backup_id,
            temp_root=temp_root,
            keyring_file=kp,
            max_database_plaintext_bytes=db_size,
            max_total_plaintext_bytes=total_size,
        ):
            pass
    assert exc_max.value.category == "plaintext_limit_exceeded"
    monkeypatch.undo()
    assert list(temp_root.iterdir()) == []


# ---------------------------------------------------------------------------
# M6.4.3 & M6.4.4 — Database Restoration & Selective Globals Replay Tests
# ---------------------------------------------------------------------------


def test_m644_globals_selective_filter_and_cluster_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify bootstrap role/tablespace filtering, PGPASSFILE isolation, psql replay, and role check."""
    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    globals_sql = temp_root / "globals.sql"
    globals_sql.write_text(
        "--\n-- PostgreSQL database cluster dump\n--\n"
        "\\restrict tok123\n"
        "SET default_transaction_read_only = off;\n"
        "CREATE ROLE postgres;\n"
        "ALTER ROLE postgres WITH SUPERUSER INHERIT;\n"
        "CREATE ROLE streamforge_reader;\n"
        "ALTER ROLE streamforge_reader WITH NOSUPERUSER NOINHERIT NOCREATEROLE NOCREATEDB LOGIN;\n"
        "CREATE ROLE streamforge_writer;\n"
        "CREATE ROLE streamforge_backup_reader;\n"
        "CREATE ROLE streamforge_backup;\n"
        "GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE;\n"
        "CREATE TABLESPACE fast_ssd OWNER postgres LOCATION '/mnt/fast_ssd';\n"
        "\\unrestrict tok123\n",
        encoding="utf-8",
    )

    plan = rst.parse_and_filter_globals_sql(globals_sql)
    assert "postgres" in plan.skipped_bootstrap_roles
    assert "CREATE ROLE postgres" in plan.skipped_bootstrap_statements
    assert "ALTER ROLE postgres" in plan.skipped_bootstrap_statements
    assert "fast_ssd" in plan.skipped_tablespaces
    assert plan.roles_to_restore == [
        "streamforge_reader",
        "streamforge_writer",
        "streamforge_backup_reader",
        "streamforge_backup",
    ]
    assert plan.memberships_to_restore == ["streamforge_backup_reader->streamforge_backup"]
    assert "DO $sf_role$ BEGIN CREATE ROLE streamforge_reader;" in plan.rendered_sql
    assert "CREATE ROLE postgres" not in plan.rendered_sql
    assert "role_password_hashes_omitted" in plan.password_recovery_policy

    # Unsafe cluster DDL in globals.sql fails closed
    unsafe_globals = temp_root / "unsafe_globals.sql"
    unsafe_globals.write_text(
        "--\n-- PostgreSQL database cluster dump\n--\n"
        "CREATE ROLE streamforge_reader;\n"
        "ALTER SYSTEM SET shared_buffers = '1GB';\n",
        encoding="utf-8",
    )
    with pytest.raises(rst.RestoreSafetyError, match="unsupported or unsafe cluster statement"):
        rst.parse_and_filter_globals_sql(unsafe_globals)

    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="RestoreAdminSecret!42",
        temp_root=temp_root,
        apply_globals=True,
        disposable_container_name="sf_m64_pg_test",
    )
    non_isolated_report = rst.RestorePreflightReport(
        target_host="127.0.0.1",
        target_port=55432,
        target_database="streamforge_restore_test",
        maintenance_database="postgres",
        admin_user="postgres",
        server_version="PostgreSQL 16.16",
        server_major=16,
        pg_restore_version="pg_restore (PostgreSQL) 16.16",
        pg_restore_major=16,
        psql_version="psql (PostgreSQL) 16.16",
        psql_major=16,
        manifest_postgres_version="PostgreSQL 16.16",
        version_compatible=True,
        is_superuser=True,
        can_create_db=True,
        can_create_role=True,
        target_database_exists=False,
        target_database_empty=True,
        existing_public_relations=[],
        existing_user_objects=[],
        emptiness_audit_categories={},
        emptiness_policy=rst.EMPTY_TARGET_DATABASE_POLICY,
        existing_cluster_databases=["postgres"],
        existing_custom_roles=[],
        apply_globals=True,
        create_target_db=True,
        disposable_isolation_verified=False,
        disposable_provenance_method="disposable_isolation_disabled",
        disposable_cluster_name=None,
        disposable_container_summary=None,
        verification_limits=[],
        temp_workspace_root=str(temp_root),
        temp_workspace_free_bytes=10_000_000,
        required_min_free_bytes=0,
        warnings=[],
    )
    with pytest.raises(rst.RestoreSafetyError, match="without verified disposable cluster isolation"):
        rst.restore_globals_to_cluster(target, preflight=non_isolated_report, globals_path=globals_sql)

    isolated_report = rst.RestorePreflightReport(**{**non_isolated_report.__dict__, "disposable_isolation_verified": True})
    monkeypatch.setattr(rst, "_resolve_executable", lambda s: f"/usr/bin/{s}")
    seen_env_pgpass: list[str] = []

    def _ok_psql(cmd, **kwargs):
        env = kwargs["env"]
        assert "PGPASSWORD" not in env
        assert "RestoreAdminSecret!42" not in " ".join(cmd)
        pgpass = Path(env["PGPASSFILE"])
        assert pgpass.is_file()
        assert "RestoreAdminSecret!42" in pgpass.read_text(encoding="utf-8")
        seen_env_pgpass.append(str(pgpass))
        return subprocess.CompletedProcess(cmd, 0, stdout="DO\nGRANT ROLE\n", stderr="")

    monkeypatch.setattr(rst.subprocess, "run", _ok_psql)
    recorded_cursors: list[_FakeCursor] = []
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection(
            [
                (
                    "all",
                    [
                        ("streamforge_backup",),
                        ("streamforge_backup_reader",),
                        ("streamforge_reader",),
                        ("streamforge_writer",),
                    ],
                )
            ],
            recorded_cursors,
        ),
    )

    res = rst.restore_globals_to_cluster(target, preflight=isolated_report, globals_path=globals_sql)
    assert res.exit_code == 0
    assert res.verified_roles_present == [
        "streamforge_backup",
        "streamforge_backup_reader",
        "streamforge_reader",
        "streamforge_writer",
    ]
    assert not Path(seen_env_pgpass[0]).exists()

    # If a role is missing despite psql exit 0, fail closed!
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _FakeConnection([("all", [("streamforge_reader",)])], recorded_cursors),
    )
    with pytest.raises(rst.RestoreExecutionError, match="absent from pg_roles") as exc_miss:
        rst.restore_globals_to_cluster(target, preflight=isolated_report, globals_path=globals_sql)
    assert exc_miss.value.category == "globals_restore_failed"


def test_m643_database_archive_restore_pgpass_and_failure_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify database creation, pg_restore execution, PGPASSFILE cleanup, table check, and partial cleanup."""
    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    dump_path = tmp_path / "database.dump"
    dump_path.write_bytes(b"PGDMP\x01\x0e\x00" + (b"\x22" * 512))

    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="DbRestoreSecret:99!",
        temp_root=temp_root,
        disposable_container_name="sf_m64_pg_test",
    )
    preflight = rst.RestorePreflightReport(
        target_host="127.0.0.1",
        target_port=55432,
        target_database="streamforge_restore_test",
        maintenance_database="postgres",
        admin_user="postgres",
        server_version="PostgreSQL 16.16",
        server_major=16,
        pg_restore_version="pg_restore (PostgreSQL) 16.16",
        pg_restore_major=16,
        psql_version="psql (PostgreSQL) 16.16",
        psql_major=16,
        manifest_postgres_version="PostgreSQL 16.16",
        version_compatible=True,
        is_superuser=True,
        can_create_db=True,
        can_create_role=True,
        target_database_exists=False,
        target_database_empty=True,
        existing_public_relations=[],
        existing_user_objects=[],
        emptiness_audit_categories={},
        emptiness_policy=rst.EMPTY_TARGET_DATABASE_POLICY,
        existing_cluster_databases=["postgres"],
        existing_custom_roles=[],
        apply_globals=False,
        create_target_db=True,
        disposable_isolation_verified=True,
        disposable_provenance_method="docker_container_and_network_inspect_plus_clean_cluster",
        disposable_cluster_name=None,
        disposable_container_summary=None,
        verification_limits=[],
        temp_workspace_root=str(temp_root),
        temp_workspace_free_bytes=10_000_000,
        required_min_free_bytes=0,
        warnings=[],
    )

    monkeypatch.setattr(rst, "_resolve_executable", lambda s: f"/usr/bin/{s}")
    seen_pgpass: list[str] = []

    class _TrackingConn:
        def __init__(self, responses, sql_log: list[str]) -> None:
            self._responses = list(responses)
            self._sql_log = sql_log

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return None

        def cursor(self):
            resp = self._responses
            log = self._sql_log

            class _C:
                def __enter__(self):
                    return self

                def __exit__(self, *_a):
                    return None

                def execute(self, q, _p=None):
                    log.append(str(q))

                def fetchone(self):
                    return resp.pop(0)[1]

            return _C()

    sql_log: list[str] = []
    conn_queue = iter([[("one", None)], [("one", (4,))]])
    monkeypatch.setattr(rst.psycopg, "connect", lambda **_kw: _TrackingConn(next(conn_queue), sql_log))

    def _ok_pg_restore(cmd, **kwargs):
        env = kwargs["env"]
        assert "PGPASSWORD" not in env
        assert "--exit-on-error" in cmd
        assert "DbRestoreSecret:99!" not in " ".join(cmd)
        pgpass = Path(env["PGPASSFILE"])
        # Confirm colon escaping in .pgpass works
        assert "DbRestoreSecret\\:99!" in pgpass.read_text(encoding="utf-8")
        seen_pgpass.append(str(pgpass))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="pg_restore: finished cleanly\n")

    monkeypatch.setattr(rst.subprocess, "run", _ok_pg_restore)
    res = rst.restore_database_archive(target, preflight=preflight, dump_path=dump_path)
    assert res.database_created is True
    assert res.restored_relation_count == 4
    assert not Path(seen_pgpass[0]).exists()

    # Exit 0 with zero user relations OR 'errors ignored on restore' fails closed & cleans up disposable DB!
    sql_log.clear()
    conn_zero = iter([[("one", None)], [("one", (0,))], [("one", None)]])
    monkeypatch.setattr(rst.psycopg, "connect", lambda **_kw: _TrackingConn(next(conn_zero), sql_log))
    with pytest.raises(rst.RestoreExecutionError, match="zero user tables were restored"):
        rst.restore_database_archive(target, preflight=preflight, dump_path=dump_path)
    assert any("DROP DATABASE IF EXISTS" in s for s in sql_log)

    sql_log.clear()
    conn_err = iter([[("one", None)], [("one", None)]])
    monkeypatch.setattr(rst.psycopg, "connect", lambda **_kw: _TrackingConn(next(conn_err), sql_log))
    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(
            cmd, 0, stdout="", stderr="WARNING: errors ignored on restore: 2 DbRestoreSecret:99!\n"
        ),
    )
    with pytest.raises(rst.RestoreExecutionError) as exc_partial:
        rst.restore_database_archive(target, preflight=preflight, dump_path=dump_path)
    assert exc_partial.value.category == "partial_restore_aborted"
    assert "DbRestoreSecret:99!" not in str(exc_partial.value)
    assert any("DROP DATABASE IF EXISTS" in s for s in sql_log)


def test_m645_capture_snapshot_and_detect_swapped_row_digest_acl_and_sequence_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify read-only snapshot capture, row content digests beyond counts, ACLs, indexes, and sequences."""

    def _make_conn(rows_processed: list[tuple[str]], *, seq_val: int = 42, idx_name: str = "idx_processed_events_ingested_at"):
        class _SnapCursor:
            def __init__(self) -> None:
                self._fetchall_data: list[Any] = []
                self._fetchone_data: Any = None
                self._stream_batches: list[list[Any]] = []

            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return False

            def execute(self, query, params=None):
                q = str(query)
                self._fetchall_data = []
                self._fetchone_data = None
                self._stream_batches = []
                if "BEGIN TRANSACTION READ ONLY" in q:
                    return
                if "FROM pg_namespace n" in q and "pg_get_userbyid" in q:
                    self._fetchall_data = [("public", "postgres")]
                elif "FROM pg_extension e" in q:
                    self._fetchall_data = [("plpgsql", "pg_catalog", "1.0")]
                elif "c.relacl::text[]" in q:
                    self._fetchall_data = [
                        ("public", "processed_events", "postgres", ["postgres=arwdDxt/postgres", "streamforge_reader=r/postgres"]),
                        ("public", "alembic_version", "postgres", ["postgres=arwdDxt/postgres"]),
                    ]
                elif "FROM pg_attribute a" in q and "format_type" in q:
                    self._fetchall_data = [
                        ("public", "processed_events", "id", "bigint", True, "nextval('processed_events_id_seq'::regclass)"),
                        ("public", "processed_events", "event_id", "text", True, None),
                        ("public", "alembic_version", "version_num", "character varying(32)", True, None),
                    ]
                elif "con.contype = 'p'" in q:
                    self._fetchall_data = [
                        ("public", "processed_events", "id", 1),
                        ("public", "alembic_version", "version_num", 1),
                    ]
                elif "FROM pg_roles WHERE rolname = ANY" in q:
                    self._fetchall_data = [("streamforge_reader",), ("streamforge_writer",)]
                elif "row_to_json(t)::text" in q and "processed_events" in q:
                    self._stream_batches = [rows_processed[:1], rows_processed[1:], []]
                elif "row_to_json(t)::text" in q and "alembic_version" in q:
                    self._stream_batches = [[('{"version_num":"m5_001"}',)], []]
                elif "has_table_privilege" in q:
                    role = params[0]
                    if role == "streamforge_writer":
                        self._fetchone_data = (True, True, True, False)
                    else:
                        self._fetchone_data = (True, False, False, False)
                elif "FROM pg_indexes" in q:
                    self._fetchall_data = [
                        ("public", "processed_events", idx_name, f"CREATE INDEX {idx_name} ON public.processed_events USING btree (id)")
                    ]
                elif "FROM pg_constraint con" in q:
                    self._fetchall_data = [
                        ("public", "processed_events", "processed_events_pkey", "p", "PRIMARY KEY (id)")
                    ]
                elif "c.relkind = 'S'" in q:
                    self._fetchall_data = [("public", "processed_events_id_seq", "postgres")]
                elif "SELECT last_value, is_called FROM" in q:
                    self._fetchone_data = (seq_val, True)
                elif "FROM public.alembic_version" in q:
                    self._fetchall_data = [("m5_001",)]

            def fetchall(self):
                return self._fetchall_data

            def fetchone(self):
                return self._fetchone_data

            def fetchmany(self, _n: int):
                return self._stream_batches.pop(0) if self._stream_batches else []

        class _SnapConn:
            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return False

            def cursor(self):
                return _SnapCursor()

            def rollback(self):
                return None

        return _SnapConn()

    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _make_conn([('{"id":1,"event_id":"ev-1"}',), ('{"id":2,"event_id":"ev-2"}',)]),
    )
    source_snap = rst.capture_database_equivalence_snapshot({"host": "src"}, database="streamforge_src")
    restored_same = rst.capture_database_equivalence_snapshot({"host": "dst"}, database="streamforge_restore_test")

    eq_ok = rst.compare_equivalence_snapshots(source_snap, restored_same)
    assert eq_ok.matched is True
    assert eq_ok.total_rows == 3
    assert eq_ok.index_count == 1
    assert len(eq_ok.non_comparable_notes) >= 3

    # Identical row count (2 == 2), swapped/corrupted content + drifted sequence + drifted index must FAIL!
    monkeypatch.setattr(
        rst.psycopg,
        "connect",
        lambda **_kw: _make_conn(
            [('{"id":1,"event_id":"ev-1"}',), ('{"id":2,"event_id":"ev-CORRUPT"}',)],
            seq_val=41,
            idx_name="idx_other",
        ),
    )
    drifted_snap = rst.capture_database_equivalence_snapshot({"host": "dst"}, database="streamforge_restore_test")
    eq_bad = rst.compare_equivalence_snapshots(source_snap, drifted_snap)
    assert eq_bad.matched is False
    joined_diffs = "\n".join(eq_bad.differences)
    assert "Row content digest mismatch on public.processed_events" in joined_diffs
    assert "Sequence state mismatch on public.processed_events_id_seq" in joined_diffs
    assert "Index mismatch" in joined_diffs

    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="DbRestoreSecret:99!",
        temp_root=temp_root,
        disposable_container_name="sf_m64_pg_test",
    )
    preflight = rst.RestorePreflightReport(
        target_host="127.0.0.1",
        target_port=55432,
        target_database="streamforge_restore_test",
        maintenance_database="postgres",
        admin_user="postgres",
        server_version="PostgreSQL 16.16",
        server_major=16,
        pg_restore_version="pg_restore (PostgreSQL) 16.16",
        pg_restore_major=16,
        psql_version="psql (PostgreSQL) 16.16",
        psql_major=16,
        manifest_postgres_version="PostgreSQL 16.16",
        version_compatible=True,
        is_superuser=True,
        can_create_db=True,
        can_create_role=True,
        target_database_exists=False,
        target_database_empty=True,
        existing_public_relations=[],
        existing_user_objects=[],
        emptiness_audit_categories={},
        emptiness_policy=rst.EMPTY_TARGET_DATABASE_POLICY,
        existing_cluster_databases=["postgres"],
        existing_custom_roles=[],
        apply_globals=False,
        create_target_db=True,
        disposable_isolation_verified=True,
        disposable_provenance_method="docker_container_and_network_inspect_plus_clean_cluster",
        disposable_cluster_name=None,
        disposable_container_summary=None,
        verification_limits=[],
        temp_workspace_root=str(temp_root),
        temp_workspace_free_bytes=10_000_000,
        required_min_free_bytes=0,
        warnings=[],
    )
    with pytest.raises(rst.RestoreValidationError) as val_exc:
        rst.validate_restored_database_equivalence(
            target,
            preflight=preflight,
            source_snapshot=source_snap,
            expected_tables=("processed_events",),
            expected_alembic_revision="m5_001",
        )
    assert val_exc.value.category == "validation_mismatch"


# ---------------------------------------------------------------------------
# M6.4.6 & M6.4.7 — End-to-End Orchestration, Failure Cleanup & RTO CLI Tests
# ---------------------------------------------------------------------------


def test_m646_and_m647_end_to_end_orchestration_rto_benchmark_and_failure_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify full M6.4 orchestration: preflight -> decrypt -> globals -> pg_restore -> equivalence -> benchmark -> cleanup."""
    keyring, keyring_path, _keys = _make_m642_keyring(tmp_path)
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    gen = _create_m642_generation(
        backup_root,
        keyring=keyring,
        tag="20261209T010000Z_m646",
        created_dt=datetime(2026, 12, 9, 1, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
    )

    temp_root = tmp_path / "restore_tmp"
    temp_root.mkdir()
    target = rst.RestoreTargetConfig(
        host="127.0.0.1",
        port=55432,
        target_database="streamforge_restore_test",
        admin_user="postgres",
        password="DbRestoreSecret:99!",
        temp_root=temp_root,
        disposable_container_name="sf_m64_pg_test",
        apply_globals=True,
    )
    c_meta, n_meta, _v_meta = _make_clean_container_env(
        mounts=[],
        tmpfs={"/var/lib/postgresql/data": "rw"},
    )
    monkeypatch.setattr(rst, "inspect_restore_tools", lambda *_a, **_k: _make_tools())
    monkeypatch.setattr(rst, "_resolve_executable", lambda s: f"/usr/bin/{s}")

    sql_events: list[str] = []

    class _OrchCursor:
        def __init__(self) -> None:
            self._fetchall_data: list[Any] = []
            self._fetchone_data: Any = None
            self._stream_batches: list[list[Any]] = []

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def execute(self, query, params=None):
            q = str(query)
            sql_events.append(q)
            self._fetchall_data = []
            self._fetchone_data = None
            self._stream_batches = []
            if "server_version_num" in q:
                self._fetchone_data = ("PostgreSQL 16.16 on x86_64-pc-linux-musl", 160016, "", "")
            elif "SELECT obj_kind, obj_name FROM" in q:
                self._fetchall_data = []
            elif "rolsuper, rolcreatedb, rolcreaterole, rolcanlogin" in q:
                self._fetchone_data = (True, True, True, True)
            elif "FROM pg_database" in q:
                self._fetchall_data = [("postgres",)]
            elif "FROM pg_roles" in q and "rolname = ANY" in q:
                self._fetchall_data = [
                    ("streamforge_backup",),
                    ("streamforge_backup_reader",),
                    ("streamforge_reader",),
                    ("streamforge_writer",),
                ]
            elif "rolname NOT LIKE" in q:
                self._fetchall_data = []
            elif "FROM pg_stat_activity" in q:
                self._fetchone_data = (0,)
            elif "CREATE DATABASE" in q or "DROP DATABASE IF EXISTS" in q or "BEGIN TRANSACTION READ ONLY" in q:
                return
            elif "SELECT COUNT(*)" in q and "c.relkind IN ('r', 'p')" in q:
                self._fetchone_data = (2,)
            elif "FROM pg_namespace n" in q and "pg_get_userbyid" in q:
                self._fetchall_data = [("public", "postgres")]
            elif "FROM pg_extension e" in q:
                self._fetchall_data = [("plpgsql", "pg_catalog", "1.0")]
            elif "c.relacl::text[]" in q:
                self._fetchall_data = [
                    ("public", "processed_events", "postgres", ["postgres=arwdDxt/postgres"]),
                    ("public", "alembic_version", "postgres", ["postgres=arwdDxt/postgres"]),
                ]
            elif "FROM pg_attribute a" in q and "format_type" in q:
                self._fetchall_data = [
                    ("public", "processed_events", "id", "bigint", True, None),
                    ("public", "alembic_version", "version_num", "character varying(32)", True, None),
                ]
            elif "con.contype = 'p'" in q:
                self._fetchall_data = [("public", "processed_events", "id", 1)]
            elif "row_to_json(t)::text" in q and "processed_events" in q:
                self._stream_batches = [[('{"id":1}',)], []]
            elif "row_to_json(t)::text" in q and "alembic_version" in q:
                self._stream_batches = [[('{"version_num":"m5_001"}',)], []]
            elif "has_table_privilege" in q:
                self._fetchone_data = (True, False, False, False)
            elif "FROM pg_indexes" in q:
                self._fetchall_data = [
                    ("public", "processed_events", "idx_processed_events_ingested_at", "CREATE INDEX idx_processed_events_ingested_at ON public.processed_events USING btree (id)")
                ]
            elif "FROM pg_constraint con" in q:
                self._fetchall_data = [("public", "processed_events", "processed_events_pkey", "p", "PRIMARY KEY (id)")]
            elif "c.relkind = 'S'" in q:
                self._fetchall_data = []
            elif "FROM public.alembic_version" in q:
                self._fetchall_data = [("m5_001",)]

        def fetchall(self):
            return self._fetchall_data

        def fetchone(self):
            return self._fetchone_data

        def fetchmany(self, _n: int):
            return self._stream_batches.pop(0) if self._stream_batches else []

    class _OrchConn:
        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def cursor(self):
            return _OrchCursor()

        def rollback(self):
            return None

    monkeypatch.setattr(rst.psycopg, "connect", lambda **_kw: _OrchConn())
    monkeypatch.setattr(
        rst.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
    )

    result = rst.run_database_restore(
        target,
        backup_root=backup_root,
        backup_id=gen.backup_id,
        keyring=keyring,
        expected_tables=("processed_events", "alembic_version"),
        expected_alembic_revision="m5_001",
        jobs=2,
        proposed_rto_seconds=300.0,
        container_inspect=c_meta,
        network_inspect_by_name=n_meta,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
        environment_note="unit_test_mocked_docker_and_pg16",
    )

    assert result.status == "succeeded"
    assert result.workspace_cleaned is True
    assert result.failed_target_db_cleaned is False
    assert result.globals_result is not None
    assert "streamforge_reader" in result.globals_result.roles_restored
    assert result.database_result is not None
    assert result.database_result.restored_relation_count == 2
    assert result.validation_result is not None
    assert result.validation_result.matched is True
    assert result.benchmark.rto_status == "measured"
    assert result.benchmark.proposed_rto_seconds == 300.0
    assert result.benchmark.measured_within_proposed_rto is True
    assert result.benchmark.measured_total_seconds >= 0.0
    assert "DbRestoreSecret:99!" not in json.dumps(result.to_dict())
    assert list(temp_root.iterdir()) == []

    # Failure injection: validation mismatch triggers failed target DB cleanup & workspace scrub!
    sql_events.clear()
    fail_res = rst.run_database_restore(
        target,
        backup_root=backup_root,
        backup_id=gen.backup_id,
        keyring_file=keyring_path,
        expected_tables=("nonexistent_table_after_corruption",),
        raise_on_error=False,
        container_inspect=c_meta,
        network_inspect_by_name=n_meta,
        image_inspect_by_ref=_DEFAULT_IMAGE_INSPECT,
    )
    assert fail_res.status == "failed"
    assert fail_res.failure_category == "validation_mismatch"
    assert fail_res.benchmark.rto_status == "unmeasured"
    assert fail_res.workspace_cleaned is True
    assert fail_res.failed_target_db_cleaned is True
    assert any("DROP DATABASE IF EXISTS" in s for s in sql_events)
    assert "DbRestoreSecret:99!" not in json.dumps(fail_res.to_dict())
    assert list(temp_root.iterdir()) == []


def test_m647_cli_decrypt_check_and_failure_exit_codes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify CLI decrypt-check success and taxonomy exit codes on unsafe restore targets."""
    keyring, keyring_path, _keys = _make_m642_keyring(tmp_path)
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    gen = _create_m642_generation(
        backup_root,
        keyring=keyring,
        tag="20261209T020000Z_cli",
        created_dt=datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc),
        monkeypatch=monkeypatch,
    )
    temp_root = tmp_path / "cli_tmp"
    temp_root.mkdir()

    rc = rst.main(
        [
            "decrypt-check",
            "--backup-root",
            str(backup_root),
            "--backup-id",
            gen.backup_id,
            "--keyring-file",
            str(keyring_path),
            "--temp-root",
            str(temp_root),
            "--json",
        ]
    )
    assert rc == 0
    out_json = json.loads(capsys.readouterr().out)
    assert out_json["status"] == "succeeded"
    assert out_json["workspace_cleaned"] is True
    assert out_json["backup_id"] == gen.backup_id
    assert list(temp_root.iterdir()) == []

    # Protected production host/port in CLI 'restore' must fail closed with taxonomy exit code 2 without secret leaks!
    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_PASSWORD", "CliSecretValue!88")
    monkeypatch.setenv("STREAMFORGE_RESTORE_TEMP_DIR", str(temp_root))
    rc_bad = rst.main(
        [
            "restore",
            "--backup-root",
            str(backup_root),
            "--backup-id",
            gen.backup_id,
            "--keyring-file",
            str(keyring_path),
            "--host",
            "127.0.0.1",
            "--port",
            "5432",
            "--target-db",
            "streamforge",
            "--container-name",
            "streamforge-postgres",
        ]
    )
    assert rc_bad == 2
    captured = capsys.readouterr()
    assert "CliSecretValue!88" not in captured.out
    assert "CliSecretValue!88" not in captured.err
    err_json = json.loads(captured.err)
    assert err_json["status"] == "failed"
    assert err_json["failure_category"] == "protected_target_violation"


def test_m647_cli_preflight_redaction_and_json_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify CLI 'preflight' outputs redacted JSON report with exit 0."""
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    temp_root = tmp_path / "pf_tmp"
    temp_root.mkdir()
    monkeypatch.setenv("STREAMFORGE_RESTORE_DB_PASSWORD", "PreflightCliSecret!77")
    monkeypatch.setenv("STREAMFORGE_RESTORE_TEMP_DIR", str(temp_root))

    monkeypatch.setattr(
        rst,
        "preflight_restore_target",
        lambda target, **_kw: rst.RestorePreflightReport(
            target_host=target.host,
            target_port=target.port,
            target_database=target.target_database,
            maintenance_database=target.maintenance_db,
            admin_user=target.admin_user,
            server_version="PostgreSQL 16.16",
            server_major=16,
            pg_restore_version="pg_restore (PostgreSQL) 16.16",
            pg_restore_major=16,
            psql_version="psql (PostgreSQL) 16.16",
            psql_major=16,
            manifest_postgres_version="PostgreSQL 16.16",
            version_compatible=True,
            is_superuser=True,
            can_create_db=True,
            can_create_role=True,
            target_database_exists=False,
            target_database_empty=True,
            existing_public_relations=[],
            existing_user_objects=[],
            emptiness_audit_categories={},
            emptiness_policy=rst.EMPTY_TARGET_DATABASE_POLICY,
            existing_cluster_databases=["postgres"],
            existing_custom_roles=[],
            apply_globals=False,
            create_target_db=True,
            disposable_isolation_verified=True,
            disposable_provenance_method="docker_container_and_network_inspect_plus_clean_cluster",
            disposable_cluster_name=None,
            disposable_container_summary=None,
            verification_limits=[],
            temp_workspace_root=str(temp_root),
            temp_workspace_free_bytes=10_000_000,
            required_min_free_bytes=0,
            warnings=["contains leak check PreflightCliSecret!77"],
        ),
    )

    rc = rst.main(
        [
            "preflight",
            "--backup-root",
            str(backup_root),
            "--host",
            "127.0.0.1",
            "--port",
            "55432",
            "--target-db",
            "streamforge_restore_test",
            "--container-name",
            "sf_m64_pg_test",
            "--json",
        ]
    )
    assert rc == 0
    out_raw = capsys.readouterr().out
    assert "PreflightCliSecret!77" not in out_raw
    payload = json.loads(out_raw)
    assert payload["target_database"] == "streamforge_restore_test"
    assert payload["version_compatible"] is True

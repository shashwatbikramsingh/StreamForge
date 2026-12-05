"""Unit tests for M6.3.5 automated backup scheduling, templates, status tracking, and failure matrix."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import errno
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from typing import Optional

import psycopg
import pytest

from streamforge.storage import backup_crypto as bc
from streamforge.storage import backup_retention as br
from streamforge.storage import backup_scheduler as bs
from streamforge.storage import backups as bkp

_VALID_TOC_TEXT = """\
;
; Archive created at 2026-12-03 19:20:00 UTC
;     dbname: streamforge
;
214; 1259 16388 SEQUENCE public processed_events_id_seq postgres
215; 1259 16389 TABLE public processed_events postgres
216; 1259 16405 TABLE public rides postgres
217; 1259 16420 SEQUENCE public dead_letter_events_id_seq postgres
218; 1259 16421 TABLE public dead_letter_events postgres
219; 1259 16435 TABLE public pipeline_counters postgres
3374; 0 16389 TABLE DATA public processed_events postgres
3375; 0 16405 TABLE DATA public rides postgres
3376; 0 16421 TABLE DATA public dead_letter_events postgres
3377; 0 16435 TABLE DATA public pipeline_counters postgres
3382; 0 0 SEQUENCE SET public processed_events_id_seq postgres
3383; 0 0 SEQUENCE SET public dead_letter_events_id_seq postgres
"""

_VALID_GLOBALS_BYTES = (
    b"--\n-- PostgreSQL database cluster dump\n--\n"
    b"\\restrict sched_pg16_tok\n"
    b"CREATE ROLE streamforge_reader;\n"
    b"CREATE ROLE streamforge_writer;\n"
    b"GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE;\n"
    b"\\unrestrict sched_pg16_tok\n"
)


def _make_keyring(
    tmp_path: Path, *, current_key_id: str = "k1", key_ids: tuple[str, ...] = ("k1",)
) -> tuple[bkp.BackupKeyring, Path, dict[str, str]]:
    keys_b64 = {kid: base64.b64encode(os.urandom(32)).decode("ascii") for kid in key_ids}
    kdir = tmp_path / "ext_keys"
    kdir.mkdir(parents=True, exist_ok=True)
    kp = kdir / "sched_keyring.json"
    kp.write_text(
        json.dumps({"schema_version": 1, "current_key_id": current_key_id, "keys": keys_b64}, indent=2),
        encoding="utf-8",
    )
    if os.name != "nt":
        os.chmod(kp, 0o600)
    return bkp.BackupKeyring.from_file(kp), kp, keys_b64


def _mock_preflight_ok(src: bkp.BackupSourceConfig, **kwargs) -> bkp.BackupPreflightReport:
    return bkp.BackupPreflightReport(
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
    )


def _patch_pg_stack(
    monkeypatch,
    *,
    pg_dump_rc: int = 0,
    pg_dump_stderr: bytes = b"",
    pg_dumpall_rc: int = 0,
    pg_dumpall_stderr: bytes = b"",
    pg_restore_rc: int = 0,
    pg_restore_stdout: bytes = _VALID_TOC_TEXT.encode("utf-8"),
    pg_restore_stderr: bytes = b"",
    dump_delay_s: float = 0.0,
):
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
        "inspect_pg_restore_tool",
        lambda *a, **k: ("/usr/bin/pg_restore", "pg_restore (PostgreSQL) 16.16", 16),
    )
    monkeypatch.setattr(bkp, "preflight_backup_source", _mock_preflight_ok)

    real_popen = subprocess.Popen

    def _mock_popen(argv, **kwargs):
        exe = Path(argv[0]).name
        if exe not in ("pg_dump", "pg_dumpall", "pg_restore") and "--list" not in argv:
            return real_popen(argv, **kwargs)
        if exe == "pg_restore" or "--list" in argv:
            class _R:
                def __init__(self):
                    self.returncode = pg_restore_rc
                    self.stdin = io.BytesIO()
                    self.stdout = io.BytesIO(pg_restore_stdout)
                    self.stderr = io.BytesIO(pg_restore_stderr)

                def poll(self):
                    return self.returncode

                def wait(self, timeout=None):
                    return self.returncode

                def terminate(self):
                    pass

                def kill(self):
                    pass

            return _R()

        is_glob = "--globals-only" in argv

        class _Dump:
            def __init__(self):
                self._terminated = False
                self._rc = pg_dumpall_rc if is_glob else pg_dump_rc
                self.stderr = io.BytesIO(pg_dumpall_stderr if is_glob else pg_dump_stderr)
                payload = _VALID_GLOBALS_BYTES if is_glob else (b"PGDMP_SYNTH_" + os.urandom(2048))
                if not is_glob and dump_delay_s > 0:
                    r_fd, w_fd = os.pipe()
                    self.stdout = os.fdopen(r_fd, "rb")
                    self._w = os.fdopen(w_fd, "wb")

                    def _slow_writer():
                        deadline = time.monotonic() + dump_delay_s
                        while time.monotonic() < deadline and not self._terminated:
                            time.sleep(0.05)
                        try:
                            if not self._terminated:
                                self._w.write(payload)
                            self._w.close()
                        except OSError:
                            pass

                    self._t = threading.Thread(target=_slow_writer, daemon=True)
                    self._t.start()
                else:
                    self.stdout = io.BytesIO(payload)
                    self._w = None

            def poll(self):
                if self._terminated:
                    return -15
                if self._w is not None and not self._w.closed:
                    return None
                return self._rc

            def wait(self, timeout=None):
                if hasattr(self, "_t"):
                    self._t.join(timeout=timeout or 5)
                return -15 if self._terminated else self._rc

            def terminate(self):
                self._terminated = True
                if self._w is not None:
                    try:
                        self._w.close()
                    except OSError:
                        pass

            def kill(self):
                self.terminate()

        return _Dump()

    monkeypatch.setattr(subprocess, "Popen", _mock_popen)


def test_schedule_config_templates_and_render_cli(capsys, tmp_path: Path):
    # Invalid configs rejected cleanly
    with pytest.raises(bs.BackupScheduleConfigError, match="UTC"):
        bs.BackupScheduleConfig(timezone_mode="America/New_York").validate()
    with pytest.raises(bs.BackupScheduleConfigError, match="utc_hour"):
        bs.BackupScheduleConfig(utc_hour=25).validate()
    with pytest.raises(bs.BackupScheduleConfigError, match="retain_count"):
        bs.BackupScheduleConfig(retain_count=0).validate()
    with pytest.raises(bs.BackupScheduleConfigError, match="timeout_seconds"):
        bs.BackupScheduleConfig(timeout_seconds=0).validate()
    with pytest.raises(bs.BackupScheduleConfigError, match="windows_logon_type"):
        bs.BackupScheduleConfig(windows_logon_type="InvalidMode").validate()
    with pytest.raises(bs.BackupScheduleConfigError, match="windows_user_id"):
        bs.render_windows_task_xml(bs.BackupScheduleConfig(windows_user_id=None))
    with pytest.raises(bs.BackupScheduleConfigError, match="absolute path"):
        bs.render_windows_task_xml(
            bs.BackupScheduleConfig(
                windows_user_id="CORP\\sf_backup",
                wrapper_script_path=Path("scripts/scheduled_backup.ps1"),
            )
        )
    with pytest.raises(bs.BackupScheduleConfigError, match="historical"):
        bs.render_windows_task_xml(
            bs.BackupScheduleConfig(
                windows_user_id="CORP\\sf_backup",
                start_boundary_utc="2026-01-01T02:00:00Z",
            )
        )

    # Valid UTC daily + weekly + interval templates (disabled by default; zero embedded secrets)
    secret_pw = "SuperSecretSchedulePw!999"
    ref_now = datetime(2026, 12, 3, 19, 35, 0, tzinfo=timezone.utc)
    cfg_daily = bs.BackupScheduleConfig(
        job_id="sf-daily-test",
        cadence="daily",
        utc_hour=3,
        utc_minute=15,
        backup_dir=tmp_path / "backups",
        status_file=tmp_path / "status" / "backup_status.json",
        retain_count=7,
        timeout_seconds=900,
        execution_mode="container",
        docker_env_file=Path("/etc/streamforge/backup.env"),
        docker_keyring_host_path=Path("/etc/streamforge/backup-keyring.json"),
        windows_user_id="WORKSTATION\\StreamForgeOp",
        windows_logon_type="InteractiveToken",
    )
    xml_daily = bs.render_windows_task_xml(cfg_daily, now_utc=ref_now)
    win_meta = bs.validate_windows_task_xml(xml_daily, forbidden_secrets=(secret_pw,), now_utc=ref_now)
    assert win_meta["principal_user_id"] == "WORKSTATION\\StreamForgeOp"
    assert win_meta["logon_type"] == "InteractiveToken"
    assert win_meta["run_level"] == "LeastPrivilege"
    assert win_meta["start_boundary_utc"] == "2026-12-04T03:15:00Z"
    assert win_meta["multiple_instances_policy"] == "IgnoreNew"
    assert win_meta["start_when_available"] is True
    assert win_meta["execution_time_limit"] == "PT900S"
    assert win_meta["enabled"] is False
    assert Path(win_meta["working_directory"]).is_absolute()
    assert Path(win_meta["script_path"]).is_absolute()
    assert secret_pw not in xml_daily

    # Validate Password unattended logon mode (still zero passwords in XML) and S4U explicit option
    cfg_pw_mode = bs.BackupScheduleConfig(
        windows_user_id="CORP\\svc_sf_backup",
        windows_logon_type="Password",
        start_boundary_utc="2027-01-01T02:00:00Z",
    )
    xml_pw = bs.render_windows_task_xml(cfg_pw_mode, now_utc=ref_now)
    meta_pw = bs.validate_windows_task_xml(xml_pw, now_utc=ref_now)
    assert meta_pw["logon_type"] == "Password"
    assert meta_pw["start_boundary_utc"] == "2027-01-01T02:00:00Z"

    # Validate Windows paths with spaces and '&' XML escaping + quoting
    spaced_dir = Path("C:\\Stream Forge\\Ops & Backup")
    spaced_script = spaced_dir / "scripts" / "scheduled_backup.ps1"
    cfg_spaces = bs.BackupScheduleConfig(
        backup_dir=spaced_dir / "data dir",
        status_file=spaced_dir / "status dir" / "backup_status.json",
        windows_user_id="CORP\\Ops User",
        windows_logon_type="InteractiveToken",
        wrapper_script_path=spaced_script,
        windows_working_dir=spaced_dir,
    )
    xml_spaces = bs.render_windows_task_xml(cfg_spaces, now_utc=ref_now)
    meta_spaces = bs.validate_windows_task_xml(xml_spaces, now_utc=ref_now)
    assert meta_spaces["working_directory"] == str(spaced_dir)
    assert meta_spaces["script_path"] == str(spaced_script)
    assert f'-File "{spaced_script}"' in meta_spaces["arguments"]
    assert f'-BackupHostDir "{spaced_dir / "data dir"}"' in meta_spaces["arguments"]

    # Reject past StartBoundary when validating XML directly
    with pytest.raises(bs.BackupScheduleConfigError, match="not in the future"):
        bs.validate_windows_task_xml(
            xml_daily.replace("2026-12-04T03:15:00Z", "2026-01-01T02:00:00Z"),
            now_utc=ref_now,
        )

    svc_daily = bs.render_systemd_service(cfg_daily)
    tmr_daily = bs.render_systemd_timer(cfg_daily)
    sysd_meta = bs.validate_systemd_units(svc_daily, tmr_daily, forbidden_secrets=(secret_pw,))
    assert sysd_meta["service_type"] == "oneshot"
    assert sysd_meta["on_calendar"] == "*-*-* 03:15:00 UTC"
    assert sysd_meta["persistent"] is True

    # Validate interval & weekly UTC next-boundary calculation and systemd calendar rendering
    cfg_interval = bs.BackupScheduleConfig(
        cadence="interval", utc_minute=30, interval_hours=6, windows_user_id="CORP\\sf_bkp"
    )
    xml_interval = bs.render_windows_task_xml(cfg_interval, now_utc=ref_now)
    assert "PT6H" in xml_interval
    assert bs.resolve_windows_start_boundary(cfg_interval, now_utc=ref_now) == "2026-12-04T00:30:00Z"
    assert "*-*-* 00/6:30:00 UTC" in bs.render_systemd_timer(cfg_interval)
    cfg_weekly = bs.BackupScheduleConfig(
        cadence="weekly", day_of_week="Sun", utc_hour=4, utc_minute=0, windows_user_id="CORP\\sf_bkp"
    )
    xml_weekly = bs.render_windows_task_xml(cfg_weekly, now_utc=ref_now)
    assert "<Sunday />" in xml_weekly
    assert bs.resolve_windows_start_boundary(cfg_weekly, now_utc=ref_now) == "2026-12-06T04:00:00Z"
    assert "Sun *-*-* 04:00:00 UTC" in bs.render_systemd_timer(cfg_weekly)

    # Validate checked-in repository systemd templates
    repo_root = Path(__file__).resolve().parents[3]
    repo_svc = (repo_root / "deploy" / "systemd" / "streamforge-backup.service").read_text(encoding="utf-8")
    repo_tmr = (repo_root / "deploy" / "systemd" / "streamforge-backup.timer").read_text(encoding="utf-8")
    repo_meta = bs.validate_systemd_units(repo_svc, repo_tmr)
    assert repo_meta["service_type"] == "oneshot"
    assert repo_meta["on_calendar"] == "*-*-* 02:00:00 UTC"

    # Reject secret leakage and missing file-based DB secret directives in rendered validators
    with pytest.raises(bkp.BackupSafetyError, match="forbidden secret"):
        bs.validate_windows_task_xml(xml_daily + secret_pw, forbidden_secrets=(secret_pw,), now_utc=ref_now)
    with pytest.raises(bkp.BackupSafetyError, match="forbidden credential"):
        bs.validate_systemd_units(svc_daily + "\nPGPASSWORD=abc\n", tmr_daily)
    with pytest.raises(bs.BackupScheduleConfigError, match="STREAMFORGE_BACKUP_DB_PASSWORD_FILE"):
        bs.validate_systemd_units(
            svc_daily.replace("STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password", "OTHER=1"),
            tmr_daily,
        )
    with pytest.raises(bs.BackupScheduleConfigError, match="cap-drop=ALL"):
        bs.validate_systemd_units(
            svc_daily.replace("--cap-drop=ALL ", ""),
            tmr_daily,
        )

    # scheduled-run strictly forbids --allow-superuser override (exit 2)
    assert (
        bkp.main(
            [
                "--allow-superuser",
                "--backup-dir",
                str(tmp_path / "backups"),
                "scheduled-run",
                "--status-file",
                str(tmp_path / "status" / "backup_status.json"),
            ]
        )
        == 2
    )
    capsys.readouterr()

    # render-schedule CLI writes validated artifacts cleanly to --out-dir
    out_dir = tmp_path / "rendered"
    rc = bkp.main(
        [
            "--backup-dir",
            str(tmp_path / "backups"),
            "render-schedule",
            "--target",
            "all",
            "--out-dir",
            str(out_dir),
            "--utc-hour",
            "5",
            "--utc-minute",
            "45",
            "--retain-count",
            "5",
            "--windows-user-id",
            "CORP\\sf_backup",
            "--windows-logon-type",
            "InteractiveToken",
            "--db-password-file",
            "C:\\etc\\streamforge\\backup_db_password",
        ]
    )
    assert rc == 0
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out["enabled"] is False
    assert cli_out["windows_validation"]["principal_user_id"] == "CORP\\sf_backup"
    assert cli_out["windows_validation"]["logon_type"] == "InteractiveToken"
    assert '-DbPasswordHostFile "C:\\etc\\streamforge\\backup_db_password"' in cli_out["windows_validation"]["arguments"]
    assert (out_dir / "streamforge-backup-daily.task.xml").read_text(encoding="utf-16")
    assert (out_dir / "streamforge-backup.service").is_file()
    assert (out_dir / "streamforge-backup.timer").is_file()


def test_scheduled_run_success_verification_retention_and_status_isolation(monkeypatch, capsys, tmp_path: Path):
    kr, kr_path, keys_b64 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    status_file = tmp_path / "isolated_status" / "backup_status.json"
    log_file = tmp_path / "isolated_logs" / "backup_ops.log"

    # Seed two older generations so retain_count=2 proves verified pruning occurs after new generation
    base_dt = datetime(2026, 12, 3, 1, 0, 0, tzinfo=timezone.utc)
    counter = {"idx": 0}
    tags = ["old1aaaa", "old2bbbb", "new3cccc"]

    def _gen_id(_d=None):
        idx = counter["idx"]
        counter["idx"] += 1
        dt = base_dt + timedelta(hours=idx)
        return f"{dt.strftime('%Y%m%dT%H%M%SZ')}_{tags[idx]}"

    _patch_pg_stack(monkeypatch)
    monkeypatch.setattr(bkp, "generate_backup_id", _gen_id)

    secret_pw = "ScheduledSecretPw!123"
    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password=secret_pw,
    )

    for _ in range(2):
        cfg_seed = bs.BackupScheduleConfig(
            job_id="sf-seed",
            backup_dir=bkp_root,
            status_file=status_file,
            keyring_file=kr_path,
            log_file=log_file,
        )
        bs.run_scheduled_backup(src, cfg_seed, trigger_source="manual")

    # Reject status/log path inside backup_root or repository
    with pytest.raises(bkp.BackupSafetyError, match="backup artifact directory"):
        bs.validate_status_file_path(bkp_root / "backup_status.json", backup_root=bkp_root)
    repo_root = Path(__file__).resolve().parents[3]
    with pytest.raises(bkp.BackupSafetyError, match="Git repository"):
        bs.validate_status_file_path(repo_root / "backup_status.json")

    # 3rd run triggers independent verification AND retain_count=2 pruning under single lock
    cfg_main = bs.BackupScheduleConfig(
        job_id="sf-daily",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        retain_count=2,
        timeout_seconds=60,
    )
    res = bs.run_scheduled_backup(src, cfg_main, trigger_source="systemd_timer")
    assert res.status.execution_status == "succeeded"
    assert res.status.exit_code == 0
    assert res.status.restore_tested is False
    assert res.status.verification_status == "cryptographically_verified"
    assert res.status.retention_enabled is True
    assert res.status.retention_count == 2
    assert res.status.retention_status == "completed"
    assert res.status.last_successful_backup_id == res.backup.backup_id
    assert res.status.last_verified_backup_id == res.backup.backup_id
    assert res.status.consecutive_failures == 0
    assert res.retention is not None
    assert len(res.retention["expired_backup_ids"]) == 1
    assert not (bkp_root / res.retention["expired_backup_ids"][0]).exists()
    assert (bkp_root / res.backup.backup_id).is_dir()

    # backup_status.json & logs contain zero secrets and zero leftover temp files
    status_raw = status_file.read_text(encoding="utf-8")
    assert secret_pw not in status_raw
    assert keys_b64["k1"] not in status_raw
    assert list(status_file.parent.glob("*.tmp.*")) == []

    log_raw = log_file.read_text(encoding="utf-8")
    assert "scheduled_backup_started" in log_raw
    assert "scheduled_backup_succeeded" in log_raw
    assert secret_pw not in log_raw
    assert keys_b64["k1"] not in log_raw

    # verify --all succeeds cleanly because backup_status.json is isolated outside backup_root
    ver_after = bkp.verify_backup_generations(bkp_root, keyring=kr, verify_all=True)
    assert ver_after.failed_count == 0
    assert ver_after.passed_count == 2


def test_scheduled_run_failure_matrix_redaction_and_preservation(monkeypatch, capsys, tmp_path: Path):
    kr, kr_path, keys_b64 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    status_file = tmp_path / "isolated_status" / "backup_status.json"
    log_file = tmp_path / "isolated_logs" / "failures.log"
    secret_pw = "FailureMatrixSecret!888"

    real_preflight_fn = bkp.preflight_backup_source
    _patch_pg_stack(monkeypatch)
    ids = iter(
        [
            "20261203T100000Z_seed0001",
            "20261203T110000Z_fail0002",
            "20261203T120000Z_fail0003",
            "20261203T130000Z_fail0004",
            "20261203T140000Z_fail0005",
            "20261203T150000Z_fail0006",
            "20261203T160000Z_fail0007",
            "20261203T170000Z_fail0008",
        ]
    )
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: next(ids))

    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password=secret_pw,
    )
    cfg = bs.BackupScheduleConfig(
        job_id="sf-matrix",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        retain_count=1,
        timeout_seconds=30,
    )

    # Seed one valid verified baseline generation
    seed_res = bs.run_scheduled_backup(src, cfg, trigger_source="manual")
    baseline_id = seed_res.backup.backup_id
    baseline_success_at = seed_res.status.last_success_at_utc

    def _run_expect_fail(monkey_setup, *, expected_cat: str, expected_exit: int, custom_cfg=cfg):
        monkey_setup()
        env_patch = {
            "STREAMFORGE_BACKUP_DB_HOST": "localhost",
            "STREAMFORGE_BACKUP_DB_PORT": "5432",
            "STREAMFORGE_BACKUP_DB_NAME": "streamforge",
            "STREAMFORGE_BACKUP_DB_USER": "streamforge_backup",
            "STREAMFORGE_BACKUP_DB_PASSWORD": secret_pw,
        }
        old_env = {k: os.environ.get(k) for k in env_patch}
        os.environ.update(env_patch)
        try:
            argv = [
                "--backup-dir",
                str(custom_cfg.backup_dir),
                *(["--keyring-file", str(custom_cfg.keyring_file)] if custom_cfg.keyring_file else []),
                "scheduled-run",
                "--job-id",
                custom_cfg.job_id,
                "--status-file",
                str(custom_cfg.status_file),
                "--log-file",
                str(custom_cfg.log_file),
                *(["--retain-count", str(custom_cfg.retain_count)] if custom_cfg.retain_count else []),
                "--timeout-seconds",
                str(custom_cfg.timeout_seconds),
                "--min-free-bytes",
                str(custom_cfg.min_free_bytes),
            ]
            rc = bkp.main(argv)
        finally:
            for k, v in old_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

        capsys.readouterr()
        assert rc == expected_exit
        st = bs.read_backup_status(status_file)
        assert st is not None
        assert st["failure_category"] == expected_cat
        assert st["execution_status"] in ("failed", "timed_out", "interrupted")
        assert st["last_successful_backup_id"] == baseline_id
        assert st["last_success_at_utc"] == baseline_success_at
        assert st["last_failure_at_utc"] is not None
        assert st["restore_tested"] is False
        assert secret_pw not in (st["redacted_error_summary"] or "")
        assert keys_b64["k1"] not in (st["redacted_error_summary"] or "")
        # Baseline verified generation must ALWAYS remain intact after any failure
        assert (bkp_root / baseline_id).is_dir()
        return st

    # 1. PostgreSQL unavailable (real preflight catches psycopg.OperationalError + redacts password)
    _run_expect_fail(
        lambda: (
            monkeypatch.setattr(
                psycopg,
                "connect",
                lambda **kw: (_ for _ in ()).throw(
                    psycopg.OperationalError(
                        f"connection to server at localhost:5432 failed PGPASSWORD={secret_pw}"
                    )
                ),
            ),
            monkeypatch.setattr(bkp, "preflight_backup_source", real_preflight_fn),
        ),
        expected_cat="database_unavailable",
        expected_exit=1,
    )

    # Restore mock preflight helper cleanly then test real preflight auth failure formatting
    _patch_pg_stack(monkeypatch)
    _run_expect_fail(
        lambda: monkeypatch.setattr(
            bkp,
            "preflight_backup_source",
            lambda *a, **k: (_ for _ in ()).throw(
                bkp.BackupPrivilegeError(
                    f"password authentication failed for user postgresql://streamforge_backup:{secret_pw}@localhost/streamforge"
                )
            ),
        ),
        expected_cat="authentication_failed",
        expected_exit=1,
    )

    # 3. Missing keyring file
    _patch_pg_stack(monkeypatch)
    missing_kr_cfg = bs.BackupScheduleConfig(
        job_id="sf-matrix",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=tmp_path / "ext_keys" / "does_not_exist.json",
        log_file=log_file,
        retain_count=1,
    )
    _run_expect_fail(
        lambda: None,
        expected_cat="missing_or_invalid_key",
        expected_exit=1,
        custom_cfg=missing_kr_cfg,
    )

    # 4. Missing active encryption key inside valid keyring JSON
    bad_kr_path = tmp_path / "ext_keys" / "bad_keyring.json"
    bad_kr_path.write_text(
        json.dumps({"schema_version": 1, "current_key_id": "k_missing", "keys": {}}),
        encoding="utf-8",
    )
    empty_kr_cfg = bs.BackupScheduleConfig(
        job_id="sf-matrix",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=bad_kr_path,
        log_file=log_file,
    )
    _run_expect_fail(
        lambda: None,
        expected_cat="missing_or_invalid_key",
        expected_exit=1,
        custom_cfg=empty_kr_cfg,
    )

    # 5. Invalid destination (Git repository path rejected)
    repo_root = Path(__file__).resolve().parents[3]
    bad_dest_cfg = bs.BackupScheduleConfig(
        job_id="sf-matrix",
        backup_dir=repo_root / "forbidden_bkp_dir",
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
    )
    _run_expect_fail(
        lambda: None,
        expected_cat="destination_error",
        expected_exit=2,
        custom_cfg=bad_dest_cfg,
    )

    # 6. Insufficient disk space (threshold check & ENOSPC simulation)
    space_cfg = bs.BackupScheduleConfig(
        job_id="sf-matrix",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        min_free_bytes=10**18,
    )
    _run_expect_fail(
        lambda: None,
        expected_cat="insufficient_disk_space",
        expected_exit=1,
        custom_cfg=space_cfg,
    )
    _run_expect_fail(
        lambda: monkeypatch.setattr(
            bkp,
            "encrypt_stream_to_file",
            lambda *a, **k: (_ for _ in ()).throw(OSError(errno.ENOSPC, "No space left on device")),
        ),
        expected_cat="insufficient_disk_space",
        expected_exit=1,
    )

    # Restore real encrypt_stream_to_file
    monkeypatch.setattr(bkp, "encrypt_stream_to_file", bc.encrypt_stream_to_file)

    # 7. Failed pg_dump & 8. Failed pg_dumpall (with secret leak simulation in stderr)
    _run_expect_fail(
        lambda: _patch_pg_stack(
            monkeypatch, pg_dump_rc=2, pg_dump_stderr=f"pg_dump: error PGPASSWORD={secret_pw}".encode()
        ),
        expected_cat="pg_dump_failed",
        expected_exit=1,
    )
    _run_expect_fail(
        lambda: _patch_pg_stack(
            monkeypatch,
            pg_dumpall_rc=2,
            pg_dumpall_stderr=f"pg_dumpall: error postgresql://u:{secret_pw}@h/db".encode(),
        ),
        expected_cat="pg_dumpall_failed",
        expected_exit=1,
    )

    # 9. Encryption failure
    _patch_pg_stack(monkeypatch)
    _run_expect_fail(
        lambda: monkeypatch.setattr(
            bkp,
            "encrypt_stream_to_file",
            lambda *a, **k: (_ for _ in ()).throw(bkp.BackupCryptoError(f"cipher failure key={keys_b64['k1']}")),
        ),
        expected_cat="encryption_failed",
        expected_exit=1,
    )
    monkeypatch.setattr(bkp, "encrypt_stream_to_file", bc.encrypt_stream_to_file)

    # 10. Independent verification failure (pg_restore --list fails): MUST skip retention and preserve baseline!
    st_ver = _run_expect_fail(
        lambda: _patch_pg_stack(monkeypatch, pg_restore_rc=1, pg_restore_stderr=b"pg_restore: invalid archive"),
        expected_cat="verification_failed",
        expected_exit=1,
    )
    assert st_ver["verification_status"] == "verification_failed"
    assert st_ver["retention_status"] == "skipped_on_failure"

    # 11. Retention failure (verification succeeds, then prune fails)
    _patch_pg_stack(monkeypatch)
    st_ret = _run_expect_fail(
        lambda: monkeypatch.setattr(
            bkp,
            "prune_generations_locked",
            lambda *a, **k: (_ for _ in ()).throw(bkp.BackupRetentionError("simulated prune permission error")),
        ),
        expected_cat="retention_failed",
        expected_exit=1,
    )
    assert st_ret["verification_status"] == "cryptographically_verified"
    assert st_ret["retention_status"] == "failed"

    # Verify structured operational log recorded every failure cleanly with zero exposed secrets
    full_log = log_file.read_text(encoding="utf-8")
    assert secret_pw not in full_log
    assert keys_b64["k1"] not in full_log


def test_timeout_interruption_lock_contention_and_powershell_wrapper(monkeypatch, tmp_path: Path):
    kr, kr_path, _keys = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    status_file = tmp_path / "isolated_status" / "backup_status.json"
    log_file = tmp_path / "isolated_logs" / "ops.log"
    src = bkp.BackupSourceConfig(
        host="localhost", port=5432, database="streamforge", user="streamforge_backup", password="TimeoutPw!111"
    )

    # 1. Execution timeout kills active pg_dump subprocess cleanly, cleans staging, releases lock, sets status=timed_out (124)
    _patch_pg_stack(monkeypatch, dump_delay_s=5.0)
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: "20261203T180000Z_time0001")
    cfg_timeout = bs.BackupScheduleConfig(
        job_id="sf-timeout",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        timeout_seconds=1,
    )
    with pytest.raises(bs.BackupTimeoutError):
        bs.run_scheduled_backup(src, cfg_timeout, trigger_source="task_scheduler")

    st_tmo = bs.read_backup_status(status_file)
    assert st_tmo is not None
    assert st_tmo["execution_status"] == "timed_out"
    assert st_tmo["failure_category"] == "execution_timeout"
    assert st_tmo["exit_code"] == 124
    assert list((bkp_root / ".staging").iterdir()) == []

    # Subsequent fast run immediately acquires released lock & succeeds cleanly!
    _patch_pg_stack(monkeypatch, dump_delay_s=0.0)
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: "20261203T180500Z_good0002")
    cfg_fast = bs.BackupScheduleConfig(
        job_id="sf-timeout",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        timeout_seconds=30,
    )
    ok_res = bs.run_scheduled_backup(src, cfg_fast, trigger_source="task_scheduler")
    assert ok_res.status.execution_status == "succeeded"
    assert ok_res.status.last_successful_backup_id == "20261203T180500Z_good0002"

    # 2. Process interruption cleans staging, releases lock, records process_interrupted (130), preserves last_successful_backup_id
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: "20261203T181000Z_intr0003")
    with pytest.raises(KeyboardInterrupt):
        bs.run_scheduled_backup(
            src,
            cfg_fast,
            trigger_source="systemd_timer",
            _pre_promote_hook=lambda _s: (_ for _ in ()).throw(KeyboardInterrupt("ctrl-c")),
        )
    st_int = bs.read_backup_status(status_file)
    assert st_int is not None
    assert st_int["execution_status"] == "interrupted"
    assert st_int["failure_category"] == "process_interrupted"
    assert st_int["exit_code"] == 130
    assert st_int["last_successful_backup_id"] == "20261203T180500Z_good0002"
    assert list((bkp_root / ".staging").iterdir()) == []

    # 3. Multiprocess lock contention: scheduled vs exclusive holder, manual backup vs scheduled, prune vs scheduled, shared verify vs scheduled
    repo_src = str(Path(__file__).resolve().parents[3] / "src")
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_src
    env["STREAMFORGE_BACKUP_DB_PASSWORD"] = "TimeoutPw!111"

    holder_script = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from streamforge.storage.backup_retention import exclusive_backup_lock",
            "root = Path(sys.argv[1])",
            "with exclusive_backup_lock(root, operation='ext-holder', create_if_missing=True):",
            "    print('LOCKED_EX', flush=True)",
            "    sys.stdin.read()",
        ]
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", holder_script, str(bkp_root.resolve())],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "LOCKED_EX"
        cli_contend = subprocess.run(
            [
                sys.executable,
                "-m",
                "streamforge.storage.backups",
                "--backup-dir",
                str(bkp_root),
                "--keyring-file",
                str(kr_path),
                "scheduled-run",
                "--job-id",
                "sf-contend",
                "--status-file",
                str(status_file),
            ],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        assert cli_contend.returncode == 2
        assert "lock_contention" in cli_contend.stderr
        st_lock = bs.read_backup_status(status_file)
        assert st_lock is not None
        assert st_lock["execution_status"] == "lock_contention"
        assert st_lock["failure_category"] == "lock_contention"
        assert st_lock["exit_code"] == 2
        assert st_lock["last_successful_backup_id"] == "20261203T180500Z_good0002"
    finally:
        if holder.stdin is not None:
            holder.stdin.close()
        holder.wait(timeout=5)

    # Also test lock contention from inside scheduled-run holder against concurrent manual backup, prune, and second scheduled-run
    entered_evt = threading.Event()
    release_evt = threading.Event()

    def _hold_in_hook(_staging: Path) -> None:
        entered_evt.set()
        # Deterministic synchronization: keep the holder lock active until the test's
        # `finally:` calls `release_evt.set()` after all competing checks finish.
        release_evt.wait()

    cfg_hold = bs.BackupScheduleConfig(
        job_id="sf-timeout",
        backup_dir=bkp_root,
        status_file=status_file,
        keyring_file=kr_path,
        log_file=log_file,
        timeout_seconds=180,
    )
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: "20261203T181500Z_hold0004")
    worker_exc: list[BaseException] = []

    def _run_holder_sched():
        try:
            bs.run_scheduled_backup(src, cfg_hold, _pre_promote_hook=_hold_in_hook)
        except BaseException as exc:
            worker_exc.append(exc)

    # Provide lightweight fake pg_dump / pg_dumpall shims for child `backup` CLI contention check on Windows host
    shim_dir = tmp_path / "pg_shims"
    shim_dir.mkdir(exist_ok=True)
    if os.name == "nt":
        dump_shim = shim_dir / "pg_dump.cmd"
        dumpall_shim = shim_dir / "pg_dumpall.cmd"
        dump_shim.write_text("@echo pg_dump (PostgreSQL) 16.16\r\n", encoding="ascii")
        dumpall_shim.write_text("@echo pg_dumpall (PostgreSQL) 16.16\r\n", encoding="ascii")
    else:
        dump_shim = shim_dir / "pg_dump"
        dumpall_shim = shim_dir / "pg_dumpall"
        dump_shim.write_text("#!/bin/sh\necho 'pg_dump (PostgreSQL) 16.16'\n", encoding="ascii")
        dumpall_shim.write_text("#!/bin/sh\necho 'pg_dumpall (PostgreSQL) 16.16'\n", encoding="ascii")
        os.chmod(dump_shim, 0o755)
        os.chmod(dumpall_shim, 0o755)
    env["PG_DUMP_BIN"] = str(dump_shim)
    env["PG_DUMPALL_BIN"] = str(dumpall_shim)

    t_hold = threading.Thread(target=_run_holder_sched, daemon=True)
    t_hold.start()
    c1_proc = None
    c2_proc = None
    c3_proc = None
    try:
        assert entered_evt.wait(timeout=10)
        # Launch competing subprocesses concurrently so all collide with active holder synchronously
        c1_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "streamforge.storage.backups",
                "--backup-dir",
                str(bkp_root),
                "--keyring-file",
                str(kr_path),
                "scheduled-run",
                "--status-file",
                str(status_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        c2_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "streamforge.storage.backups",
                "--backup-dir",
                str(bkp_root),
                "--keyring-file",
                str(kr_path),
                "backup",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        c3_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "streamforge.storage.backups",
                "--backup-dir",
                str(bkp_root),
                "--keyring-file",
                str(kr_path),
                "prune",
                "--retain-count",
                "1",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        _c1_out, _c1_err = c1_proc.communicate(timeout=30)
        _c2_out, _c2_err = c2_proc.communicate(timeout=30)
        _c3_out, _c3_err = c3_proc.communicate(timeout=30)
        assert c1_proc.returncode == 2
        assert c2_proc.returncode != 0
        assert c3_proc.returncode == 2
        # In-process concurrent manual backup, prune, and read-only verify all hit BackupLockError
        with pytest.raises(bkp.BackupLockError):
            bkp.run_logical_backup(src, bkp_root, keyring=kr)
        with pytest.raises(bkp.BackupLockError):
            bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1)
        with pytest.raises(bkp.BackupLockError):
            bkp.verify_backup_generations(bkp_root, keyring=kr, verify_all=True)
    finally:
        for proc in (c1_proc, c2_proc, c3_proc):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
        release_evt.set()
        t_hold.join(timeout=10)
    assert worker_exc == []

    # 4. Windows PowerShell wrapper tests (real powershell.exe):
    # (a) Rejects raw secret inside -EnvFile BEFORE invoking Docker;
    # (b) Docker unavailable -> atomic status + exit 3
    ps_exe = shutil.which("powershell.exe") or shutil.which("powershell")
    if ps_exe is not None:
        wrapper = Path(__file__).resolve().parents[3] / "scripts" / "scheduled_backup.ps1"
        ps_status = tmp_path / "ps_status" / "backup_status.json"
        ps_pw_file = tmp_path / "ext_keys" / "db_pw"
        ps_pw_file.write_text("DummyPw!", encoding="utf-8")
        bad_env_file = tmp_path / "ext_keys" / "bad_backup.env"
        bad_env_file.write_text("STREAMFORGE_BACKUP_DB_PASSWORD=LeakedInEnv\n", encoding="utf-8")
        bad_env_proc = subprocess.run(
            [
                ps_exe,
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(wrapper),
                "-Mode",
                "Container",
                "-JobId",
                "sf-ps-bad-env",
                "-BackupHostDir",
                str(bkp_root),
                "-StatusHostDir",
                str(ps_status.parent),
                "-DbPasswordHostFile",
                str(ps_pw_file),
                "-KeyringHostFile",
                str(kr_path),
                "-EnvFile",
                str(bad_env_file),
                "-DockerBin",
                "streamforge_nonexistent_docker_bin_for_test",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad_env_proc.returncode == 2
        assert "configuration_error" in bad_env_proc.stderr
        assert "forbidden raw secret key" in bad_env_proc.stderr

        ps_proc = subprocess.run(
            [
                ps_exe,
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(wrapper),
                "-Mode",
                "Container",
                "-JobId",
                "sf-ps-docker-down",
                "-BackupHostDir",
                str(bkp_root),
                "-StatusHostDir",
                str(ps_status.parent),
                "-DbPasswordHostFile",
                str(ps_pw_file),
                "-KeyringHostFile",
                str(kr_path),
                "-DockerBin",
                "streamforge_nonexistent_docker_bin_for_test",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert ps_proc.returncode == 3
        assert "docker_unavailable" in ps_proc.stderr
        ps_st = json.loads(ps_status.read_text(encoding="utf-8"))
        assert ps_st["failure_category"] == "docker_unavailable"
        assert ps_st["execution_status"] == "failed"
        assert ps_st["exit_code"] == 3
        assert ps_st["restore_tested"] is False

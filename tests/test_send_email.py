"""发信容错：超时、重试，以及「失败必须能被调用方看见」。

`send_email` 是 watcher_stochrsi / stock_monitor_service / astock 三类服务的共用出口，
所以默认行为不能改（失败只打日志、不上抛），只有显式 `raise_on_error=True` 才抛。
"""

import smtplib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import send_email as mail


class _Connection:
    def __init__(self, owner, idx):
        self.owner = owner
        self.idx = idx

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def login(self, user, code):
        pass

    def sendmail(self, sender, recipients, payload):
        outcome = self.owner.outcomes[self.idx]
        if isinstance(outcome, Exception):
            raise outcome


class FakeSMTP:
    """按调用次序复现投递结果：True 表示成功，异常实例表示抛它。"""

    def __init__(self, outcomes, log):
        self.outcomes = outcomes
        self.log = log

    def __call__(self, host, port, timeout=None):
        self.log.append({"host": host, "port": port, "timeout": timeout})
        return _Connection(self, len(self.log) - 1)


@pytest.fixture
def env(monkeypatch, tmp_path):
    """SMTP、退避 sleep、发信日志全换成可控替身：测试不碰网络，也不写仓库文件。"""
    log, sleeps = [], []
    monkeypatch.setattr(mail, "SEND_LOG_FILE", str(tmp_path / "email_send_log.txt"))
    monkeypatch.setattr(mail.time, "sleep", sleeps.append)

    def install(*outcomes):
        monkeypatch.setattr(mail.smtplib, "SMTP_SSL", FakeSMTP(list(outcomes), log))

    return {
        "log": log,
        "sleeps": sleeps,
        "install": install,
        "sent_log": lambda: (tmp_path / "email_send_log.txt").read_text(encoding="utf-8"),
    }


def test_smtp_connect_cannot_hang_forever(env):
    """163 的 SSL 建连偶尔要 8 秒：必须显式给 socket 超时，不能靠系统默认。"""
    env["install"](True)

    mail.send_email("timeout", "body")

    assert env["log"][0]["timeout"] == mail.SMTP_TIMEOUT
    assert 5 <= mail.SMTP_TIMEOUT <= 30, "太长会拖过 14:50 的窗口，太短在弱网下必然失败"


def test_a_timeout_is_retried_with_backoff(env):
    """一次读超时不等于今天没信号：按退避重试，第三次成功就停。"""
    env["install"](OSError("timed out"), OSError("timed out"), True)

    mail.send_email("retry", "body")

    assert len(env["log"]) == 3
    assert env["sleeps"] == list(mail.SMTP_BACKOFF)
    assert "status=sent" in env["sent_log"]()


def test_smtp_exception_shares_the_retry_path(env):
    """认证失败、被拒这类 SMTPException 和网络错误走同一条重试路径。"""
    env["install"](smtplib.SMTPAuthenticationError(535, b"bad"), True)

    mail.send_email("smtp-error", "body")

    assert len(env["log"]) == 2 and "status=sent" in env["sent_log"]()


def test_failures_stay_quiet_by_default(env):
    """默认行为不变：watcher / stock_monitor 只靠日志，不能被上抛的异常打断。"""
    env["install"](OSError("timed out"), OSError("timed out"), OSError("timed out"))

    mail.send_email("quiet", "body")

    assert "status=send_error" in env["sent_log"]()


def test_callers_can_ask_to_be_told(env):
    """astock 靠返回值决定记 sent 还是 mail-error：全失败必须上抛。"""
    env["install"](OSError("timed out"), OSError("timed out"), OSError("timed out"))

    with pytest.raises(RuntimeError):
        mail.send_email("loud", "body", raise_on_error=True)

    assert "status=send_error" in env["sent_log"]()


def test_send_log_lives_beside_the_script():
    """日志用绝对路径：launchd/pm2 的工作目录和仓库根不一定相同。"""
    path = Path(mail.SEND_LOG_FILE)
    assert path.is_absolute() and path.parent.name == "data"
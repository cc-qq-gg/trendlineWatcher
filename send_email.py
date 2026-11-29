import smtplib
import time
from datetime import UTC, datetime
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from config_constants import (
    EMAIL_PASSWORD,
    EMAIL_RECIVER,
    EMAIL_SMTP_PORT,
    EMAIL_SMTP_SERVER,
    EMAIL_USERNAME,
)

# 发件人和收件人的邮箱地址
sender = EMAIL_USERNAME
pass_code = EMAIL_PASSWORD
# 发件人和收件人的邮箱地址

receiver = EMAIL_RECIVER

cache = {"last_email_time_by_subject": {}}
# 绝对路径：launchd/pm2 的工作目录和仓库根不一定相同，相对路径会把日志写丢
SEND_LOG_FILE = str(Path(__file__).resolve().parent / "data" / "email_send_log.txt")

SMTP_TIMEOUT = 15                 # 163 的 SSL 建连偶尔要 8s，默认的无限等会把 14:50 拖死
SMTP_ATTEMPTS = 3                 # 一天就一次机会，抖一下就丢一天
SMTP_BACKOFF = (2.0, 4.0)         # 两次失败之间的等待：够短，不把发信拖过窗口


def write_send_log(status, subject="", error=""):
    Path(SEND_LOG_FILE).parent.mkdir(parents=True, exist_ok=True)
    # 日志时间要跟 crontab/launchd 的本地时间对得上，所以取 UTC 再转本地；
    # 直接用 now() 会被 ruff 判成「没带时区」（DTZ005）
    timestamp = datetime.now(UTC).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    error_part = f"\terror={error}" if error else ""
    with open(SEND_LOG_FILE, "a", encoding="utf-8") as f:
        f.write(f"{timestamp}\tstatus={status}\tsubject={subject}{error_part}\n")


def _build(subject, content, html_content):
    """带 HTML 时发 multipart/alternative，客户端优先渲染 HTML，纯文本仍作为兜底
    （手机邮箱是比例字体，纯文本的空格对齐会塌）。
    """
    if html_content:
        message = MIMEMultipart("alternative")
        message.attach(MIMEText(content, "plain", "utf-8"))
        message.attach(MIMEText(html_content, "html", "utf-8"))
    else:
        message = MIMEText(content, "plain", "utf-8")
    message["From"] = Header(f"<{sender}>")
    message["To"] = Header(receiver, "utf-8")
    message["Subject"] = Header(subject, "utf-8")
    return message


def _deliver(message):
    """一次完整投递；失败直接抛，由 send_email 决定重试几次、要不要上抛。

    用 with 才会发 QUIT 并关掉连接：原来不收尾，异常路径下 socket 会挂到进程退出。
    """
    with smtplib.SMTP_SSL(EMAIL_SMTP_SERVER, EMAIL_SMTP_PORT,
                          timeout=SMTP_TIMEOUT) as smtp_obj:
        smtp_obj.login(sender, pass_code)
        smtp_obj.sendmail(sender, [receiver], message.as_string())


def send_email(subject="", content="", html_content=None, *, raise_on_error=False):
    """发信；网络错误与 SMTP 错误共用一个重试路径。

    raise_on_error=False（默认）保持旧行为：只打日志、不上抛，watcher / stock_monitor
    这类"发不出去也不能打断主流程"的调用方不受影响；astock 传 True，好把失败记成
    mail-error 而不是 sent。
    """
    now = time.time()
    last_email_time = cache["last_email_time_by_subject"].get(subject, 0)
    if (now - last_email_time) < 1800:
        print(f"同一主题30分钟内只能发送一次: {subject}")
        write_send_log("skipped_rate_limit", subject)
        return
    message = _build(subject, content, html_content)

    error = None
    for attempt in range(SMTP_ATTEMPTS):
        try:
            _deliver(message)
        except (smtplib.SMTPException, OSError) as exc:    # socket/ssl 异常都是 OSError 子类
            error = exc
            if attempt + 1 < SMTP_ATTEMPTS:
                time.sleep(SMTP_BACKOFF[min(attempt, len(SMTP_BACKOFF) - 1)])
            continue
        print("邮件发送成功")
        cache["last_email_time_by_subject"][subject] = now
        write_send_log("sent", subject)
        return

    print("Error: 无法发送邮件", error)
    write_send_log("send_error", subject, str(error))
    if raise_on_error:
        raise RuntimeError(f"邮件发送失败（重试 {SMTP_ATTEMPTS} 次）：{error}") from error


if __name__ == "__main__":
    subject = "Python SMTP 邮件测试"
    content = "这是通过 Python 发送的测试邮件。"
    send_email(subject, content)
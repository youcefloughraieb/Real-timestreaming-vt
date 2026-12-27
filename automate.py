"""Collect, save a report and email it, without opening the app.

Run by hand or on a schedule: python automate.py
Email is sent only if STREAMWATCH_SMTP_HOST and STREAMWATCH_TO are set.
"""
import os
import smtplib
import ssl
from datetime import date
from email.message import EmailMessage
from pathlib import Path

from src import alerts, analysis, fetch, keywords, process

REPORTS = Path(__file__).resolve().parent / "reports"


def new_matches(df, words) -> int:
    return sum(alerts.is_new(a) and bool(keywords.matches(f"{a['title']} {a['summary']}", words))
               for a in df.to_dict("records"))


def send(report, subject, env=os.environ) -> bool:
    host, to = env.get("STREAMWATCH_SMTP_HOST"), env.get("STREAMWATCH_TO")
    if not host or not to:
        return False
    user = env.get("STREAMWATCH_SMTP_USER", "")
    message = EmailMessage()
    message["Subject"], message["From"], message["To"] = subject, user or to, to
    message.set_content("Open this message in HTML to read the StreamWatch report.")
    message.add_alternative(report, subtype="html")
    with smtplib.SMTP(host, int(env.get("STREAMWATCH_SMTP_PORT") or 587), timeout=30) as server:
        server.starttls(context=ssl.create_default_context())  # verify the server
        if user:
            server.login(user, env.get("STREAMWATCH_SMTP_PASSWORD", ""))
        server.send_message(message)
    return True


def main():
    articles, status = fetch.collect_articles()
    if status["history_only"]:
        print("No sources returned articles. Scheduled email skipped; saved history may be stale.")
        return
    df = analysis.prepare(articles)
    report = analysis.build_report(df)
    REPORTS.mkdir(exist_ok=True)
    path = REPORTS / f"report-{date.today()}.html"
    path.write_text(report, encoding="utf-8")
    count = new_matches(df, keywords.load())
    sent = send(report, f"StreamWatch: {count} new articles match your keywords")
    print(f"{len(df)} articles, {count} new matches, report: {path.name}, email sent: {sent}")


if __name__ == "__main__":
    main()

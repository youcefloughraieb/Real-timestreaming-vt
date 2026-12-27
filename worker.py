"""Background collector: keeps history fresh and runs the daily report."""
import logging
import os
import time
from datetime import date

import automate
from src import fetch

MINUTES = max(10, int(os.environ.get("STREAMWATCH_REFRESH_MINUTES") or 30))


def run_once():
    if (automate.REPORTS / f"report-{date.today()}.html").exists():
        fetch.collect_articles()
    else:
        automate.main()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    while True:
        try:
            run_once()
            logging.info("Collection finished")
        except Exception:
            logging.exception("Collection failed")
        time.sleep(MINUTES * 60)

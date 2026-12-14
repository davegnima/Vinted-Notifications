import multiprocessing
import os
import time

import requests
from apscheduler.schedulers.background import BackgroundScheduler

import db
from logger import get_logger

# Get logger for this module
logger = get_logger(__name__)

# Starting sequence
# Db check
if not os.path.exists("./data/vinted_notifications.db"):
    logger.info("Database not found, creating a new one.")
    # Create the folder if it doesn't exist
    os.makedirs("./data", exist_ok=True)
    db.create_or_update_sqlite_db("initial_db.sql")
    logger.info("Database created successfully")
else:
    # On an existing install, create_or_update_sqlite_db() above is skipped
    # entirely (its CREATE TABLE IF NOT EXISTS block never runs), so
    # ensure_brand_column() - which lives inside that function - never ran
    # either. That left production databases without the 'brand' column
    # while the code already queries/inserts it, causing every db.get_items()
    # and db.add_item_to_db() call to fail with "no such column: brand".
    # Running the migration here too covers the existing-db startup path.
    db.ensure_brand_column()

import core
from rss_feed_plugin.rss_feed import rss_feed_process
from web_ui_plugin.web_ui import web_ui_process

# Global process references
telegram_process = None
rss_process = None
scrape_processes = []
current_query_refresh_delay = None

# Number of scrape processes (SCRAPER_PROCESSES, default 1): each takes every n-th query, so with a short refresh delay
# a full round over all queries fits in it. Every process has its own HTTP session and proxy rotation.
SCRAPER_PROCESSES = max(1, int(os.environ.get("SCRAPER_PROCESSES", "1") or 1))


def start_scrapers(items_queue):
    """(Re)start the scrape processes; any still running are stopped first."""
    stop_scrapers()
    for i in range(SCRAPER_PROCESSES):
        p = multiprocessing.Process(
            target=scraper_process, args=(items_queue, i, SCRAPER_PROCESSES)
        )
        p.start()
        scrape_processes.append(p)


def stop_scrapers():
    for p in scrape_processes:
        p.terminate()
    for p in scrape_processes:
        p.join()
    scrape_processes.clear()


def scrapers_alive():
    return bool(scrape_processes) and all(p.is_alive() for p in scrape_processes)


def scraper_process(items_queue, shard=0, shards=1):
    logger.info(f"Scrape process started (part {shard + 1} of {shards})")

    # Get the query refresh delay from the database
    current_query_refresh_delay = int(db.get_parameter("query_refresh_delay"))
    logger.info(f"Using query refresh delay of {current_query_refresh_delay} seconds")

    scraper_scheduler = BackgroundScheduler()
    scraper_scheduler.add_job(
        core.process_items,
        "interval",
        seconds=current_query_refresh_delay,
        args=[items_queue, shard, shards],
        name="scraper",
    )
    scraper_scheduler.start()
    try:
        # Keep the process running
        while True:
            time.sleep(1)
    except (KeyboardInterrupt, SystemExit):
        scraper_scheduler.shutdown()
        logger.info("Scrape process stopped")


def item_extractor(items_queue, new_items_queue):
    logger.info("Item extractor process started")
    try:
        while True:
            # Check if there's an item in the queue
            core.clear_item_queue(items_queue, new_items_queue)
            time.sleep(0.1)  # Small sleep to prevent high CPU usage
    except (KeyboardInterrupt, SystemExit):
        logger.info("Consumer process stopped")


def dispatcher_function(input_queue, rss_queue, telegram_queue):
    logger.info("Dispatcher process started")
    try:
        while True:
            # Get from input queue
            item = input_queue.get()
            # Send to RSS queue
            rss_queue.put(item)
            telegram_queue.put(item)
    except (KeyboardInterrupt, SystemExit):
        logger.info("Dispatcher process stopped")
    except Exception as e:
        logger.error(f"Error in dispatcher process: {e}", exc_info=True)


def telegram_bot_process(queue):
    logger.info("Telegram bot process started")
    import asyncio

    try:
        # Import LeRobot
        from telegram_bot_plugin.telegram_bot import LeRobot

        # The bot will run with app.run_polling() which is already in the module
        asyncio.run(LeRobot(queue))
    except (KeyboardInterrupt, SystemExit):
        logger.info("Telegram bot process stopped")
    except Exception as e:
        logger.error(f"Error in telegram bot process: {e}", exc_info=True)


def check_refresh_delay(items_queue):
    """Check if the query refresh delay has changed and update the scheduler if needed"""
    global current_query_refresh_delay

    # Check if the scheduler is running

    if not scrapers_alive():
        return

    # Get the current value from the database
    try:
        new_delay = int(db.get_parameter("query_refresh_delay"))

        # If the delay has changed, update the scheduler
        if new_delay != current_query_refresh_delay:
            logger.info(
                f"Query refresh delay changed from {current_query_refresh_delay} to {new_delay} seconds"
            )

            # Update the global variable
            current_query_refresh_delay = new_delay

            # Remove the existing job and add a new one with the updated interval
            start_scrapers(items_queue)

            logger.info(
                f"Scheduler updated with new refresh delay of {new_delay} seconds"
            )
    except Exception as e:
        logger.error(f"Error updating refresh delay: {e}", exc_info=True)


SCRAPER_STALL_SECONDS = int(os.environ.get("SCRAPER_STALL_SECONDS", "600"))


def _memoria_mb(pid):
    """(Pss, Rss) in MB of a process read from /proc (Pss = its share of the pages it shares with the others); None if unreadable."""
    try:
        pss = rss = None
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    pss = int(line.split()[1]) / 1024
                elif line.startswith("Rss:"):
                    rss = int(line.split()[1]) / 1024
        return pss, rss
    except (OSError, ValueError):
        return None


def log_memoria():
    """One line in the log with the memory of the main process and of every child (measure only, to see what grows)."""
    parts = []
    tot = 0.0
    for pid, name in [(os.getpid(), "main")] + [
        (p.pid, getattr(getattr(p, "_target", None), "__name__", p.name))
        for p in multiprocessing.active_children()
    ]:
        m = _memoria_mb(pid)
        if m and m[0] is not None:
            tot += m[0]
            parts.append(f"{name}:{pid}={m[0]:.0f}/{m[1]:.0f}")
    logger.info(
        f"MEMORIA | pss_tot={tot:.0f} MB | nome:pid=pss/rss MB | " + " ".join(parts)
    )


def check_scraper_heartbeat(items_queue):
    """Restart the scrape processes if any of them has not shown a sign of life for SCRAPER_STALL_SECONDS (a hung request)."""
    if not scrapers_alive():
        return
    now = time.time()
    stalled_for = max(
        now - core.HEARTBEATS[i] for i in range(min(SCRAPER_PROCESSES, core.MAX_SHARDS))
    )
    if stalled_for < SCRAPER_STALL_SECONDS:
        return
    logger.error(
        f"Scrape process stalled for {int(stalled_for)} seconds: restarting it"
    )
    for i in range(core.MAX_SHARDS):
        core.beat(i)
    start_scrapers(items_queue)


# Avviso Telegram se una ricerca non viene scansionata da piu' di QUERY_FERMA_SECONDS (durante la pausa notturna no).
QUERY_FERMA_SECONDS = int(os.environ.get("QUERY_FERMA_SECONDS", "600"))
_query_avvisate = {}


def check_queries_fresh():
    now = time.time()
    if QUERY_FERMA_SECONDS <= 0 or core.in_night_pause():
        # In pausa non si scansiona: riparte da zero al risveglio, niente falsi avvisi.
        _query_avvisate.clear()
        for i in range(core.MAX_QUERY_ID):
            core.LAST_SCAN[i] = 0
        return
    ferme = []
    for q in db.get_queries():
        try:
            qid = int(q[0])
        except (TypeError, ValueError):
            continue
        if qid >= core.MAX_QUERY_ID:
            continue
        if core.LAST_SCAN[qid] == 0:
            core.LAST_SCAN[qid] = now
            continue
        eta = now - core.LAST_SCAN[qid]
        if eta < QUERY_FERMA_SECONDS:
            _query_avvisate.pop(qid, None)
        elif now - _query_avvisate.get(qid, 0) > 3600:
            ferme.append((qid, int(eta / 60)))
    if not ferme:
        return
    for qid, _ in ferme:
        _query_avvisate[qid] = now
    testo = "Ricerche ferme: " + ", ".join(f"{qid} ({m} min)" for qid, m in ferme)
    logger.error(testo)
    try:
        token = db.get_parameter("telegram_token")
        chat = db.get_parameter("telegram_chat_id")
        if token and chat:
            requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                data={"chat_id": str(chat), "text": "Tracker: " + testo},
                timeout=10,
            )
    except Exception as e:  # noqa: BLE001
        logger.warning(f"Avviso ricerche ferme non inviato: {type(e).__name__}")


def monitor_processes(items_queue, telegram_queue, rss_queue):
    global telegram_process, rss_process

    check_scraper_heartbeat(items_queue)
    check_queries_fresh()

    # Check if the query refresh delay has changed
    check_refresh_delay(items_queue)

    ### TELEGRAM ###
    # Check telegram process status
    telegram_should_run = db.get_parameter("telegram_process_running") == "True"
    # Check if the telegram token and chat ID are set
    telegram_token = db.get_parameter("telegram_token")
    telegram_chat_id = db.get_parameter("telegram_chat_id")
    if not telegram_token or not telegram_chat_id:
        telegram_should_run = False
    telegram_is_running = telegram_process is not None and telegram_process.is_alive()

    if telegram_should_run and not telegram_is_running:
        # Start telegram process
        logger.info("Starting telegram bot process.")
        telegram_process = multiprocessing.Process(
            target=telegram_bot_process, args=(telegram_queue,)
        )
        telegram_process.start()
    elif not telegram_should_run and telegram_is_running:
        # Stop telegram process
        logger.info("Stopping telegram bot process.")
        telegram_process.terminate()
        telegram_process.join()
        telegram_process = None

    ### RSS ###
    # Check RSS process status
    rss_should_run = db.get_parameter("rss_process_running") == "True"
    rss_is_running = rss_process is not None and rss_process.is_alive()

    if rss_should_run and not rss_is_running:
        # Start RSS process
        logger.info("Starting RSS process based on database status")
        rss_process = multiprocessing.Process(
            target=rss_feed_process, args=(rss_queue,)
        )
        rss_process.start()
    elif not rss_should_run and rss_is_running:
        # Stop RSS process
        logger.info("Stopping RSS process based on database status")
        rss_process.terminate()
        rss_process.join()
        rss_process = None


def plugin_checker():
    # Get telegram and rss enable status
    telegram_enabled = db.get_parameter("telegram_enabled")
    logger.info(f"Telegram enabled: {telegram_enabled}")
    rss_enabled = db.get_parameter("rss_enabled")
    logger.info(f"RSS enabled: {rss_enabled}")

    # Reset process status at startup
    db.set_parameter("telegram_process_running", telegram_enabled)
    db.set_parameter("rss_process_running", rss_enabled)


if __name__ == "__main__":
    # Run db migrations
    current_version = db.get_parameter("version")
    # Check if there is a file that starts with the current version in the migrations folder. We keep comparing until
    # we find no migration files that start with the current version.
    migration_files = [f for f in os.listdir("migrations")]
    while True:
        migration_file = next(
            (f for f in migration_files if f.startswith(current_version)), None
        )
        if migration_file:
            logger.info(f"Running migration: {migration_file}")
            db.create_or_update_sqlite_db("./migrations/" + migration_file)
            # Increment the version
            current_version = db.get_parameter("version")
        else:
            break

    # Plugin checker
    plugin_checker()

    # Create a shared queue
    items_queue = multiprocessing.Queue()
    new_items_queue = multiprocessing.Queue()
    rss_queue = multiprocessing.Queue()
    telegram_queue = multiprocessing.Queue()

    # 1. Create and start the scrape process
    # This process will scrape items and put them in the items_queue
    current_query_refresh_delay = int(db.get_parameter("query_refresh_delay"))
    start_scrapers(items_queue)

    # 2. Create the item extractor process
    # This process will extract items from the items_queue and put them in the new_items_queue
    item_extractor_process = multiprocessing.Process(
        target=item_extractor, args=(items_queue, new_items_queue)
    )
    item_extractor_process.start()

    # 3. Create the dispatcher process
    # This process will handle the new items and send them to the enabled services
    dispatcher_process = multiprocessing.Process(
        target=dispatcher_function,
        args=(
            new_items_queue,
            rss_queue,
            telegram_queue,
        ),
    )
    dispatcher_process.start()

    # 4. Set up a scheduler to monitor processes
    # This will check the process status in the database and start/stop processes as needed
    monitor_scheduler = BackgroundScheduler()
    monitor_scheduler.add_job(
        monitor_processes,
        "interval",
        seconds=5,
        args=[items_queue, telegram_queue, rss_queue],
        name="process_monitor",
    )
    monitor_scheduler.add_job(
        log_memoria,
        "interval",
        seconds=int(os.environ.get("LOG_MEMORIA_SECONDS", "600") or 600),
        name="log_memoria",
    )
    monitor_scheduler.start()

    # 5. Create and start the Web UI process
    # This process will provide a web interface to control the application
    web_ui_process_instance = multiprocessing.Process(target=web_ui_process)
    web_ui_process_instance.start()

    try:
        # Wait for processes to finish (which they won't unless interrupted)
        for p in scrape_processes:
            p.join()
        item_extractor_process.join()
        dispatcher_process.join()
        web_ui_process_instance.join()

        # plugins
        if telegram_process:
            telegram_process.join()
        if rss_process:
            rss_process.join()
    except KeyboardInterrupt:
        # Handle Ctrl+C gracefully
        logger.info("Main process interrupted")

        # Shutdown the monitor scheduler
        monitor_scheduler.shutdown()

        # Terminate all processes
        stop_scrapers()
        item_extractor_process.terminate()
        dispatcher_process.terminate()
        # Terminate web UI process
        web_ui_process_instance.terminate()

        # Plugins

        if telegram_process and telegram_process.is_alive():
            telegram_process.terminate()
            # Set the process status in the database
            db.set_parameter("telegram_process_running", "False")
        if rss_process and rss_process.is_alive():
            rss_process.terminate()
            # Set the process status in the database
            db.set_parameter("rss_process_running", "False")

        # Wait for all processes to terminate
        item_extractor_process.join()
        dispatcher_process.join()
        web_ui_process_instance.join()

        # Plugins
        if telegram_process:
            telegram_process.join()
        if rss_process:
            rss_process.join()

        logger.info("All processes terminated")

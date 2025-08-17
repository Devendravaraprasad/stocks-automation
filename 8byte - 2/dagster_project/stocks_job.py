import os
from dagster import job, op, ScheduleDefinition, Definitions
from subprocess import CalledProcessError, run

SYMBOLS = os.getenv("SYMBOLS", "AAPL,MSFT,GOOGL,TSLA").split(",")

@op
def fetch_and_update_op(context):
    """
    Calls the standalone Python script so the logic is shareable/testable outside Dagster.
    """
    api_key = os.getenv("ALPHA_VANTAGE_API_KEY")
    if not api_key:
        raise RuntimeError("ALPHA_VANTAGE_API_KEY is not set")

    db_env = {
        "DB_HOST": os.getenv("DB_HOST", "localhost"),
        "DB_PORT": os.getenv("DB_PORT", "5432"),
        "DB_NAME": os.getenv("DB_NAME", "stocks"),
        "DB_USER": os.getenv("DB_USER", "stockuser"),
        "DB_PASSWORD": os.getenv("DB_PASSWORD", "stockpass"),
        "ALPHA_VANTAGE_API_KEY": api_key,
        "SYMBOLS": ",".join([s.strip().upper() for s in SYMBOLS if s.strip()]),
    }

    try:
        result = run(
            ["python", "/opt/dagster/scripts/fetch_and_update.py"],
            check=True,
            capture_output=True,
            text=True,
            env={**os.environ, **db_env},
        )
        context.log.info(result.stdout)
        if result.stderr:
            context.log.warning(result.stderr)
    except CalledProcessError as e:
        context.log.error(e.stdout)
        context.log.error(e.stderr)
        raise

@job
def stocks_job():
    fetch_and_update_op()

# Daily at 06:00 UTC (~11:30 IST adjust as desired)
daily_schedule = ScheduleDefinition(
    job=stocks_job,
    cron_schedule="0 6 * * *",
    execution_timezone="UTC",
)

defs = Definitions(
    jobs=[stocks_job],
    schedules=[daily_schedule],
)

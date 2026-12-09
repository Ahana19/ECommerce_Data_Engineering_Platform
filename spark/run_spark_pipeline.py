
import json
import logging
import subprocess
import sys
import time
from pathlib import Path


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CONFIG_FILE = (
    PROJECT_ROOT / "config" / "spark_pipeline_config.json"
)

LOG_DIR = PROJECT_ROOT / "logs"

LOG_FILE = LOG_DIR / "spark_pipeline.log"


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_FILE,
            encoding="utf-8"
        ),
        logging.StreamHandler(sys.stdout)
    ],
    force=True
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# CONFIGURATION LOADER
# --------------------------------------------------

def load_pipeline_config():

    if not CONFIG_FILE.exists():
        raise FileNotFoundError(
            f"Spark pipeline configuration not found: {CONFIG_FILE}"
        )

    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        config = json.load(file)

    if "steps" not in config:
        raise ValueError(
            "Missing 'steps' in Spark pipeline configuration."
        )

    if not isinstance(config["steps"], list):
        raise ValueError(
            "'steps' must be a list."
        )

    return config


# --------------------------------------------------
# PIPELINE STEP EXECUTOR
# --------------------------------------------------

def execute_step(step):

    step_name = step.get("name", "unnamed")

    script_relative_path = step.get("script")

    if not script_relative_path:
        raise ValueError(
            f"Missing script path for step: {step_name}"
        )

    script_file = PROJECT_ROOT / script_relative_path

    if not script_file.is_file():
        raise FileNotFoundError(
            f"Script not found for {step_name}: {script_file}"
        )

    logger.info("=" * 65)
    logger.info("Starting Spark pipeline step: %s", step_name)

    start_time = time.time()

    try:

        subprocess.run(
            [sys.executable, str(script_file)],
            cwd=PROJECT_ROOT,
            check=True
        )

        duration = round(
            time.time() - start_time,
            2
        )

        logger.info(
            "Completed Spark step: %s | Duration: %s seconds",
            step_name,
            duration
        )

        return duration

    except subprocess.CalledProcessError:

        logger.exception(
            "Spark pipeline step failed: %s",
            step_name
        )

        raise


# --------------------------------------------------
# MAIN SPARK PIPELINE
# --------------------------------------------------

def run_spark_pipeline():

    logger.info("=" * 65)
    logger.info("E-COMMERCE PYSPARK PIPELINE STARTED")

    config = load_pipeline_config()

    pipeline_name = config.get(
        "pipeline_name",
        "ecommerce_pyspark_pipeline"
    )

    logger.info("Pipeline: %s", pipeline_name)

    pipeline_start = time.time()

    total_steps = len(config["steps"])
    completed_steps = 0
    skipped_steps = 0
    failed_steps = 0

    for step in config["steps"]:

        step_name = step.get("name", "unnamed")

        if not step.get("enabled", True):

            skipped_steps += 1

            logger.info(
                "Skipping disabled Spark step: %s",
                step_name
            )

            continue

        try:

            execute_step(step)

            completed_steps += 1

        except Exception:

            failed_steps += 1

            logger.error(
                "Spark pipeline stopped after failure in: %s",
                step_name
            )

            raise

    total_duration = round(
        time.time() - pipeline_start,
        2
    )

    logger.info("=" * 65)
    logger.info("E-COMMERCE PYSPARK PIPELINE COMPLETED")
    logger.info("Total steps: %s", total_steps)
    logger.info("Completed steps: %s", completed_steps)
    logger.info("Skipped steps: %s", skipped_steps)
    logger.info("Failed steps: %s", failed_steps)
    logger.info("Total duration: %s seconds", total_duration)
    logger.info("Log file: %s", LOG_FILE)
    logger.info("=" * 65)


# --------------------------------------------------
# ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    try:

        run_spark_pipeline()

    except Exception:

        logger.critical(
            "SPARK PIPELINE FAILED. Check the log for details.",
            exc_info=True
        )

        sys.exit(1)

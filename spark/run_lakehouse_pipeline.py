
import subprocess
import sys
import time
import logging

from pathlib import Path


# --------------------------------------------------
# PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SPARK_DIR = PROJECT_ROOT / "spark"
LOG_DIR = PROJECT_ROOT / "logs"

LOG_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_DIR / "lakehouse_pipeline.log"


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# PIPELINE CONFIGURATION
# --------------------------------------------------

PIPELINE_STEPS = [

    # STEP 1: SPARK SILVER TRANSFORMATIONS
    {
        "name": "Spark Silver Pipeline",
        "script": "run_spark_pipeline.py"
    },

    # STEP 2: SILVER TO DELTA
    {
        "name": "Silver to Delta Conversion",
        "script": "silver_to_delta.py"
    },

    # STEP 3: SPARK GOLD TRANSFORMATIONS
    # The Spark pipeline above already executes both
    # Silver and Gold transformations.
    # No separate Gold Spark run is required.

    # STEP 4: GOLD TO DELTA
    {
        "name": "Gold to Delta Conversion",
        "script": "gold_to_delta.py"
    },

    # STEP 5: DELTA VALIDATION
    {
        "name": "Delta Lake Validation",
        "script": "validate_delta_lake.py"
    }
]


# --------------------------------------------------
# EXECUTE INDIVIDUAL PIPELINE STEP
# --------------------------------------------------

def execute_step(step_number, total_steps, step):

    script_path = SPARK_DIR / step["script"]

    logger.info("=" * 70)
    logger.info(
        "STEP %s/%s: %s",
        step_number,
        total_steps,
        step["name"]
    )
    logger.info("=" * 70)

    if not script_path.exists():
        raise FileNotFoundError(
            f"Pipeline script not found: {script_path}"
        )

    start_time = time.time()

    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace"
    )

    duration = time.time() - start_time

    if result.stdout:
        logger.info(result.stdout)

    if result.stderr:
        if result.returncode == 0:
            logger.warning(
                "Step produced stderr output:\n%s",
                result.stderr
            )
        else:
            logger.error(
                "Step error output:\n%s",
                result.stderr
            )

    if result.returncode != 0:
        raise RuntimeError(
            f"{step['name']} failed with exit code "
            f"{result.returncode}"
        )

    logger.info(
        "STEP COMPLETED: %s | Duration: %.2f seconds",
        step["name"],
        duration
    )

    return duration


# --------------------------------------------------
# MAIN LAKEHOUSE PIPELINE
# --------------------------------------------------

def run_lakehouse_pipeline():

    total_steps = len(PIPELINE_STEPS)

    completed_steps = 0
    total_duration = 0

    pipeline_start = time.time()

    logger.info("\n")
    logger.info("#" * 70)
    logger.info("E-COMMERCE LAKEHOUSE PIPELINE STARTED")
    logger.info("#" * 70)

    try:

        for index, step in enumerate(PIPELINE_STEPS, start=1):

            duration = execute_step(
                index,
                total_steps,
                step
            )

            completed_steps += 1
            total_duration += duration

        total_duration = time.time() - pipeline_start

        logger.info("\n")
        logger.info("#" * 70)
        logger.info("LAKEHOUSE PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("#" * 70)

        logger.info("Total steps: %s", total_steps)
        logger.info("Completed: %s", completed_steps)
        logger.info("Failed: 0")
        logger.info(
            "Total duration: %.2f seconds",
            total_duration
        )

    except Exception:

        total_duration = time.time() - pipeline_start

        logger.exception("LAKEHOUSE PIPELINE FAILED")

        logger.info("Completed steps: %s", completed_steps)
        logger.info("Total steps: %s", total_steps)
        logger.info(
            "Total duration before failure: %.2f seconds",
            total_duration
        )

        raise


# --------------------------------------------------
# ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    try:
        run_lakehouse_pipeline()

    except Exception as error:

        print("\nLAKEHOUSE PIPELINE FAILED")
        print(f"Reason: {error}")

        sys.exit(1)

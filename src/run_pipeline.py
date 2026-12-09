
import json
import logging
import re
import subprocess
import sys
import time
from pathlib import Path


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CONFIG_FILE = PROJECT_ROOT / "config" / "pipeline_config.json"
LOG_DIR = PROJECT_ROOT / "logs"
LOG_FILE = LOG_DIR / "pipeline.log"


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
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
            f"Pipeline configuration not found: {CONFIG_FILE}"
        )

    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        config = json.load(file)

    if "steps" not in config:
        raise ValueError("Missing 'steps' in pipeline configuration.")

    return config


# --------------------------------------------------
# SILVER PATH CORRECTION
# --------------------------------------------------

def execute_silver_script(script_file):
    """
    Correct project-root expressions in memory.

    Original Silver files are never modified.
    """

    source = script_file.read_text(encoding="utf-8")

    corrected_expression = (
        "PROJECT_ROOT = Path(__file__).resolve().parents[2]"
    )

    source = re.sub(
        r"PROJECT_ROOT\s*=\s*Path\(__file__\)\.resolve\(\)"
        r"(?:\.parent\.parent|\.parents\[1\])",
        corrected_expression,
        source
    )

    namespace = {
        "__name__": "__main__",
        "__file__": str(script_file)
    }

    compiled_script = compile(
        source,
        str(script_file),
        "exec"
    )

    exec(compiled_script, namespace)


# --------------------------------------------------
# PIPELINE STEP EXECUTOR
# --------------------------------------------------

def execute_step(step):

    step_name = step["name"]
    script_relative_path = step["script"]

    script_file = PROJECT_ROOT / script_relative_path

    if not script_file.exists():
        raise FileNotFoundError(
            f"Script not found for {step_name}: {script_file}"
        )

    logger.info("=" * 60)
    logger.info("Starting pipeline step: %s", step_name)

    start_time = time.time()

    try:

        if (
            script_relative_path.replace("\\", "/").startswith(
                "transformation/silver/"
            )
        ):
            execute_silver_script(script_file)

        else:
            subprocess.run(
                [sys.executable, str(script_file)],
                cwd=PROJECT_ROOT,
                check=True
            )

        duration = round(time.time() - start_time, 2)

        logger.info(
            "Completed pipeline step: %s | Duration: %s seconds",
            step_name,
            duration
        )

    except Exception:
        logger.exception(
            "Pipeline step failed: %s",
            step_name
        )
        raise


# --------------------------------------------------
# MAIN PIPELINE
# --------------------------------------------------

def run_pipeline():

    logger.info("=" * 60)
    logger.info("E-COMMERCE PIPELINE STARTED")

    config = load_pipeline_config()

    pipeline_name = config.get(
        "pipeline_name",
        "ecommerce_data_pipeline"
    )

    logger.info("Pipeline: %s", pipeline_name)

    pipeline_start = time.time()

    total_steps = 0
    completed_steps = 0
    skipped_steps = 0

    for step in config["steps"]:

        total_steps += 1

        if not step.get("enabled", True):
            skipped_steps += 1
            logger.info(
                "Skipping disabled pipeline step: %s",
                step.get("name", "unnamed")
            )
            continue

        execute_step(step)
        completed_steps += 1

    total_duration = round(
        time.time() - pipeline_start,
        2
    )

    logger.info("=" * 60)
    logger.info("E-COMMERCE PIPELINE COMPLETED")
    logger.info("Total steps: %s", total_steps)
    logger.info("Completed steps: %s", completed_steps)
    logger.info("Skipped steps: %s", skipped_steps)
    logger.info("Total duration: %s seconds", total_duration)
    logger.info("=" * 60)


if __name__ == "__main__":

    try:
        run_pipeline()

    except Exception:
        logger.critical(
            "PIPELINE FAILED. Check the log for details.",
            exc_info=True
        )
        sys.exit(1)

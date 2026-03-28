import logging
import re
from datetime import datetime
from typing import Any, List, Dict, Optional

logger = logging.getLogger(__name__)


# ── Data Cleaning Helpers ─────────────────────────────────────────────────────

def clean_string(value: str) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip().title()


def parse_salary(value: Any) -> int:
    try:
        cleaned = str(value).replace(",", "").replace("$", "").strip()
        return int(float(cleaned))
    except (ValueError, TypeError):
        logger.warning(f"Could not parse salary: '{value}', defaulting to 0")
        return 0


def parse_age(value: Any) -> int:
    try:
        age = int(value)
        return age if age >= 0 else 0
    except (ValueError, TypeError):
        logger.warning(f"Could not parse age: '{value}', defaulting to 0")
        return 0


def is_valid_email(email: str) -> bool:
    pattern = r'^[\w\.-]+@[\w\.-]+\.\w{2,}$'
    return bool(re.match(pattern, str(email).strip()))


# ── Validation Helpers ────────────────────────────────────────────────────────

def validate_record(record: Dict) -> List[str]:
    errors = []

    if not record.get("name", "").strip():
        errors.append(f"id={record.get('id')}: missing name")

    age = record.get("age", 0)
    if not (0 <= age <= 120):
        errors.append(f"id={record.get('id')}: age out of range ({age})")

    salary = record.get("salary", 0)
    if salary < 0:
        errors.append(f"id={record.get('id')}: negative salary ({salary})")

    email = record.get("email", "")
    if email and not is_valid_email(email):
        errors.append(f"id={record.get('id')}: invalid email ({email})")

    return errors


def validate_dataset(records: List[Dict]) -> Dict:
    passed = []
    failed = []
    all_errors = []

    for record in records:
        errors = validate_record(record)
        if errors:
            failed.append(record)
            all_errors.extend(errors)
        else:
            passed.append(record)

    summary = {
        "total": len(records),
        "passed": len(passed),
        "failed": len(failed),
        "errors": all_errors,
        "valid_records": passed,
    }

    logger.info(f"Validation summary: {summary['passed']}/{summary['total']} passed")
    return summary


# ── Transformation Helpers ────────────────────────────────────────────────────

def transform_record(record: Dict) -> Optional[Dict]:
    name = clean_string(record.get("name", ""))
    if not name:
        logger.warning(f"Skipping record id={record.get('id')}: empty name after cleaning")
        return None

    return {
        "id": record.get("id"),
        "name": name,
        "age": parse_age(record.get("age")),
        "salary": parse_salary(record.get("salary")),
        "email": str(record.get("email", "")).strip().lower(),
        "processed_at": datetime.utcnow().isoformat(),
    }


def transform_dataset(records: List[Dict]) -> List[Dict]:
    transformed = []
    for record in records:
        result = transform_record(record)
        if result:
            transformed.append(result)

    logger.info(f"Transformed {len(transformed)}/{len(records)} records")
    return transformed


# ── Load Helpers ──────────────────────────────────────────────────────────────

def simulate_db_insert(records: List[Dict], table: str = "employees") -> Dict:
    success_count = 0
    failed_ids = []

    for record in records:
        try:
            logger.info(
                f"INSERT INTO {table} "
                f"(id, name, age, salary, email, processed_at) "
                f"VALUES ({record['id']}, '{record['name']}', "
                f"{record['age']}, {record['salary']}, "
                f"'{record['email']}', '{record['processed_at']}')"
            )
            success_count += 1
        except Exception as e:
            logger.error(f"Failed to insert id={record.get('id')}: {e}")
            failed_ids.append(record.get("id"))

    return {
        "inserted": success_count,
        "failed_ids": failed_ids,
        "table": table,
    }


# ── Notification Helpers ──────────────────────────────────────────────────────

def build_slack_message(run_date: str, loaded: int, failed: int = 0) -> str:
    status_icon = "OK" if failed == 0 else "WARN"
    return (
        f"[{status_icon}] ETL Pipeline Report - {run_date}\n"
        f"  Records loaded : {loaded}\n"
        f"  Records failed : {failed}\n"
        f"  Status         : {'SUCCESS' if failed == 0 else 'PARTIAL'}"
    )


def build_summary_log(context: Dict, loaded: int, validated: int) -> str:
    return (
        f"\n{'=' * 45}\n"
        f"  ETL PIPELINE SUMMARY\n"
        f"{'=' * 45}\n"
        f"  DAG ID     : {context.get('dag').dag_id}\n"
        f"  Run date   : {context.get('ds')}\n"
        f"  Validated  : {validated} records\n"
        f"  Loaded     : {loaded} records\n"
        f"  Status     : SUCCESS\n"
        f"{'=' * 45}\n"
    )


from typing import Dict, Any

from dagster import (
    asset,
    AssetExecutionContext,
    get_dagster_logger,
)

from .postgres_assets import (
    canvas_users,
    canvas_quizzes,
    canvas_quiz_submissions,
    canvas_assignments,
    canvas_assignment_submissions,
    canvas_courses,
    canvas_course_enrollment,
    canvas_discussions,
    canvas_discussion_entries
)


def canvas_extraction_summary(
        context: AssetExecutionContext,
        canvas_users: Dict[str, Any],
        canvas_quizzes: Dict[str, Any],
        canvas_quiz_submissions: Dict[str, Any],
        canvas_assignments: Dict[str, Any],
        canvas_assignment_submissions: Dict[str, Any],
        canvas_courses: Dict[str, Any],
        canvas_course_enrollment: Dict[str, Any],
        canvas_discussions: Dict[str, Any],
        canvas_discussion_entries: Dict[str, Any]
) -> Dict[str, Any]:
    """Generate a summary of all extraction results"""
    logger = get_dagster_logger()

    results = [
        canvas_users,
        canvas_quizzes,
        canvas_quiz_submissions,
        canvas_assignments,
        canvas_assignment_submissions,
        canvas_courses,
        canvas_course_enrollment,
        canvas_discussions,
        canvas_discussion_entries
    ]

    successful_saves = len([r for r in results if r["status"] == "saved"])
    total_records = sum(r["record_count"] for r in results if r["status"] == "saved")

    summary = {
        "total_endpoints": len(results),
        "successful_saves": successful_saves,
        "total_records": total_records,
        "results": results
    }

    logger.info("Canvas data extraction completed successfully")
    logger.info(f"Endpoints processed: {successful_saves}/{len(results)}")
    logger.info(f"Total records saved: {total_records}")

    # Log detailed results
    logger.info("\n" + "=" * 60)
    logger.info("CANVAS DATA EXTRACTION SUMMARY")
    logger.info("=" * 60)

    for result in results:
        endpoint = result["endpoint_name"]
        records = result["record_count"]
        table_name = result.get("table_name", "N/A")
        status = result["status"]
        load_mode = result.get("load_mode", "N/A")

        status_icon = "✅" if status == "saved" else "⚠️"
        logger.info(f"{status_icon} {endpoint}: {records} records → {table_name} ({load_mode})")

    logger.info(f"\nTotal tables updated: {successful_saves}")
    logger.info("=" * 60)

    return summary

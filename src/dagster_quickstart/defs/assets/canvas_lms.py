from typing import Dict, Any

from dagster import (
    asset,
    AssetExecutionContext,
    get_dagster_logger,
)

from canvas import endpoints
from ..utils import log_json_results, get_canvas_api_client
from .canvas import canvas_api


@asset(deps=[canvas_api], description="Fetch users data from Canvas", kinds={"canvas", "raw_data"})
def canvas_users_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all users from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching users data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_users(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} users")

        # Log sample results
        log_json_results(context, data, "Users")

        return {"endpoint_name": "Users", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch users: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch quizzes data from Canvas", kinds={"canvas", "raw_data"})
def canvas_quizzes_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all quizzes from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching quizzes data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_quizzes(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} quizzes")

        # Log sample results
        log_json_results(context, data, "Quizzes")

        return {"endpoint_name": "Quizzes", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch quizzes: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch quiz submissions data from Canvas", kinds={"canvas", "raw_data"})
def canvas_quiz_submissions_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all quiz submissions from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching quiz submissions data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_quiz_submissions(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} quiz submissions")

        # Log sample results
        log_json_results(context, data, "Quiz Submissions")

        return {"endpoint_name": "Quiz Submissions", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch quiz submissions: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch assignments data from Canvas", kinds={"canvas", "raw_data"})
def canvas_assignments_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all assignments from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching assignments data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_assignments(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} assignments")

        # Log sample results
        log_json_results(context, data, "Assignments")

        return {"endpoint_name": "Assignments", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch assignments: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch assignment submissions data from Canvas", kinds={"canvas", "raw_data"})
def canvas_assignment_submissions_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all assignment submissions from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching assignment submissions data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_assignment_submissions(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} assignment submissions")

        # Log sample results
        log_json_results(context, data, "Assignment Submissions")

        return {"endpoint_name": "Assignment Submissions", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch assignment submissions: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch courses data from Canvas", kinds={"canvas", "raw_data"})
def canvas_courses_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all courses from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching courses data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_courses(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} courses")

        # Log sample results
        log_json_results(context, data, "Courses")

        return {"endpoint_name": "Courses", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch courses: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch course enrollment data from Canvas", kinds={"canvas", "raw_data"})
def canvas_course_enrollment_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all course enrollments from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching course enrollment data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_course_enrollment(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} course enrollments")

        # Log sample results
        log_json_results(context, data, "Course Enrollment")

        return {"endpoint_name": "Course Enrollment", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch course enrollments: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch discussions data from Canvas", kinds={"canvas", "raw_data"})
def canvas_discussions_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all discussion topics from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching discussions data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_discussion_topics(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} discussion topics")

        # Log sample results
        log_json_results(context, data, "Discussions")

        return {"endpoint_name": "Discussions", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch discussion topics: {str(e)}")
        raise


@asset(deps=[canvas_api], description="Fetch discussion entries data from Canvas", kinds={"canvas", "raw_data"})
def canvas_discussion_entries_raw(context: AssetExecutionContext) -> Dict[str, Any]:
    """Fetch all discussion entries from Canvas"""
    logger = get_dagster_logger()
    logger.info("Fetching discussion entries data from Canvas API")
    try:
        api_client = get_canvas_api_client()
        data = endpoints.get_discussion_entries(api_client)
        count = len(data) if isinstance(data, list) else 1
        logger.info(f"Successfully fetched {count} discussion entries")

        # Log sample results
        log_json_results(context, data, "Discussion Entries")

        return {"endpoint_name": "Discussion Entries", "data": data, "record_count": count, "status": "success"}
    except Exception as e:
        logger.error(f"Failed to fetch discussion entries: {str(e)}")
        raise

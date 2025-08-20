

from typing import Dict, Any

import pandas as pd
from dagster import (
    asset,
    Config,
    AssetExecutionContext,
    get_dagster_logger,
)
from sqlalchemy import create_engine

from .canvas_lms import (
    canvas_users_raw,
    canvas_quizzes_raw,
    canvas_quiz_submissions_raw,
    canvas_assignments_raw,
    canvas_assignment_submissions_raw,
    canvas_courses_raw,
    canvas_course_enrollment_raw,
    canvas_discussions_raw,
    canvas_discussion_entries_raw
)
from ..utils_database import get_db_connection_string, normalize_json_data, prepare_dataframe_for_db


class CanvasConfig(Config):
    load_mode: str = "replace"  # 'replace', 'append', or 'fail'


@asset(deps=[canvas_users_raw], description="Save users data to database", kinds={"postgres"})
def canvas_users(context: AssetExecutionContext, config: CanvasConfig, canvas_users_raw: Dict[str, Any]) -> Dict[
    str, Any]:
    """Save users data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_users_raw["data"]
    record_count = canvas_users_raw["record_count"]
    table_name = "canvas_users"

    logger.info(f"Saving {record_count} users records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            # Normalize data to handle nested objects
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)

            # Prepare DataFrame for database insertion
            df_prepared = prepare_dataframe_for_db(df)

            # Save to database with specified load mode
            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} users records to {table_name}")

            return {
                "endpoint_name": "Users",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for users")
            return {
                "endpoint_name": "Users",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save users data to database: {str(e)}")
        raise


@asset(deps=[canvas_quizzes_raw], description="Save quizzes data to database", kinds={"postgres"})
def canvas_quizzes(context: AssetExecutionContext, config: CanvasConfig, canvas_quizzes_raw: Dict[str, Any]) -> Dict[
    str, Any]:
    """Save quizzes data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_quizzes_raw["data"]
    record_count = canvas_quizzes_raw["record_count"]
    table_name = "canvas_quizzes"

    logger.info(f"Saving {record_count} quizzes records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} quizzes records to {table_name}")

            return {
                "endpoint_name": "Quizzes",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for quizzes")
            return {
                "endpoint_name": "Quizzes",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save quizzes data to database: {str(e)}")
        raise


@asset(deps=[canvas_quiz_submissions_raw], description="Save quiz submissions to database", kinds={"postgres"})
def canvas_quiz_submissions(context: AssetExecutionContext, config: CanvasConfig,
                            canvas_quiz_submissions_raw: Dict[str, Any]) -> Dict[str, Any]:
    """Save quiz submissions data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_quiz_submissions_raw["data"]
    record_count = canvas_quiz_submissions_raw["record_count"]
    table_name = "canvas_quiz_submissions"

    logger.info(
        f"Saving {record_count} quiz submissions records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} quiz submissions records to {table_name}")

            return {
                "endpoint_name": "Quiz Submissions",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for quiz submissions")
            return {
                "endpoint_name": "Quiz Submissions",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save quiz submissions data to database: {str(e)}")
        raise


@asset(deps=[canvas_assignments_raw], description="Save assignments to database", kinds={"postgres"})
def canvas_assignments(context: AssetExecutionContext, config: CanvasConfig, canvas_assignments_raw: Dict[str, Any]) -> \
        Dict[str, Any]:
    """Save assignments data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_assignments_raw["data"]
    record_count = canvas_assignments_raw["record_count"]
    table_name = "canvas_assignments"

    logger.info(f"Saving {record_count} assignments records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} assignments records to {table_name}")

            return {
                "endpoint_name": "Assignments",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for assignments")
            return {
                "endpoint_name": "Assignments",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save assignments data to database: {str(e)}")
        raise


@asset(deps=[canvas_assignment_submissions_raw],
       description="Save assignment submissions to database", kinds={"postgres"})
def canvas_assignment_submissions(context: AssetExecutionContext, config: CanvasConfig,
                                  canvas_assignment_submissions_raw: Dict[str, Any]) -> Dict[str, Any]:
    """Save assignment submissions data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_assignment_submissions_raw["data"]
    record_count = canvas_assignment_submissions_raw["record_count"]
    table_name = "canvas_assignment_submissions"

    logger.info(
        f"Saving {record_count} assignment submissions records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} assignment submissions records to {table_name}")

            return {
                "endpoint_name": "Assignment Submissions",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for assignment submissions")
            return {
                "endpoint_name": "Assignment Submissions",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save assignment submissions data to database: {str(e)}")
        raise


@asset(deps=[canvas_courses_raw], description="Save courses to database", kinds={"postgres"})
def canvas_courses(context: AssetExecutionContext, config: CanvasConfig, canvas_courses_raw: Dict[str, Any]) -> Dict[
    str, Any]:
    """Save courses data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_courses_raw["data"]
    record_count = canvas_courses_raw["record_count"]
    table_name = "canvas_courses"

    logger.info(f"Saving {record_count} courses records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} courses records to {table_name}")

            return {
                "endpoint_name": "Courses",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for courses")
            return {
                "endpoint_name": "Courses",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save courses data to database: {str(e)}")
        raise


@asset(deps=[canvas_course_enrollment_raw], description="Save course enrollment to database", kinds={"postgres"})
def canvas_course_enrollment(context: AssetExecutionContext, config: CanvasConfig,
                             canvas_course_enrollment_raw: Dict[str, Any]) -> Dict[str, Any]:
    """Save course enrollment data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_course_enrollment_raw["data"]
    record_count = canvas_course_enrollment_raw["record_count"]
    table_name = "canvas_course_enrollment"

    logger.info(
        f"Saving {record_count} course enrollment records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} course enrollment records to {table_name}")

            return {
                "endpoint_name": "Course Enrollment",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for course enrollment")
            return {
                "endpoint_name": "Course Enrollment",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save course enrollment data to database: {str(e)}")
        raise


@asset(deps=[canvas_discussions_raw], description="Save discussions to database", kinds={"postgres"})
def canvas_discussions(context: AssetExecutionContext, config: CanvasConfig, canvas_discussions_raw: Dict[str, Any]) -> \
        Dict[str, Any]:
    """Save discussions data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_discussions_raw["data"]
    record_count = canvas_discussions_raw["record_count"]
    table_name = "canvas_discussions"

    logger.info(f"Saving {record_count} discussions records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} discussions records to {table_name}")

            return {
                "endpoint_name": "Discussions",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for discussions")
            return {
                "endpoint_name": "Discussions",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save discussions data to database: {str(e)}")
        raise


@asset(deps=[canvas_discussion_entries_raw],
       description="Save discussion entries to database", kinds={"postgres"})
def canvas_discussion_entries(context: AssetExecutionContext, config: CanvasConfig,
                              canvas_discussion_entries_raw: Dict[str, Any]) -> Dict[str, Any]:
    """Save discussion entries data to PostgreSQL database"""
    logger = get_dagster_logger()
    data = canvas_discussion_entries_raw["data"]
    record_count = canvas_discussion_entries_raw["record_count"]
    table_name = "canvas_discussion_entries"

    logger.info(
        f"Saving {record_count} discussion entries records to database table: {table_name} (mode: {config.load_mode})")

    try:
        engine = create_engine(get_db_connection_string())

        if isinstance(data, list) and len(data) > 0:
            normalized_data = normalize_json_data(data)
            df = pd.DataFrame(normalized_data)
            df_prepared = prepare_dataframe_for_db(df)

            df_prepared.to_sql(table_name, engine, if_exists=config.load_mode, index=False, method='multi')

            logger.info(f"Successfully saved {len(df_prepared)} discussion entries records to {table_name}")

            return {
                "endpoint_name": "Discussion Entries",
                "table_name": table_name,
                "record_count": len(df_prepared),
                "load_mode": config.load_mode,
                "status": "saved"
            }
        else:
            logger.warning("No data to save for discussion entries")
            return {
                "endpoint_name": "Discussion Entries",
                "table_name": table_name,
                "record_count": 0,
                "load_mode": config.load_mode,
                "status": "no_data"
            }

    except Exception as e:
        logger.error(f"Failed to save discussion entries data to database: {str(e)}")
        raise

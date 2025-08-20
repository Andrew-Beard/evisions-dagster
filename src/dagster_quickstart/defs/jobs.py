
from dagster import define_asset_job

from .assets.postgres_assets import (
    canvas_users,
    canvas_quizzes,
    canvas_quiz_submissions,
    canvas_assignments,
    canvas_assignment_submissions,
    canvas_courses,
    canvas_course_enrollment,
    canvas_discussions,
    canvas_discussion_entries,
)
from .assets.canvas_lms import (
    canvas_users_raw,
    canvas_quizzes_raw,
    canvas_quiz_submissions_raw,
    canvas_assignments_raw,
    canvas_assignment_submissions_raw,
    canvas_courses_raw,
    canvas_course_enrollment_raw,
    canvas_discussions_raw,
    canvas_discussion_entries_raw,
)
from .assets.summary import canvas_extraction_summary

# Define the job that will run all assets
canvas_extraction_job = define_asset_job(
    name="canvas_data_extraction_job",
    selection=[
        canvas_users_raw,
        canvas_quizzes_raw,
        canvas_quiz_submissions_raw,
        canvas_assignments_raw,
        canvas_assignment_submissions_raw,
        canvas_courses_raw,
        canvas_course_enrollment_raw,
        canvas_discussions_raw,
        canvas_discussion_entries_raw,
        canvas_users,
        canvas_quizzes,
        canvas_quiz_submissions,
        canvas_assignments,
        canvas_assignment_submissions,
        canvas_courses,
        canvas_course_enrollment,
        canvas_discussions,
        canvas_discussion_entries
    ],
    description="Extract data from Canvas API and save to PostgreSQL database"
)


from dagster import ScheduleDefinition, DefaultScheduleStatus

from .jobs import canvas_extraction_job

# Define schedule for the job (runs daily at 2 AM)
canvas_extraction_schedule = ScheduleDefinition(
    job=canvas_extraction_job,
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    default_status=DefaultScheduleStatus.STOPPED
)

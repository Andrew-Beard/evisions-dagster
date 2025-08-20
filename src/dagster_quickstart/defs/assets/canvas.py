
from dagster import AssetKey, SourceAsset

canvas_api = SourceAsset(
    key=AssetKey("canvas_lms_source"),
    description="The Canvas LMS data source, accessible via an API client.",
)

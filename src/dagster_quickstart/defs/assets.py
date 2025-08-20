from dagster import load_assets_from_modules

from . import assets

canvas_assets = load_assets_from_modules([assets])
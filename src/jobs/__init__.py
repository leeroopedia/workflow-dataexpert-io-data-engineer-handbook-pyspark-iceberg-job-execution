"""PySpark transformation jobs for Iceberg tables.

Each job follows the same pattern:
1. Register an input DataFrame as a temporary SQL view
2. Execute a SQL transformation query via spark.sql()
3. Return the transformed DataFrame
"""

from src.jobs.players_scd_job import do_player_scd_transformation
from src.jobs.monthly_user_site_hits_job import do_monthly_user_site_hits_transformation
from src.jobs.team_vertex_job import do_team_vertex_transformation

__all__ = [
    "do_player_scd_transformation",
    "do_monthly_user_site_hits_transformation",
    "do_team_vertex_transformation",
]

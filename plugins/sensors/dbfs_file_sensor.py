"""
Custom DBFS File Sensor
=======================
Waits for files to appear in Databricks File System.

Demonstrates: Custom Airflow Sensors, Poke mode vs Reschedule mode
"""

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults
from plugins.hooks.databricks_custom_hook import DatabricksCustomHook

import logging

logger = logging.getLogger(__name__)


class DBFSFileSensor(BaseSensorOperator):
    """
    Sensor that waits for a file or directory to exist in DBFS.

    :param dbfs_path: The DBFS path to check
    :param min_file_size: Minimum file size in bytes (0 = any size)
    :param databricks_conn_id: Databricks connection ID
    """

    template_fields = ("dbfs_path",)
    ui_color = "#f0e68c"

    @apply_defaults
    def __init__(
        self,
        dbfs_path,
        min_file_size=0,
        databricks_conn_id="databricks_default",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.dbfs_path = dbfs_path
        self.min_file_size = min_file_size
        self.databricks_conn_id = databricks_conn_id

    def poke(self, context):
        """Check if the file exists in DBFS."""
        hook = DatabricksCustomHook(
            databricks_conn_id=self.databricks_conn_id
        )

        logger.info(f"Checking DBFS path: {self.dbfs_path}")

        if not hook.dbfs_file_exists(self.dbfs_path):
            logger.info(f"File not found yet: {self.dbfs_path}")
            return False

        if self.min_file_size > 0:
            file_size = hook.dbfs_get_size(self.dbfs_path)
            if file_size < self.min_file_size:
                logger.info(
                    f"File exists but too small: {file_size} bytes "
                    f"(min: {self.min_file_size})"
                )
                return False

        logger.info(f"File found: {self.dbfs_path}")
        return True

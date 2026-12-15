"""Create the local Airflow administrator from environment, once."""

import os

from airflow.www.app import create_app


app = create_app()
with app.app_context():
    manager = app.appbuilder.sm
    username = os.environ["AIRFLOW_ADMIN_USER"]
    if not manager.find_user(username=username):
        if not manager.add_user(
            username=username, first_name="Local", last_name="Admin",
            email="admin@localhost", role=manager.find_role("Admin"),
            password=os.environ["AIRFLOW_ADMIN_PASSWORD"],
        ):
            raise RuntimeError("Failed to create Airflow administrator")

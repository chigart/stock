import json
import os
import subprocess


def main() -> None:
    required = (
        "AIRFLOW_ADMIN_USER",
        "AIRFLOW_ADMIN_PASSWORD",
        "AIRFLOW_ADMIN_EMAIL",
        "AIRFLOW_DB_NAME",
        "AIRFLOW_DB_USER",
        "AIRFLOW_DB_PASSWORD",
    )
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise RuntimeError(
            "Missing required Airflow configuration: " + ", ".join(missing)
        )
    subprocess.run(["airflow", "db", "migrate"], check=True)
    users = subprocess.run(
        ["airflow", "users", "list", "--output", "json"],
        check=True,
        capture_output=True,
        text=True,
    )
    existing_users = json.loads(users.stdout)
    username = os.environ["AIRFLOW_ADMIN_USER"]
    if not any(user.get("username") == username for user in existing_users):
        subprocess.run(
            [
                "airflow",
                "users",
                "create",
                "--username",
                username,
                "--password",
                os.environ["AIRFLOW_ADMIN_PASSWORD"],
                "--firstname",
                os.environ["AIRFLOW_ADMIN_FIRSTNAME"],
                "--lastname",
                os.environ["AIRFLOW_ADMIN_LASTNAME"],
                "--role",
                "Admin",
                "--email",
                os.environ["AIRFLOW_ADMIN_EMAIL"],
            ],
            check=True,
        )


if __name__ == "__main__":
    main()

"""Bootstrap a new admin with an interactive password, never command arguments."""
from getpass import getpass

from fastapi import HTTPException

from agent_platform.api.auth import Credentials, create_user
from agent_platform.storage import create_storage_engine


def main():
    try:
        credentials = Credentials(username=input("Username: "), password=getpass())
    except ValueError:
        raise SystemExit("Invalid username or password") from None
    engine = create_storage_engine()
    try:
        with engine.begin() as conn:
            user = create_user(conn, credentials, "admin")
        print(f"Created admin {user.id}")
    except HTTPException as error:
        raise SystemExit(error.detail) from None
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()

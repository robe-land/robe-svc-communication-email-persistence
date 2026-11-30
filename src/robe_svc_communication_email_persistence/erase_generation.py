from __future__ import annotations

import json
import sys

from robe_svc_communication_email_persistence.database import (
    DatabaseSettings,
    erase_account_generation,
)


def main() -> int:
    confirmation = sys.stdin.readline().rstrip("\r\n")
    account_generation_id = sys.stdin.readline().rstrip("\r\n")
    if confirmation != "ERASE" or not account_generation_id:
        raise RuntimeError("Provide ERASE and one account-generation ID on separate input lines.")
    settings = DatabaseSettings.from_environment("DATABASE_ERASURE_")
    erase_account_generation(settings, account_generation_id)
    print(json.dumps({"status": "erased"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

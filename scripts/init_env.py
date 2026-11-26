"""Create .env from .env.example with random secrets. Never overwrites."""
import secrets
from pathlib import Path

root = Path(__file__).resolve().parent.parent
target = root / ".env"
if target.exists():
    raise SystemExit(".env already exists; leaving it unchanged")
lines = [
    line.replace("=generate", f"={secrets.token_hex(24)}")
    for line in (root / ".env.example").read_text(encoding="utf-8").splitlines()
]
target.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
print("Created .env. Set SEC_USER_AGENT to enable Form D.")

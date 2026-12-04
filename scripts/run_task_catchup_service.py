"""Run the isolated 18081 gateway or its 18089 Cookie Keeper."""

import argparse
import os
from pathlib import Path
import sys

from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[1]
INSTANCE = ROOT / "secrets" / "task-catchup-18081"
PROFILE = INSTANCE / "auth-g12x8mpi" / "service.env"
SERVICES = {"gateway": ("main:app", "18081"), "keeper": ("cookie_keeper:app", "18089")}


def main() -> None:
	parser = argparse.ArgumentParser(description=__doc__)
	parser.add_argument("service", choices=SERVICES)
	parser.add_argument("--check", action="store_true", help="Validate the profile without starting a service")
	args = parser.parse_args()

	if not PROFILE.is_file():
		parser.error(f"missing service profile: {PROFILE}")
	profile = {key: value for key, value in dotenv_values(PROFILE).items() if value is not None}
	cache = PROFILE.parent / "cache"
	for key, expected, check in (
		("GEMINI_COOKIE_PATH", cache, Path.is_dir),
		("COOKIE_KEEPER_STATE_FILE", cache / "cookie_keeper_state.json", Path.is_file),
		("TASK_CATCHUP_DB", INSTANCE / "catchup.sqlite", Path.is_file),
	):
		value = Path(profile.get(key, ""))
		if not value.is_absolute() or value.resolve() != expected.resolve() or not check(value):
			parser.error(f"{key} must point to the existing instance path: {expected}")
	if not profile.get("COOKIE_SERVICE_URL"):
		parser.error("COOKIE_SERVICE_URL is required in the service profile")

	# An explicit instance profile wins over the parent shell and the app's .env.
	child_env = dict(os.environ, **profile)
	if args.check:
		print(f"{args.service}: profile verified for {cache.relative_to(ROOT)}")
		return
	app, port = SERVICES[args.service]
	os.chdir(ROOT)
	os.execve(sys.executable, [
		sys.executable, "-m", "uvicorn", app, "--host", "0.0.0.0", "--port", port,
		"--timeout-graceful-shutdown", "5",
	], child_env)


if __name__ == "__main__":
	main()

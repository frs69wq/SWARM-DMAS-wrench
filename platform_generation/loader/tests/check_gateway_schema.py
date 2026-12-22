"""Ensure malformed gateway zones and routes fail explicitly during loading."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    probe, loader, platform = sys.argv[1:]
    original = json.loads(Path(platform).read_text())
    cases = []

    def case(name, message, mutate):
        data = copy.deepcopy(original)
        mutate(data)
        cases.append((name, message, data))

    def gateway_routes(data):
        facility = data["facilities"][0]
        return [route for route in facility["routes"] if route["dst"] == facility["gateway_zone"]]

    def drop_gateway_route(data):
        data["facilities"][0]["routes"].remove(gateway_routes(data)[0])

    case("missing-gateway-route", "has no route to gateway zone", drop_gateway_route)
    case("gateway-zone-name-in-use", "is already used",
         lambda data: data["facilities"][0].update(gateway_zone=data["facilities"][0]["clusters"][0]["name"]))
    case("unknown-gateway-link", "Unknown link: 'missing'",
         lambda data: gateway_routes(data)[0]["links"].__setitem__(0, "missing"))
    case("unknown-gateway-zone", "Unknown zone: 'missing'",
         lambda data: gateway_routes(data)[0].update(dst="missing"))

    with tempfile.TemporaryDirectory(prefix="gateway-schema-", dir=Path.cwd()) as temporary:
        for name, message, data in cases:
            path = Path(temporary) / f"{name}.json"
            path.write_text(json.dumps(data))
            env = dict(os.environ, PLATFORM_CONFIG=str(path))
            result = subprocess.run([probe, loader, "audit"], env=env, capture_output=True,
                                    text=True, timeout=20)
            if result.returncode != 1 or message not in result.stderr:
                raise AssertionError((name, result.returncode, result.stderr))
            print(f"PASS: {name}")


if __name__ == "__main__":
    main()

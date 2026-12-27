"""Cross-project configuration contract through the production loader."""
import re
import tempfile
import unittest
from pathlib import Path

import yaml

from can2mqtt import build_lookup_tables, load_config

CORPUS = Path(__file__).parent / "yaml_contract" / "cases.tsv"


def read_cases():
    seen = set()
    for line in CORPUS.read_text(encoding="utf-8").splitlines():
        if line.startswith("#"):
            continue
        case_id, python, rust, reason, document = line.split("\t")
        if not case_id or case_id in seen or not reason or not document:
            raise ValueError(f"Invalid/duplicate YAML contract case: {case_id}")
        seen.add(case_id)
        # Parse both columns, even though only Python's behavior is executed here.
        for outcome in (python, rust):
            if outcome != "ERR":
                expected_lights(outcome)
        yield case_id, python, reason, document.replace(r"\n", "\n")
    if not seen:
        raise ValueError("Empty YAML contract")


def expected_lights(outcome):
    if not outcome.startswith("OK:"):
        raise ValueError(f"Invalid outcome: {outcome}")
    payload = outcome.removeprefix("OK:")
    pairs = []
    for entry in payload.split(";") if payload else []:
        name, address = entry.split("@")
        if not name.strip() or re.fullmatch(r"[0-9A-F]{4}", address) is None:
            raise ValueError(f"Invalid expected light: {entry}")
        pairs.append((name, address))
    return pairs


class TestYamlContract(unittest.TestCase):
    def test_shared_contract(self):
        for case_id, expected, reason, document in read_cases():
            with self.subTest(case=case_id, reason=reason), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "config.yaml"
                path.write_text(document, encoding="utf-8")
                if expected == "ERR":
                    with self.assertRaises((ValueError, yaml.YAMLError)):
                        load_config(path)
                    continue

                expected_pairs = expected_lights(expected)
                lights = load_config(path)
                self.assertEqual(
                    [(light["name"], light["address"]) for light in lights],
                    expected_pairs,
                )
                can_to_mqtt, mqtt_to_can = build_lookup_tables(lights)
                expected_can = {
                    (int(address[:2], 16), int(address[2:], 16)): f"dobiss/light/{address}/state"
                    for _, address in expected_pairs
                }
                self.assertEqual(can_to_mqtt, expected_can)
                self.assertEqual(
                    mqtt_to_can,
                    {f"{topic}/set": address for address, topic in expected_can.items()},
                )

    def test_base60_limit_applies_to_ignored_metadata(self):
        # 6.0.5 caps sexagesimal integers at 1000 places. Keeping the input
        # small and using metadata exercises the safe loader before app validation.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.yaml"
            for places in (1000, 1001):
                scalar = ":".join(["1"] * places)
                path.write_text(
                    f"- name: Lamp\n  address: '0100'\n  metadata: {scalar}\n",
                    encoding="utf-8",
                )
                with self.subTest(places=places):
                    if places == 1000:
                        lights = load_config(path)
                        self.assertEqual(lights[0]["metadata"], (60**places - 1) // 59)
                    else:
                        with self.assertRaises(yaml.constructor.ConstructorError):
                            load_config(path)

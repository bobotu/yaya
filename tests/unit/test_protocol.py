from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "custom_components"))

from yeelight_pro.protocol import (  # noqa: E402
    Node,
    ProtocolError,
    angle_to_slat_position,
    build_request,
    color_temp_kelvin_range,
    has_curtain_position,
    has_knob,
    has_slat_position,
    is_dream_curtain,
    parse_discovery_response,
    parse_events,
    parse_line,
    slat_position_to_angle,
)


class ProtocolTests(unittest.TestCase):
    def test_build_request_and_parse_line(self) -> None:
        payload = build_request("gateway_get.topology", request_id=7)
        self.assertTrue(payload.endswith(b"\r\n"))
        expected = {"version": "1.0", "id": 7, "method": "gateway_get.topology"}
        self.assertEqual(json.loads(payload), expected)
        self.assertEqual(parse_line(payload), expected)

        with self.assertRaises(ProtocolError):
            parse_line(b"not-json\r\n")
        with self.assertRaises(ProtocolError):
            parse_line(b"[]\r\n")

    def test_gateway_events_and_discovery_and_helpers(self) -> None:
        events = list(
            parse_events(
                {
                    "method": "gateway_post.event",
                    "nodes": [
                        {"id": 10, "nt": 2, "value": "knob.spin", "params": {"idx": 2, "free_spin": -3}},
                        {"id": 11, "nt": 2, "value": "panel.click", "params": {"key": 1, "count": 2}},
                    ],
                }
            )
        )
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0].event_type, "knob_spin")
        self.assertEqual(events[0].spin_direction, "counterclockwise")
        self.assertEqual(events[0].spin_mode, "free")
        self.assertEqual(events[1].key, 1)
        self.assertEqual(events[1].count, 2)

        gw = parse_discovery_response("pid:1\nmac:AA:BB\ndid:123\nip:192.168.1.10\n", host="192.168.1.10")
        self.assertEqual(gw.ip, "192.168.1.10")
        self.assertEqual(gw.pid, "1")

        self.assertEqual(color_temp_kelvin_range(198672), (1600, 8000))
        self.assertEqual(color_temp_kelvin_range(198666), (2700, 6500))
        self.assertEqual(angle_to_slat_position(90), 50)
        self.assertEqual(slat_position_to_angle(50), 90)
        self.assertTrue(has_knob(Node(id=1, nt=2, type=128, property_type=137)))
        self.assertFalse(has_knob(Node(id=1, nt=2, type=128, property_type=None)))
        self.assertTrue(is_dream_curtain(Node(id=1, nt=2, type=6, property_type=22)))
        self.assertFalse(is_dream_curtain(Node(id=1, nt=2, type=6, property_type=6)))
        self.assertFalse(has_curtain_position(Node(id=1, nt=2, type=6, params={"rs": 0})))
        self.assertTrue(has_curtain_position(Node(id=1, nt=2, type=6, params={"rs": 1})))
        self.assertFalse(has_slat_position(Node(id=1, nt=2, type=22, params={"trs": 0})))
        self.assertTrue(has_slat_position(Node(id=1, nt=2, type=22, params={"trs": 1})))


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from typing import Any

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "custom_components"))

from tests._in_memory_gateway import FixtureGateway, InMemoryGateway  # noqa: E402
from yeelight_pro.client import ClientState, YeelightProClient  # noqa: E402
from yeelight_pro.protocol import (  # noqa: E402
    ConnectionClosed,
    GatewayErrorResponse,
    MotorAction,
)


def _node_1_client_with_fixture(
    params: dict[str, Any],
    *,
    guard_margin: float = 4.0,
    reconcile_after_write: bool = True,
    set_prop_batch_delay: float = 0.0,
    light_batch_delay_step_ms: int = 75,
    on_set_prop: Any = None,
) -> tuple[FixtureGateway, YeelightProClient]:
    fixture = {
        "nodes": [{"id": 1, "nt": 2, "type": 3, "name": "Light", "params": dict(params)}],
        "groups": [],
        "rooms": [],
    }
    gw = FixtureGateway(fixture, on_set_prop=on_set_prop)
    client = YeelightProClient(
        "fake",
        guard_margin=guard_margin,
        reconcile_after_write=reconcile_after_write,
        set_prop_batch_delay=set_prop_batch_delay,
        light_batch_delay_step_ms=light_batch_delay_step_ms,
        open_connection=gw.open_connection,
    )
    return gw, client


class ClientBehaviorTests(unittest.IsolatedAsyncioTestCase):
    async def test_sync_completes_via_push_including_offline_nodes_and_emits_changes_only_after_ready(self) -> None:
        states: list[ClientState] = []
        nodes_emits: list[Any] = []
        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 100, "nt": 2, "type": 3, "n": "Online", "o": True, "params": {"p": True, "l": 40}},
                    {"id": 101, "nt": 2, "type": 3, "n": "Offline", "o": False, "params": {"p": False}},
                ],
                "groups": [],
                "rooms": [{"id": 1, "n": "Studio"}],
            }
        )
        client = YeelightProClient("fake", full_prop_timeout=1.0, open_connection=gw.open_connection)
        client.on_state_change(lambda state, _err: states.append(state))
        client.on_nodes_change(lambda changes: nodes_emits.append(changes))

        await client.connect()
        await client.sync(include_groups=True, include_rooms=True)

        self.assertEqual(client.state, ClientState.READY)
        self.assertEqual(client.last_full_sync_source, "push")
        self.assertEqual(states, [ClientState.SYNCING, ClientState.READY])
        self.assertNotIn("gateway_get.node", [req["method"] for req in gw.requests])
        self.assertEqual(nodes_emits, [])
        self.assertIs(client.node(101).online, False)
        self.assertEqual(client.room_name(1), "Studio")

        # After READY, a delta push emits on_nodes_change with the updated state.
        gw.push_prop([{"id": 100, "nt": 2, "params": {"l": 60}}])
        await asyncio.sleep(0.01)

        self.assertEqual(len(nodes_emits), 1)
        self.assertEqual(nodes_emits[0][0].after.params["l"], 60)
        await client.close()

    async def test_partial_prop_push_falls_back_to_polling_both_nodes_and_mesh_groups(self) -> None:
        fixture = {
            "nodes": [
                {"id": 100, "nt": 2, "type": 3, "params": {"p": True}},
                {"id": 200, "nt": 4, "type": 3},
            ],
            "groups": [{"id": 200, "nt": 4, "o": True, "params": {"p": False}}],
        }
        gw = FixtureGateway(fixture, auto_prop_on_topology=False)
        client = YeelightProClient("fake", full_prop_timeout=0.05, open_connection=gw.open_connection)

        await client.connect()
        await client.sync()

        methods = [req["method"] for req in gw.requests]
        self.assertEqual(client.last_full_sync_source, "poll")
        self.assertIn("gateway_get.node", methods)
        self.assertIn("gateway_get.group", methods)
        self.assertIs(client.node(100).params["p"], True)
        self.assertIs(client.node(200).params["p"], False)
        await client.close()

    async def test_sync_gateway_error_disconnects_cleanly(self) -> None:
        def handler(gw: InMemoryGateway, req: dict[str, Any]) -> None:
            if req["method"] == "gateway_get.topology":
                gw.send_json(
                    {
                        "id": req["id"],
                        "method": "gateway_post.topology",
                        "nodes": [{"id": 100, "nt": 2, "type": 3}],
                    }
                )
                gw.send_json(
                    {
                        "id": 2,
                        "method": "gateway_post.prop",
                        "nodes": [{"id": 100, "nt": 2, "o": True, "params": {"p": True}}],
                    }
                )
            elif req["method"] == "gateway_get.group":
                gw.send_json({"id": req["id"], "result": "error", "data": "group failed"})

        gw = InMemoryGateway(handler)
        client = YeelightProClient("fake", full_prop_timeout=0.5, open_connection=gw.open_connection)
        await client.connect()
        with self.assertRaises(GatewayErrorResponse):
            await client.sync(include_groups=True)

        self.assertEqual(client.state, ClientState.DISCONNECTED)
        self.assertFalse(client.is_connected)
        await client.close()

    async def test_close_while_syncing_fails_sync_caller_immediately(self) -> None:
        gw = FixtureGateway({"nodes": [{"id": 100, "nt": 2, "type": 3}]}, auto_prop_on_topology=False)
        client = YeelightProClient("fake", full_prop_timeout=10.0, open_connection=gw.open_connection)
        await client.connect()
        sync_task = asyncio.create_task(client.sync())
        await asyncio.sleep(0.02)
        self.assertEqual(client.state, ClientState.SYNCING)

        await client.close()
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(sync_task, timeout=1.0)
        self.assertEqual(client.state, ClientState.CLOSED)

    async def test_push_with_colliding_id_does_not_hijack_rpc_and_arrives_before_slow_rpc(self) -> None:
        timeline: list[str] = []

        def handler(gw: InMemoryGateway, req: dict[str, Any]) -> None:
            if req["method"] == "gateway_get.topology":
                gw.send_json(
                    {
                        "id": req["id"],
                        "method": "gateway_post.topology",
                        "nodes": [{"id": 100, "nt": 2, "type": 3, "params": {"p": False, "l": 10}}],
                    }
                )
                gw.send_json(
                    {
                        "method": "gateway_post.prop",
                        "nodes": [{"id": 100, "nt": 2, "o": True, "params": {"p": False, "l": 10}}],
                    }
                )
            elif req["method"] == "gateway_get.group":
                gw.send_json({"id": req["id"], "groups": []})
            elif req["method"] == "gateway_get.node":
                gw.send_json(
                    {
                        "id": req["id"],
                        "method": "gateway_post.prop",
                        "nodes": [{"id": 100, "params": {"l": 77}}],
                    }
                )
                gw.send_json(
                    {
                        "id": req["id"],
                        "method": "gateway_post.event",
                        "nodes": [{"id": 10, "nt": 2, "value": "panel.click", "params": {"key": 1}}],
                    }
                )

                async def delayed_reply() -> None:
                    await asyncio.sleep(0.03)
                    gw.send_json({"id": req["id"], "nodes": [{"id": 100, "params": {"p": True}}]})

                asyncio.create_task(delayed_reply())

        gw = InMemoryGateway(handler)
        client = YeelightProClient("fake", request_timeout=1.0, open_connection=gw.open_connection)
        await client.connect()
        await client.sync()

        client.on_nodes_change(lambda _changes: timeline.append("prop_push"))
        client.on_event(lambda _event: timeline.append("event_push"))

        resp = await client.get_node(100)
        timeline.append("rpc_done")

        self.assertEqual(resp["nodes"], [{"id": 100, "params": {"p": True}}])
        self.assertEqual(timeline, ["prop_push", "event_push", "rpc_done"])
        self.assertEqual(client.node(100).params["l"], 77)
        await client.close()

    async def test_sparse_topology_push_preserves_learned_metadata_and_keeps_ready(self) -> None:
        topo_events: list[str] = []
        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 63536656, "nt": 2, "pid": 8391425, "type": 128, "ch_num": 4, "roomid": 268932, "n": "旋钮"},
                    {"id": 63230158, "nt": 2, "pid": 1443840, "type": 6, "roomid": 236909, "n": "梦幻帘"},
                ],
                "groups": [],
            },
            auto_prop_on_topology=False,
        )
        client = YeelightProClient("fake", open_connection=gw.open_connection)
        client.on_topology_change(lambda: topo_events.append("topo"))

        await client.connect()
        sync_task = asyncio.create_task(client.sync(include_groups=False))
        await asyncio.sleep(0.01)
        gw.push_prop(
            [
                {"id": 63536656, "nt": 2, "pt": 137, "o": True, "params": {}},
                {"id": 63230158, "nt": 2, "pt": 22, "o": True, "params": {"cp": 20, "tp": 20, "rs": 1, "cra": 180}},
            ]
        )
        await sync_task

        # Unsolicited sparse topology push omits pt/o/params and introduces node 2.
        gw.push_topology(
            [
                {"id": 63536656, "nt": 2, "type": 128, "ch_num": 4, "roomid": 268932, "n": "旋钮"},
                {"id": 2, "nt": 2, "type": 3, "n": "Added"},
            ]
        )
        await asyncio.sleep(0.01)

        self.assertEqual(client.state, ClientState.READY)
        self.assertEqual(client.node(63536656).property_type, 137)
        self.assertIs(client.node(63536656).online, True)
        self.assertEqual(client.node(63536656).room_id, 268932)
        self.assertEqual(client.node(63230158).property_type, 22)
        self.assertEqual(client.node(63230158).params["cp"], 20)
        self.assertIsNotNone(client.node(2))
        self.assertEqual(len(topo_events), 2)
        await client.close()

    async def test_connect_network_error_propagates_and_records_disconnect_error(self) -> None:
        async def failing_open(host: str, port: int, *, limit: int) -> Any:
            raise OSError("network unreachable")

        client = YeelightProClient("fake", open_connection=failing_open)
        with self.assertRaises(OSError):
            await client.connect()
        self.assertIsInstance(client.last_disconnect_error, OSError)
        await client.close()

    async def test_second_dim_command_refreshes_implicit_power_window(self) -> None:
        changes_seen: list[dict[str, Any]] = []
        gw, client = _node_1_client_with_fixture({"p": False, "l": 10}, guard_margin=0.08, set_prop_batch_delay=0.0)
        await client.connect()
        await client.sync(include_groups=False)
        client.on_nodes_change(lambda changes: changes_seen.extend(dict(c.after.params) for c in changes))

        await client.set_node_props(1, {"p": True, "l": 80})
        gw.push_prop([{"id": 1, "params": {"p": False, "l": 40}}])
        await asyncio.sleep(0.05)
        self.assertEqual(client.node(1).params, {"p": True, "l": 80})

        await client.set_node_props(1, {"l": 10})
        await asyncio.sleep(0.05)

        # Past the first 0.08s guard (0.05 + 0.05 = 0.10s), stale echo is still suppressed by the refreshed guard.
        gw.push_prop([{"id": 1, "params": {"p": False}}])
        await asyncio.sleep(0.01)
        self.assertEqual(client.node(1).params, {"p": True, "l": 10})

        # Once the refreshed guard ends without confirmation, post-write reconcile settles to gateway cache (p=False).
        await asyncio.sleep(0.08)
        self.assertEqual(client.node(1).params, {"p": False, "l": 10})
        self.assertEqual(changes_seen[-1], {"p": False, "l": 10})
        self.assertIn("gateway_get.node", [req["method"] for req in gw.requests])
        await client.close()

    async def test_lossy_push_converged_in_gateway_cache_never_bounces_on_reconcile(self) -> None:
        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 1, "nt": 2, "type": 3, "o": True, "params": {"p": True, "l": 50}},
                    {"id": 200, "nt": 4, "type": 3, "o": True, "params": {"p": True, "l": 50}},
                ],
                "groups": [{"id": 200, "nt": 4, "o": True, "params": {"p": True, "l": 50}}],
                "rooms": [],
            }
        )
        client = YeelightProClient(
            "fake",
            guard_margin=0.05,
            set_prop_batch_delay=0.0,
            open_connection=gw.open_connection,
        )
        await client.connect()
        await client.sync(include_groups=True)

        events: list[tuple[Any, bool | None]] = []
        client.on_nodes_change(lambda changes: events.extend((c.id, c.after.params.get("p")) for c in changes))

        await client.set_node_props(1, {"p": False}, nt=2)
        await client.set_node_props(200, {"p": False}, nt=4)
        # Gateway RAM cache converged without emitting any gateway_post.prop push.
        gw.fixture["nodes"][0]["params"]["p"] = False
        gw.fixture["groups"][0]["params"]["p"] = False

        await asyncio.sleep(0.09)
        self.assertIs(client.node(1).params["p"], False)
        self.assertIs(client.node(200).params["p"], False)
        self.assertEqual(events, [(1, False), (200, False)])
        self.assertIn("gateway_get.node", [req["method"] for req in gw.requests])
        self.assertIn("gateway_get.group", [req["method"] for req in gw.requests])
        await client.close()

    async def test_confirmed_writes_skip_post_write_reconcile(self) -> None:
        gw, client = _node_1_client_with_fixture({"p": False, "l": 10}, guard_margin=0.05, set_prop_batch_delay=0.0)
        await client.connect()
        await client.sync(include_groups=False)
        gw.requests.clear()

        await client.set_node_props(1, {"p": True, "l": 80})
        gw.push_prop([{"id": 1, "params": {"p": True, "l": 80}}])
        await asyncio.sleep(0.09)

        self.assertEqual([req["method"] for req in gw.requests], ["gateway_set.prop"])
        self.assertTrue(client.guard.is_empty(now=asyncio.get_running_loop().time()))
        await client.close()

    async def test_reconcile_properties_reconciles_nodes_and_groups_while_respecting_active_guard(self) -> None:
        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 1, "nt": 2, "type": 3, "o": True, "params": {"p": True, "l": 10}},
                    {"id": 200, "nt": 4, "type": 3, "o": True, "params": {"p": True, "l": 40}},
                ],
                "groups": [{"id": 200, "nt": 4, "o": True, "params": {"p": True, "l": 40}}],
                "rooms": [],
            },
            auto_prop_on_topology=False,
        )
        client = YeelightProClient(
            "fake",
            guard_margin=0.15,
            reconcile_after_write=False,
            set_prop_batch_delay=0.0,
            open_connection=gw.open_connection,
        )
        await client.connect()
        await client.sync(include_groups=True)

        await client.set_node_props(1, {"l": 90})
        gw.fixture["groups"][0]["params"]["p"] = False

        await client.reconcile_properties(include_groups=True)
        self.assertEqual(client.node(1).params["l"], 90)
        self.assertIs(client.node(200).params["p"], False)

        await asyncio.sleep(0.18)
        await client.reconcile_properties(include_groups=True)
        self.assertEqual(client.node(1).params["l"], 10)
        await client.close()

    async def test_delta_push_clears_brightness_without_holding_already_on_power(self) -> None:
        gw, client = _node_1_client_with_fixture({"p": True, "l": 45})
        await client.connect()
        await client.sync(include_groups=False)

        await client.set_node_props(1, {"l": 50})
        gw.push_prop([{"id": 1, "params": {"l": 50}}])
        gw.push_prop([{"id": 1, "params": {"p": False}}])
        await asyncio.sleep(0.01)

        self.assertEqual(client.node(1).params, {"p": False, "l": 50})
        await client.close()

    async def test_external_power_off_after_partial_match_is_never_hidden(self) -> None:
        gw, client = _node_1_client_with_fixture({"p": False, "l": 10})
        await client.connect()
        await client.sync(include_groups=False)

        await client.set_node_props(1, {"p": True, "l": 80})
        gw.push_prop([{"id": 1, "params": {"p": True, "l": 10}}])
        gw.push_prop([{"id": 1, "params": {"p": False, "l": 10}}])
        await asyncio.sleep(0.01)

        self.assertIs(client.node(1).params["p"], False)
        self.assertEqual(client.node(1).params["l"], 80)

        gw.push_prop([{"id": 1, "params": {"l": 80}}])
        await asyncio.sleep(0.01)
        self.assertEqual(client.node(1).params, {"p": False, "l": 80})
        await client.close()

    async def test_failed_second_write_preserves_prior_acknowledged_state(self) -> None:
        fail_next = False

        def on_set_prop(gw: FixtureGateway, req: dict[str, Any]) -> bool:
            if fail_next:
                gw.send_json({"id": req["id"], "result": "error", "data": "busy"})
                return True
            return False

        gw, client = _node_1_client_with_fixture({"p": False, "l": 10}, on_set_prop=on_set_prop)
        await client.connect()
        await client.sync(include_groups=False)

        await client.set_node_props(1, {"p": True, "l": 80})
        self.assertEqual(client.node(1).params, {"p": True, "l": 80})

        fail_next = True
        with self.assertRaises(GatewayErrorResponse):
            await client.set_node_props(1, {"p": False})

        self.assertEqual(client.node(1).params, {"p": True, "l": 80})
        await client.close()

    async def test_pause_and_move_execute_separately_in_fifo_order_and_pause_clears_target(self) -> None:
        gw = FixtureGateway(
            {
                "nodes": [{"id": 10, "nt": 2, "type": 6, "params": {"cp": 0, "tp": 0, "rs": 1}}],
                "groups": [],
            }
        )
        client = YeelightProClient("fake", set_prop_batch_delay=0.0, open_connection=gw.open_connection)
        await client.connect()
        await client.sync(include_groups=False)

        await client.set_node_props(10, {"tp": 100})
        self.assertEqual(client.node(10).params["tp"], 100)
        gw.push_prop([{"id": 10, "params": {"cp": 45}}])
        await asyncio.sleep(0.01)
        await client.motor_adjust(10, MotorAction.PAUSE)
        self.assertEqual(client.node(10).params["tp"], 45)

        await client.close()

        gw2 = FixtureGateway({"nodes": [{"id": 10, "nt": 2, "type": 6, "params": {"cp": 0, "tp": 0}}], "groups": []})
        client2 = YeelightProClient("fake", set_prop_batch_delay=0.03, open_connection=gw2.open_connection)
        await client2.connect()
        await client2.sync(include_groups=False)

        t1 = asyncio.create_task(client2.motor_adjust(10, MotorAction.PAUSE))
        t2 = asyncio.create_task(client2.set_node_props(10, {"tp": 80}))
        await asyncio.gather(t1, t2)

        self.assertEqual(len(gw2.set_prop_requests), 2)
        self.assertEqual(gw2.set_prop_requests[0]["nodes"][0]["action"]["motorAdjust"]["type"], "pause")
        self.assertEqual(gw2.set_prop_requests[1]["nodes"][0]["set"], {"tp": 80})
        await client2.close()

    async def test_multi_light_batch_applies_delay_compensation_and_disconnect_fails_inflight_callers(self) -> None:
        in_flight = asyncio.Event()

        def on_set_prop(_gw: FixtureGateway, _req: dict[str, Any]) -> bool:
            in_flight.set()
            return True  # withhold reply until gateway drops connection

        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 1, "nt": 2, "type": 3, "params": {"p": False}},
                    {"id": 2, "nt": 2, "type": 3, "params": {"p": False}},
                ],
                "groups": [],
            },
            on_set_prop=on_set_prop,
        )
        client = YeelightProClient(
            "fake",
            set_prop_batch_delay=0.02,
            light_batch_delay_step_ms=75,
            open_connection=gw.open_connection,
        )
        await client.connect()
        await client.sync(include_groups=False)

        t1 = asyncio.create_task(client.set_node_props(1, {"p": True}, duration=500))
        t2 = asyncio.create_task(client.set_node_props(2, {"p": True}, duration=500))
        await asyncio.wait_for(in_flight.wait(), timeout=1.0)

        self.assertEqual(len(gw.set_prop_requests), 1)
        self.assertEqual([item["delay"] for item in gw.set_prop_requests[0]["nodes"]], [75, 0])

        gw.drop_connection()
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(t1, timeout=1.0)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(t2, timeout=1.0)
        self.assertEqual(client.state, ClientState.DISCONNECTED)
        await client.close()

    async def test_fixture_gateway_supports_full_client_workflow(self) -> None:
        gw = FixtureGateway(
            {
                "nodes": [
                    {"id": 1, "nt": 2, "type": 3, "roomId": "r1", "params": {"p": False}},
                    {"id": 99, "nt": 4, "type": 3, "o": True, "params": {"p": True}},
                ],
                "groups": [{"id": "g-1", "nt": 4, "type": 3, "nodes": [1]}],
                "rooms": [{"id": "r1", "n": "Studio"}],
            }
        )
        client = YeelightProClient("192.168.2.224", open_connection=gw.open_connection)
        await client.connect()
        await client.sync(include_groups=True, include_rooms=True)
        await client.set_node_props(1, {"p": True})

        self.assertEqual(gw.connected_endpoints, [("192.168.2.224", 65443)])
        self.assertEqual(client.state, ClientState.READY)
        self.assertEqual(client.room_name("r1"), "Studio")
        self.assertIs(client.node(1).params["p"], True)
        self.assertIs(client.node(99).params["p"], True)
        self.assertEqual(client.diagnostics()["snapshot"]["groups"], 1)
        await client.close()


if __name__ == "__main__":
    unittest.main()

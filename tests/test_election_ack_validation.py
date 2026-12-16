import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from arquitetura import ReplicaDescriptor, RingNodeInfo, RingTopology
from descoberta import discover_frontend_forever
from processamento import ClientState
from protocolo import TYPE_REPLICA_REGISTER, TYPE_SUM_REQUEST, decode_message
from servidor import FrontendServer, ReplicaManagerNode


class ElectionAckValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.node = object.__new__(ReplicaManagerNode)
        self.target = RingNodeInfo("rm-target", "192.0.2.10", 51000)
        self.node.ring = RingTopology(
            self_info=RingNodeInfo("rm-local", "192.0.2.20", 52000),
            pending_target=self.target,
            origin_id="rm-local",
        )
        self.node._hop_seq = 7

    def test_ack_from_another_node_does_not_clear_pending_hop(self) -> None:
        self.node._handle_election_ack(
            {
                "sender_id": "rm-other",
                "origin_id": "rm-local",
                "hop_index": 7,
            },
            ("192.0.2.11", 51001),
        )

        self.assertIs(self.node.ring.pending_target, self.target)

    def test_ack_for_another_election_does_not_clear_pending_hop(self) -> None:
        self.node._handle_election_ack(
            {
                "sender_id": "rm-target",
                "origin_id": "rm-other",
                "hop_index": 7,
            },
            ("192.0.2.10", 51000),
        )

        self.assertIs(self.node.ring.pending_target, self.target)

    def test_matching_ack_clears_pending_hop(self) -> None:
        self.node.ring.hop_retries = 1
        self.node._handle_election_ack(
            {
                "sender_id": "rm-target",
                "origin_id": "rm-local",
                "hop_index": 7,
            },
            ("192.0.2.10", 51000),
        )

        self.assertIsNone(self.node.ring.pending_target)
        self.assertEqual(self.node.ring.hop_retries, 0)

    def test_election_from_previous_frontend_is_ignored(self) -> None:
        self.node.node_id = "rm-local"
        self.node.frontend_id = "leader-current"
        self.node.frontend_addr = ("192.0.2.50", 4000)
        self.node.ring.election_active = False
        self.node._dead_in_election = set()
        self.node.sock = Mock()
        self.node._rm_log = Mock()

        self.node._handle_election_msg(
            {
                "sender_id": "rm-other",
                "candidate_id": "rm-other",
                "candidate_ip": "192.0.2.11",
                "candidate_port": 51001,
                "origin_id": "rm-other",
                "hop_index": 1,
                "failed_frontend_id": "leader-previous",
            },
            ("192.0.2.11", 51001),
        )

        self.assertFalse(self.node.ring.election_active)
        self.assertEqual(self.node.sock.sendto.call_count, 2)

    def test_timeout_does_not_elect_unresponsive_candidate(self) -> None:
        self.node.node_id = "rm-local"
        self.node._dead_in_election = set()
        self.node.ring.members = [self.node.ring.self_info, self.target]
        self.node.ring.election_active = True
        self.node.ring.candidate = self.target
        self.node.ring.origin_id = self.target.node_id
        self.node.ring.ack_deadline = 0
        self.node.ring.hop_retries = 1
        self.node._rm_log = Mock()
        self.node._announce_coordinator = Mock()

        self.node._check_election_ack_timeout(now=1)

        self.node._announce_coordinator.assert_called_once_with(
            self.node.ring.self_info
        )


class FrontendDispatchPriorityTests(unittest.TestCase):
    def test_control_message_dispatches_without_entering_request_pool(self) -> None:
        frontend = object.__new__(FrontendServer)
        frontend._dispatch_message = Mock()
        frontend._submit_sum_request = Mock()

        frontend._dispatch_received_message(
            {"type": TYPE_REPLICA_REGISTER},
            ("192.0.2.30", 53000),
        )

        frontend._dispatch_message.assert_called_once()
        frontend._submit_sum_request.assert_not_called()

    def test_sum_request_uses_request_pool(self) -> None:
        frontend = object.__new__(FrontendServer)
        frontend._dispatch_message = Mock()
        frontend._submit_sum_request = Mock()

        frontend._dispatch_received_message(
            {"type": TYPE_SUM_REQUEST},
            ("192.0.2.30", 53000),
        )

        frontend._submit_sum_request.assert_called_once()
        frontend._dispatch_message.assert_not_called()

    def test_saturated_request_pool_drops_request_instead_of_queueing(self) -> None:
        frontend = object.__new__(FrontendServer)
        frontend._request_slots = threading.BoundedSemaphore(1)
        frontend._request_slots.acquire()
        frontend._last_request_overload_log = 0.0
        frontend._fe_log = Mock()
        frontend._executor = Mock()

        frontend._submit_sum_request(
            {"type": TYPE_SUM_REQUEST},
            ("192.0.2.30", 53000),
        )

        frontend._executor.submit.assert_not_called()
        frontend._fe_log.assert_called_once()

    def test_repeated_registration_does_not_broadcast_unchanged_membership(self) -> None:
        frontend = FrontendServer(port=0, frontend_id="fe-test", host_ip="192.0.2.1")
        frontend.sock.close()
        frontend.sock = Mock()
        frontend._fe_log = Mock()
        frontend.broadcast_ring_members = Mock()
        register_message = {
            "node_id": "rm-test",
            "listen_port": 53000,
            "ring_port": 53000,
        }
        sender = ("192.0.2.2", 53000)
        try:
            frontend.process_replica_registration(register_message, sender)
            frontend.broadcast_ring_members.reset_mock()
            frontend._fe_log.reset_mock()

            frontend.process_replica_registration(register_message, sender)

            frontend.broadcast_ring_members.assert_not_called()
            frontend._fe_log.assert_not_called()
            self.assertEqual(frontend.sock.sendto.call_count, 2)
        finally:
            frontend._executor.shutdown(wait=True)

    def test_large_snapshot_still_responds_to_known_replica(self) -> None:
        frontend = FrontendServer(port=0, frontend_id="fe-test", host_ip="192.0.2.1")
        frontend.sock.close()
        frontend.sock = Mock()
        frontend._fe_log = Mock()
        frontend.broadcast_ring_members = Mock()
        frontend.registered_replicas["rm-known"] = ReplicaDescriptor(
            node_id="rm-known",
            host="192.0.2.2",
            port=53000,
            ring_port=53000,
        )
        frontend.processor.clients = {
            f"client-{index}-" + ("x" * 100): ClientState(
                last_request_id=1,
                last_seq_id=1,
                last_num_reqs=1,
                last_total_sum=1,
            )
            for index in range(40)
        }
        try:
            frontend.process_replica_registration(
                {
                    "node_id": "rm-known",
                    "listen_port": 53000,
                    "ring_port": 53000,
                },
                ("192.0.2.2", 53000),
            )

            response = decode_message(frontend.sock.sendto.call_args.args[0])
            self.assertIsNotNone(response)
            self.assertTrue(response["accepted"])
            self.assertNotIn("clients", response["state_snapshot"])
            self.assertTrue(
                any(
                    "registration_snapshot_too_large" in call.args[0]
                    for call in frontend._fe_log.call_args_list
                )
            )
        finally:
            frontend._executor.shutdown(wait=True)


class DiscoveryRetryTests(unittest.TestCase):
    def test_discovery_retries_until_a_frontend_is_found(self) -> None:
        expected = (("192.0.2.40", 4000), "fe-current")
        with (
            patch(
                "descoberta.discover_frontend",
                side_effect=[RuntimeError("not found"), expected],
            ),
            patch("descoberta.time.sleep") as sleep,
        ):
            result = discover_frontend_forever(Mock(), 4000, "client-test")

        self.assertEqual(result, expected)
        sleep.assert_called_once()


if __name__ == "__main__":
    unittest.main()

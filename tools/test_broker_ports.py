import os
import unittest
from unittest.mock import Mock, patch

with patch.dict(os.environ, CHASKI_BIN="unused"):
    from check_closed_broker import Broker, broker_ports, disposable


class BrokerStartup(unittest.TestCase):
    def test_distinct_ports(self):
        for _ in range(100):
            http, grpc = broker_ports()
            self.assertNotEqual(http, grpc)

    def test_retry_only_current_bind_failure(self):
        with disposable() as root:
            broker = Broker(root)
            broker.call = Mock(return_value=(200, {}))
            errors = iter([b"Address already in use", b"", b"bad config"])

            def launch(*args, stdout, **kwargs):
                error = next(errors)
                stdout.write(error)
                stdout.flush()
                return Mock(poll=Mock(return_value=1 if error else None))

            with patch("check_closed_broker.subprocess.Popen", side_effect=launch) as start:
                with broker.running():
                    self.assertEqual(start.call_count, 2)
                with self.assertRaisesRegex(AssertionError, "bad config"):
                    with broker.running():
                        self.fail("unexpected startup")
                self.assertEqual(start.call_count, 3)

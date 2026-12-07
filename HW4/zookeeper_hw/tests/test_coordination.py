"""Unit tests with a mocked client; they do not prove actual ZooKeeper behavior."""
import importlib.util
import sys
import types
import unittest
from unittest.mock import Mock, patch

# Permit testing our calls without a network or installed Kazoo. No fake service
# is used in the actual experiment; Docker installs the real dependency.
if importlib.util.find_spec('kazoo') is None:
    package = types.ModuleType('kazoo')
    client = types.ModuleType('kazoo.client')
    errors = types.ModuleType('kazoo.exceptions')
    client.KazooClient = Mock
    for name in ('BadVersionError', 'NodeExistsError', 'RolledBackError', 'RuntimeInconsistency'):
        setattr(errors, name, type(name, (Exception,), {}))
    with patch.dict(sys.modules, {'kazoo': package, 'kazoo.client': client, 'kazoo.exceptions': errors}):
        from zk_lab import coordination as c
else:
    from zk_lab import coordination as c


class CoordinationTests(unittest.TestCase):
    def setUp(self):
        self.zk = Mock()
        self.tx = self.zk.transaction.return_value
        self.root = '/test'
        self.result = {'coordinator': 'B', 'epoch': 2}

    def test_fenced_publish_uses_atomic_epoch_check(self):
        self.tx.commit.return_value = [True, True]
        self.zk.get.return_value = (c.encoded(self.result), types.SimpleNamespace(version=1))
        version = c.ResultReceiver(self.zk, self.root, True).publish(2, self.result)
        self.tx.check.assert_called_once_with('/test/epoch', version=2)
        self.tx.set_data.assert_called_once_with('/test/result', c.encoded(self.result))
        self.zk.set.assert_not_called()
        self.assertEqual(version, 1)

    def test_stale_epoch_propagates_bad_version(self):
        self.tx.commit.return_value = [c.BadVersionError(), c.RuntimeInconsistency()]
        with self.assertRaises(c.BadVersionError):
            c.ResultReceiver(self.zk, self.root, True).publish(1, self.result)
        self.zk.set.assert_not_called()

    def test_without_fencing_no_epoch_check(self):
        self.zk.get.return_value = (c.encoded(self.result), types.SimpleNamespace(version=2))
        version = c.ResultReceiver(self.zk, self.root, False).publish(1, self.result)
        self.zk.set.assert_called_once_with('/test/result', c.encoded(self.result))
        self.zk.transaction.assert_not_called()
        self.assertEqual(version, 2)

    def test_leadership_epoch_and_ephemeral_created_atomically(self):
        self.zk.get.side_effect = [(b'null', types.SimpleNamespace(version=0)),
                                  (b'0', types.SimpleNamespace(version=0))]
        self.tx.commit.return_value = [True, True, True]
        self.assertEqual(c.acquire(self.zk, self.root, 'A'), ('leader', 1))
        self.tx.create.assert_called_once_with('/test/leader', c.encoded({'coordinator': 'A', 'epoch': 1}), ephemeral=True)
        self.tx.set_data.assert_called_once_with('/test/epoch', b'1', version=0)

    def test_standby_when_ephemeral_exists(self):
        self.zk.get.side_effect = [(b'null', types.SimpleNamespace(version=0)),
                                  (b'1', types.SimpleNamespace(version=1))]
        self.tx.commit.return_value = [c.RolledBackError(), c.NodeExistsError(), c.RuntimeInconsistency()]
        self.assertEqual(c.acquire(self.zk, self.root, 'B'), ('waiting', None))

import json
import os
from contextlib import contextmanager

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, NodeExistsError, RolledBackError, RuntimeInconsistency

HOSTS = os.getenv('ZK_HOSTS', 'zk1:2181,zk2:2181,zk3:2181')
SESSION_TIMEOUT = 10.0


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True).encode('utf-8')


@contextmanager
def connected(hosts=HOSTS, startup_timeout=20):
    zk = KazooClient(hosts=hosts, timeout=SESSION_TIMEOUT, randomize_hosts=True)
    try:
        zk.start(timeout=startup_timeout)
        yield zk
    finally:
        zk.stop()
        zk.close()


def namespace(run_id):
    if not run_id or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_' for c in run_id):
        raise ValueError('Invalid run ID')
    return '/hw3-zk/' + run_id


def initialize(zk, root):
    zk.ensure_path(root)
    for key, value in [('epoch', 0), ('checkpoint', None), ('result', None)]:
        zk.create(root + '/' + key, encoded(value))


def read(zk, path):
    data, stat = zk.get(path)
    return json.loads(data.decode('utf-8')), stat


def commit(tx):
    results = tx.commit()
    # ZooKeeper returns a list; other operations in a failed multi may be rolled back.
    for result in results:
        if isinstance(result, Exception) and not isinstance(result, (RolledBackError, RuntimeInconsistency)):
            raise result
    for result in results:
        if isinstance(result, Exception):
            raise result
    return results


def acquire(zk, root, name):
    zk.sync(root)
    pointer, result_stat = read(zk, root + '/result')
    if pointer is not None:
        return 'completed', None
    epoch, stat = read(zk, root + '/epoch')
    token = epoch + 1
    if epoch != stat.version:
        raise ValueError('Epoch data/version mismatch')
    tx = zk.transaction()
    tx.check(root + '/result', version=result_stat.version)
    tx.create(root + '/leader', encoded({'coordinator': name, 'epoch': token}), ephemeral=True)
    tx.set_data(root + '/epoch', encoded(token), version=stat.version)
    try:
        commit(tx)
    except (BadVersionError, NodeExistsError):
        return 'waiting', None
    return 'leader', token


def checkpoint(zk, root, epoch, pointer):
    tx = zk.transaction()
    tx.check(root + '/epoch', version=epoch)
    tx.set_data(root + '/checkpoint', encoded(pointer))
    commit(tx)


class ResultReceiver:
    """The receiving storage enforces the token, atomically with the pointer update."""

    def __init__(self, zk, root, fencing):
        self.zk = zk
        self.root = root
        self.fencing = fencing

    def publish(self, epoch, pointer):
        if self.fencing:
            tx = self.zk.transaction()
            tx.check(self.root + '/epoch', version=epoch)
            tx.set_data(self.root + '/result', encoded(pointer))
            commit(tx)
        else:
            self.zk.set(self.root + '/result', encoded(pointer))
        self.zk.sync(self.root)
        _, stat = read(self.zk, self.root + '/result')
        return stat.version

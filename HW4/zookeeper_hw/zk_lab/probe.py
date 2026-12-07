import argparse
import json
import uuid

from zk_lab.coordination import connected, namespace, initialize, read


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['init', 'write', 'exists', 'pointer'])
    parser.add_argument('value')
    parser.add_argument('--hosts')
    args = parser.parse_args()
    options = {'hosts': args.hosts} if args.hosts else {}
    with connected(startup_timeout=6, **options) as zk:
        if args.action == 'init':
            initialize(zk, namespace(args.value))
            result = {'initialized': namespace(args.value)}
        elif args.action == 'write':
            data = uuid.uuid4().hex.encode()
            zk.ensure_path(args.value)
            zk.set_async(args.value, data).get(timeout=5)
            zk.sync(args.value)
            actual, stat = zk.get_async(args.value).get(timeout=5)
            if actual != data:
                raise AssertionError('Write/read mismatch')
            result = {'write_ok': True, 'version': stat.version, 'path': args.value}
        elif args.action == 'exists':
            zk.sync('/')
            stat = zk.exists_async(args.value).get(timeout=5)
            result = {'exists': bool(stat), 'ephemeral_owner': stat.ephemeralOwner if stat else 0}
        else:
            root = namespace(args.value)
            zk.sync(root)
            pointer, stat = read(zk, root + '/result')
            epoch, epoch_stat = read(zk, root + '/epoch')
            result = {'pointer': pointer, 'version': stat.version, 'epoch': epoch,
                      'epoch_version': epoch_stat.version}
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()

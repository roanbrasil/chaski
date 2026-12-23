"""Power-cut test on x86-64 Linux. No root needed, but it needs QEMU and a readable kernel.

The broker runs in a virtual machine on ext4. Its disk is a small NBD server that keeps writes in
memory until the guest flushes them. A cut kills the machine and drops a random part of the writes
that were not flushed, as a disk with a volatile cache does. Every confirmed event of a
`sync_on_publish` stream must then exist. As a control, the last round uses a disk that confirms
flushes without doing them, and the check must notice the loss.

    CHASKI_BIN=target/release/chaski-server CHASKI_KERNEL=/path/to/vmlinuz \
        python3 tools/check_power_loss.py [cuts]
"""

import http.client
import json
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

BIN = os.environ.get("CHASKI_BIN", "target/debug/chaski-server")
KERNEL = os.environ.get("CHASKI_KERNEL", "/boot/vmlinuz")
SIZE = 512 << 20
OPTION_REPLY = 0x3E889045565A9
INIT = """#!/bin/busybox sh
/bin/busybox --install -s /bin
export PATH=/bin
mount -t devtmpfs dev /dev
mount -t proc proc /proc
mount -t sysfs sys /sys
ifconfig lo 127.0.0.1 up
ifconfig eth0 10.0.2.15 netmask 255.255.255.0 up
mount -t ext4 /dev/vda /data || { echo MOUNT-FAILED; poweroff -f; }
cd /data
/chaski-server; echo "BROKER-EXITED $?"
poweroff -f
"""


class Disk:
    """NBD export whose unflushed writes can be lost."""

    def __init__(self, path, image, lies=False):
        self.image = open(image, "r+b", buffering=0)
        self.pending = []
        self.lies = lies
        self.flushes = 0
        self.lock = threading.Lock()
        self.server = socket.socket(socket.AF_UNIX)
        self.server.bind(str(path))
        self.server.listen()
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                peer, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(peer,), daemon=True).start()

    def serve(self, peer):
        def read(count):
            data = bytearray()
            while len(data) < count:
                part = peer.recv(count - len(data))
                if not part:
                    raise ConnectionError
                data += part
            return bytes(data)

        # Has flags, flush and forced unit access.
        export = struct.pack(">QH", SIZE, 0b1101)
        try:
            peer.sendall(b"NBDMAGICIHAVEOPT" + struct.pack(">H", 0b11))
            read(4)
            while True:
                _, option, length = struct.unpack(">8sII", read(16))
                read(length)
                if option == 1:
                    peer.sendall(export)
                    break
                reply = lambda kind, data=b"": peer.sendall(
                    struct.pack(">QIII", OPTION_REPLY, option, kind, len(data)) + data
                )
                if option in (6, 7):
                    reply(3, struct.pack(">H", 0) + export)
                    reply(1)
                    if option == 7:
                        break
                else:
                    reply(0x80000001)
            while True:
                _, flags, command, handle, offset, length = struct.unpack(
                    ">IHHQQI", read(28)
                )
                answer = b""
                if command == 0:
                    answer = self.read(offset, length)
                elif command == 1:
                    data = read(length)
                    with self.lock:
                        self.pending.append((offset, data))
                        if flags & 1:
                            self.flush()
                elif command == 2:
                    return
                elif command == 3:
                    with self.lock:
                        self.flush()
                peer.sendall(struct.pack(">IIQ", 0x67446698, 0, handle) + answer)
        except OSError:
            return

    def read(self, offset, length):
        with self.lock:
            data = bytearray(os.pread(self.image.fileno(), length, offset).ljust(length, b"\0"))
            for start, block in self.pending:
                low, high = max(start, offset), min(start + len(block), offset + length)
                if low < high:
                    data[low - offset : high - offset] = block[low - start : high - start]
            return bytes(data)

    def flush(self):
        self.flushes += 1
        if not self.lies:
            for offset, data in self.pending:
                os.pwrite(self.image.fileno(), data, offset)
            self.pending.clear()

    def cut(self, rng):
        """Keeps a random part of the unflushed sectors, in no particular order."""
        self.server.close()
        with self.lock:
            lost = 0
            for offset, data in self.pending:
                for at in range(0, len(data), 512):
                    if not self.lies and rng.random() < 0.5:
                        os.pwrite(self.image.fileno(), data[at : at + 512], offset + at)
                    else:
                        lost += 1
            self.pending.clear()
            self.image.close()
            return lost


def initramfs(root):
    tree = root / "tree"
    for name in ("bin", "dev", "proc", "sys", "data", "lib64", "tmp"):
        (tree / name).mkdir(parents=True)
    shutil.copy(shutil.which("busybox"), tree / "bin/busybox")
    server = tree / "chaski-server"
    shutil.copy(BIN, server)
    subprocess.run(["strip", server], check=True)
    for line in subprocess.check_output(["ldd", BIN], text=True).splitlines():
        for word in line.split():
            if word.startswith("/"):
                target = tree / word.lstrip("/")
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(word, target)
    certificates = tree / "etc/ssl/certs/ca-certificates.crt"
    certificates.parent.mkdir(parents=True)
    shutil.copy("/etc/ssl/certs/ca-certificates.crt", certificates)
    (tree / "init").write_text(INIT)
    (tree / "init").chmod(0o755)
    archive = root / "initramfs"
    with open(archive, "wb") as out:
        subprocess.run(
            "find . | cpio -o -H newc --quiet", shell=True, cwd=tree, stdout=out, check=True
        )
    return archive


class Machine:
    def __init__(self, root, archive, image, name, lies=False):
        self.disk = Disk(root / f"{name}.sock", image, lies)
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            self.port = free.getsockname()[1]
        self.log = root / f"{name}.log"
        settings = "CHASKI_ALLOW_INSECURE_LISTEN=true CHASKI_HTTP_ADDR=0.0.0.0:8080 CHASKI_DATA_DIR=/data/broker"
        self.process = subprocess.Popen(
            ["qemu-system-x86_64", "-m", "1024", "-smp", "2", "-nographic", "-no-reboot"]
            + (["-enable-kvm", "-cpu", "host"] if os.access("/dev/kvm", os.W_OK) else [])
            + ["-kernel", KERNEL, "-initrd", str(archive)]
            + ["-append", f"console=ttyS0 quiet panic=-1 {settings}"]
            + ["-drive", f"file=nbd:unix:{root / f'{name}.sock'},format=raw,if=virtio,cache=writeback"]
            + ["-netdev", f"user,id=n,restrict=on,hostfwd=tcp:127.0.0.1:{self.port}-:8080"]
            + ["-device", "virtio-net-pci,netdev=n"],
            stdin=subprocess.DEVNULL,
            stdout=open(self.log, "wb"),
            stderr=subprocess.STDOUT,
        )

    def call(self, method, path, body=None, link=None):
        link = link or http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        link.request(
            method, path, json.dumps(body) if body else None, {"content-type": "application/json"}
        )
        answer = link.getresponse()
        return answer.status, json.loads(answer.read() or b"null")

    def ready(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            assert self.process.poll() is None, self.tail()
            try:
                if self.call("GET", "/admin/v1/streams")[0] == 200:
                    return
            except (OSError, http.client.HTTPException, ValueError):
                time.sleep(0.1)
        raise AssertionError(f"the broker did not start: {self.tail()}")

    def tail(self):
        return self.log.read_text(errors="replace")[-1500:]

    def cut(self, rng):
        # Cut the disk first, so nothing the dying machine still sends can be flushed.
        lost = self.disk.cut(rng)
        self.process.kill()
        self.process.wait()
        return lost


def publish(machine, prefix, stream, confirmed, stop):
    link = http.client.HTTPConnection("127.0.0.1", machine.port, timeout=10)
    path = f"/v1/namespaces/default/streams/{stream}/events"
    number = 0
    while not stop.is_set():
        event = {"id": f"{prefix}-{number}", "type": "t", "payload": {"n": prefix, "x": "y" * 700}}
        try:
            if machine.call("POST", path, event, link)[0] == 202:
                confirmed.add(event["id"])
        except (OSError, http.client.HTTPException, ValueError):
            return
        number += 1


def stored(machine, stream):
    found, start = [], 1
    while True:
        path = f"/v1/namespaces/default/streams/{stream}/events?from_sequence={start}&limit=500"
        status, page = machine.call("GET", path)
        assert status == 200, page
        if not page["events"]:
            return found
        for event in page["events"]:
            assert event["payload"]["x"] == "y" * 700, "damaged payload"
            found.append(event["id"])
            start = max(start, event["sequence"] + 1)


def main(cuts):
    seed = int(os.environ.get("CHASKI_SEED", time.time()))
    rng = random.Random(seed)
    print(f"seed {seed}")
    with tempfile.TemporaryDirectory(prefix="chaski-power-") as directory:
        root = Path(directory)
        archive, image = initramfs(root), root / "disk"
        with open(image, "wb") as disk:
            disk.truncate(SIZE)
        subprocess.run(["mke2fs", "-q", "-t", "ext4", image], check=True)
        synced, relaxed = set(), set()
        for turn in range(cuts + 1):
            lies = turn == cuts
            machine = Machine(root, archive, image, f"vm{turn}", lies)
            try:
                machine.ready()
                if turn == 0:
                    for name, sync in (("synced", True), ("relaxed", False)):
                        body = {"name": name, "schemaless": True, "sync_on_publish": sync}
                        assert machine.call("POST", "/admin/v1/streams", body)[0] == 201
                found = stored(machine, "synced")
                assert len(found) == len(set(found)), "an event is stored twice"
                missing = synced - set(found)
                assert not missing, f"{len(missing)} confirmed events lost: {sorted(missing)[:5]}"
                kept = set(stored(machine, "relaxed"))
                gone = len(relaxed - kept)
                relaxed &= kept
                print(f"start {turn}: {len(synced)} confirmed events present, relaxed lost {gone}")
                stop = threading.Event()
                workers = [
                    threading.Thread(
                        target=publish,
                        args=(machine, f"{turn}-{name}-{i}", name, group, stop),
                    )
                    for name, group in (("synced", synced), ("relaxed", relaxed))
                    for i in range(4)
                ]
                before = len(synced)
                for worker in workers:
                    worker.start()
                time.sleep(rng.uniform(1.0, 3.0))
                flushes, lost = machine.disk.flushes, machine.cut(rng)
                stop.set()
                for worker in workers:
                    worker.join()
                print(f"cut {turn}: +{len(synced) - before} confirmed, {flushes} flushes, {lost} sectors lost")
                assert len(synced) > before, machine.tail()
            finally:
                if machine.process.poll() is None:
                    machine.process.kill()
                    machine.process.wait()
        machine = Machine(root, archive, image, "control")
        try:
            machine.ready()
            missing = synced - set(stored(machine, "synced"))
        finally:
            machine.process.kill()
            machine.process.wait()
        assert missing, "the control lost nothing, so this test cannot detect a loss"
        print(f"control: a disk that lies loses {len(missing)} confirmed events, as expected")
        print("OK")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 6)

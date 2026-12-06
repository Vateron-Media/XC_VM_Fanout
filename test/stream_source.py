"""One continuous encoder per catalog ID, independent of HTTP viewers."""
import queue
import subprocess
import threading


class StreamSource:
    def __init__(self, command, event, queue_chunks=2048, mode=None):
        self.command = command
        self.event = event
        self.queue_chunks = queue_chunks
        self.mode = "normal"
        self.current_mode = mode or (lambda: self.mode)
        self.lock = threading.Lock()
        self.readers = set()
        self.stop = threading.Event()
        self.process = None
        self.epoch = 0
        self.blocks = 0
        self.dropped_readers = 0
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def subscribe(self):
        reader = queue.Queue(self.queue_chunks)
        with self.lock:
            self.readers.add(reader)
        return reader

    def unsubscribe(self, reader):
        with self.lock:
            self.readers.discard(reader)

    def _publish(self, data):
        with self.lock:
            for reader in list(self.readers):
                try:
                    reader.put_nowait(data)
                except queue.Full:
                    # A blocked HTTP reader must not stop the source or its peers.
                    self.readers.remove(reader)
                    self.dropped_readers += 1
                    while True:
                        try:
                            reader.get_nowait()
                        except queue.Empty:
                            break
                    reader.put_nowait(None)

    def stats(self):
        with self.lock:
            return {"epoch": self.epoch, "blocks": self.blocks, "readers": len(self.readers),
                    "dropped_readers": self.dropped_readers,
                    "pid": self.process.pid if self.process else None,
                    "running": bool(self.process and self.process.poll() is None),
                    "queue_bytes_per_reader": self.queue_chunks * 1316}

    def _run(self):
        while not self.stop.is_set():
            encoding = "freeze" if self.current_mode() == "freeze" else "normal"
            process = None
            try:
                process = subprocess.Popen(self.command(encoding), stdout=subprocess.PIPE,
                                           stderr=subprocess.DEVNULL)
                with self.lock:
                    self.process = process
                    self.epoch += 1
                self.event("encoder_start", epoch=self.epoch, mode=encoding, pid=process.pid)
                while not self.stop.is_set():
                    data = process.stdout.read(1316)
                    if not data:
                        break
                    with self.lock:
                        self.blocks += 1
                    mode = self.current_mode()
                    if (mode == "freeze") != (encoding == "freeze"):
                        break
                    if mode == "pause":
                        continue
                    if mode == "drop":
                        self._publish(None)
                        continue
                    if mode == "corrupt":
                        data = b"\x00" + data[1:]
                    self._publish(data)
            except OSError as exc:
                self.event("encoder_error", reason=str(exc))
            finally:
                if process:
                    if process.poll() is None:
                        process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                    process.stdout.close()
                    self.event("encoder_exit", epoch=self.epoch, returncode=process.returncode)
            self.stop.wait(.2)
        self._publish(None)

    def close(self):
        self.stop.set()
        with self.lock:
            process = self.process
        if process and process.poll() is None:
            process.terminate()
        if self.thread.ident is not None:
            self.thread.join(timeout=5)
            if self.thread.is_alive():
                raise RuntimeError("source thread did not stop")

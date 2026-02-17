import sys
import time
import struct
import argparse
import threading
import queue
import zmq

SOCKET_ROUTER_PATH = "ipc:///tmp/zmq_router.sock"
SOCKET_PULL_PATH = "ipc:///tmp/zmq_push.sock"

class Params:
    def __init__(self):
        self.mode = "fe"
        self.batch_size = 0
        self.num_batches = 0
        self.message_size = 0

def parse_input():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["fe", "ce"])
    p.add_argument("-b", type=int, dest="num_batches", required=True)
    p.add_argument("-m", type=int, dest="message_size", required=True)
    p.add_argument("-c", type=int, dest="batch_size", required=True)
    args = p.parse_args()
    params = Params()
    params.mode = args.mode
    params.num_batches = args.num_batches
    params.message_size = args.message_size
    params.batch_size = args.batch_size
    return params

def core_engine_reader_thread(dealer, in_queue, running):
    while running.is_set():
        try:
            msg = dealer.recv(flags=zmq.NOBLOCK)
        except zmq.Again:
            time.sleep(0.000005)
            continue
        # msg is raw bytes (size prefix + payload)
        in_queue.put(msg)
    # exit

def core_engine_writer_thread(push, out_queue, running):
    while running.is_set() or not out_queue.empty():
        try:
            message = out_queue.get(timeout=0.001)
        except queue.Empty:
            continue
        try:
            push.send(message, flags=zmq.NOBLOCK)
        except zmq.Again:
            # retry briefly
            time.sleep(0.000005)
            try:
                push.send(message, flags=0)
            except Exception:
                pass
    # exit

def core_engine(params):
    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(SOCKET_ROUTER_PATH)

    push = ctx.socket(zmq.PUSH)
    push.connect(SOCKET_PULL_PATH)

    # handshake
    dealer.send(b"Hand Shake")

    in_queue = queue.Queue()
    out_queue = queue.Queue()
    running = threading.Event()
    running.set()

    reader = threading.Thread(target=core_engine_reader_thread, args=(dealer, in_queue, running))
    writer = threading.Thread(target=core_engine_writer_thread, args=(push, out_queue, running))
    reader.start()
    writer.start()

    num_batches = 0
    while num_batches < params.num_batches:
        for i in range(params.batch_size):
            # wait for message from reader thread
            try:
                m = in_queue.get(timeout=0.01)
            except queue.Empty:
                # spin-wait a bit
                while True:
                    try:
                        m = in_queue.get(timeout=0.01)
                        break
                    except queue.Empty:
                        continue
            out_queue.put(m)
        num_batches += 1

    # shutdown
    running.clear()
    reader.join()
    writer.join()
    dealer.close()
    push.close()
    ctx.term()
    return 0

def front_end(params):
    ctx = zmq.Context()
    router = ctx.socket(zmq.ROUTER)
    router.bind(SOCKET_ROUTER_PATH)

    pull = ctx.socket(zmq.PULL)
    pull.bind(SOCKET_PULL_PATH)

    # receive handshake: identity then body
    identity = router.recv()
    body = router.recv()
    # identity is bytes
    client_id = identity  # keep raw bytes identity

    # prepare message buffer
    payload_size = params.message_size
    total_size = payload_size + 4  # uint32 size prefix
    num_batches = 0

    start = time.time()

    poller = zmq.Poller()
    poller.register(router, zmq.POLLOUT)

    while num_batches < params.num_batches:
        for i in range(params.batch_size):
            socks = dict(poller.poll())
            if socks.get(router) & zmq.POLLOUT:
                # build message: 4-byte size little-endian + payload padded
                payload = ("Message %d" % i).encode("utf-8")
                if len(payload) >= payload_size:
                    payload = payload[:payload_size-1]
                padded = payload + b"\x00" * (payload_size - len(payload))
                msg_bytes = struct.pack("<I", total_size) + padded
                router.send(client_id, flags=zmq.SNDMORE)
                router.send(msg_bytes)
        # receive responses from pull
        for i in range(params.batch_size):
            _ = pull.recv()
        num_batches += 1

    end = time.time()
    elapsed_ms = int((end - start) * 1000)
    print("Loop execution time: %d ms batch size: %d num batches: %d" % (elapsed_ms, params.batch_size, params.num_batches))

    router.close()
    pull.close()
    ctx.term()
    return 0

def main():
    params = parse_input()
    if params.mode == "fe":
        front_end(params)
    else:
        core_engine(params)

if __name__ == "__main__":
    main()
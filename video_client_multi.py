"""
Video Buffer Client  ·  Multi-Signal Edition
─────────────────────────────────────────────
Connects to the video server over TCP and sends one of three signal types
whenever the user presses the corresponding key.

On startup, the client asks which camera group (overview camera) to target.
Every signal sent will be routed by the server to that group's clip saver.

Signal / key mapping
  L  (or Enter)  →  LIDAR   triggers a synchronised clip save on the server
  R              →  RADAR   logged + optionally shown as overlay on next clip
  F              →  RFID    logged + optionally shown as overlay on next clip
  C              →  change the active camera target
  Q              →  quit

Wire format (newline-terminated JSON):
  {"signal": "LIDAR", "camera_id": "cam0", "time": "14:23:01.456"}

No extra dependencies — stdlib only.

Usage:
    python video_client.py                      # localhost
    python video_client.py --host 192.168.1.50
    python video_client.py --host 192.168.1.50 --port 65432
    python video_client.py --cameras cam0 cam1  # pre-set known camera IDs
"""

from __future__ import annotations

import json
import socket
import argparse
import threading
import time
from datetime import datetime


# ── Configuration ─────────────────────────────────────────────────────────────

DEFAULT_HOST  = '192.168.3.225'
DEFAULT_PORT  = 65432
BUFFER_SIZE   = 4096
DEBOUNCE_SECS = 1.0   # minimum seconds between any two signals

# Key input → signal name (lower-cased user input)
KEY_MAP: dict[str, str] = {
    'l': 'LIDAR',
    '':  'LIDAR',   # bare Enter also fires LIDAR
    'r': 'RADAR',
    'f': 'RFID',
}

QUIT_KEYS   = {'q', 'quit', 'exit'}
CHANGE_KEYS = {'c', 'change'}


# ── Logging ───────────────────────────────────────────────────────────────────

def log(tag: str, msg: str) -> None:
    ts = datetime.now().strftime('%H:%M:%S.%f')[:-3]
    print(f'[{ts}] [{tag}] {msg}')


# ── Trigger client ────────────────────────────────────────────────────────────

class TriggerClient:
    """
    Maintains a persistent TCP connection to the server.
    Sends newline-terminated JSON signal messages on demand.
    Reconnects automatically if the connection drops.

    Thread-safe: send_signal() may be called from any thread concurrently.
    The lock serialises the debounce check, _last_trigger update, and all
    socket I/O so no two threads can interleave bytes on the wire.
    """

    def __init__(self, host: str, port: int) -> None:
        self.host          = host
        self.port          = port
        self._sock         = None
        self._last_trigger = 0.0
        self._running      = True
        self._lock         = threading.Lock()

    # ── Connection management ─────────────────────────────────────────────

    def connect(self) -> bool:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(5.0)
            s.connect((self.host, self.port))
            s.settimeout(None)
            with self._lock:
                self._sock = s
            log('CLIENT', f'Connected to {self.host}:{self.port}')
            return True
        except (ConnectionRefusedError, OSError) as e:
            log('CLIENT', f'Connection failed: {e}')
            with self._lock:
                self._sock = None
            return False

    def _reconnect(self) -> None:
        """Block until reconnected.  Must NOT be called while holding _lock."""
        log('CLIENT', 'Reconnecting…')
        while self._running:
            if self.connect():
                return
            log('CLIENT', 'Retrying in 3 s…')
            time.sleep(3.0)

    # ── Signal dispatch ───────────────────────────────────────────────────

    def send_signal(self, signal_name: str, camera_id: str) -> None:
        """
        Build and send one JSON signal message.

        Applies debounce across all signal types.  Thread-safe.
        The debounce check and timestamp update are atomic under _lock so
        concurrent callers cannot both pass the check before either one
        updates _last_trigger.
        """
        client_time = datetime.now().strftime('%H:%M:%S.%f')[:-3]

        # ── Debounce (atomic under lock) ──────────────────────────────────
        with self._lock:
            now = time.monotonic()
            remaining_debounce = DEBOUNCE_SECS - (now - self._last_trigger)
            if remaining_debounce > 0:
                log('CLIENT',
                    f'Debounced ({signal_name}) — wait '
                    f'{remaining_debounce:.2f}s')
                return
            self._last_trigger = now
            need_reconnect     = self._sock is None

        # Reconnect outside the lock — _reconnect() is blocking
        if need_reconnect:
            self._reconnect()
            with self._lock:
                if self._sock is None:
                    log('CLIENT', f'Cannot send {signal_name} — not connected.')
                    return

        # ── Build payload ─────────────────────────────────────────────────
        payload = json.dumps({
            'signal':    signal_name,
            'camera_id': camera_id,
            'time':      client_time,
        }) + '\n'
        encoded = payload.encode('utf-8')

        # ── Send + receive ACK (inside lock to serialise I/O) ─────────────
        need_reconnect = False
        with self._lock:
            if self._sock is None:
                log('CLIENT', f'Cannot send {signal_name} — not connected.')
                return
            try:
                self._sock.sendall(encoded)
                resp = self._recv_line().strip()
                if resp == 'ACK':
                    log('CLIENT',
                        f'{signal_name} [{camera_id}] @ {client_time} — ACK')
                else:
                    log('CLIENT',
                        f'{signal_name} [{camera_id}]: unexpected response '
                        f'{resp!r}')
            except (BrokenPipeError, ConnectionResetError, OSError) as e:
                log('CLIENT', f'Send error: {e}')
                try:
                    self._sock.close()
                except OSError:
                    pass
                self._sock      = None
                need_reconnect  = True

        if need_reconnect:
            self._reconnect()

    def _recv_line(self) -> str:
        """
        Read from _sock until a newline.
        Must be called while holding _lock and with _sock not None.
        """
        buf = b''
        while b'\n' not in buf:
            chunk = self._sock.recv(BUFFER_SIZE)
            if not chunk:
                raise ConnectionResetError('Server closed connection')
            buf += chunk
        return buf.split(b'\n', 1)[0].decode('utf-8', errors='replace')

    # ── Shutdown ──────────────────────────────────────────────────────────

    def close(self) -> None:
        with self._lock:
            self._running = False
            if self._sock:
                try:
                    self._sock.close()
                except OSError:
                    pass
                self._sock = None


# ── Camera selection ──────────────────────────────────────────────────────────

def select_camera(known_cameras: list[str], current: str) -> str:
    """
    Prompt the user to pick a camera ID.

    If known_cameras is provided (via --cameras flag), show a numbered menu.
    Otherwise accept free text — the server will validate it.
    """
    print()
    if known_cameras:
        print('Available camera IDs:')
        for i, cam in enumerate(known_cameras):
            marker = '  *' if cam == current else '   '
            print(f'{marker} [{i}]  {cam}')
        print()
        raw = input(
            f'Enter number or camera ID [current: {current}]: '
        ).strip()
        if not raw:
            return current
        # Accept index or direct ID
        if raw.isdigit():
            idx = int(raw)
            if 0 <= idx < len(known_cameras):
                return known_cameras[idx]
            print(f'  Index {idx} out of range — keeping {current}')
            return current
        if raw in known_cameras:
            return raw
        print(f'  "{raw}" not in known list — using it anyway.')
        return raw
    else:
        raw = input(
            f'Enter camera ID [current: {current}]: '
        ).strip()
        return raw if raw else current


# ── Help text ─────────────────────────────────────────────────────────────────

def _print_help(current_camera: str) -> None:
    print()
    log('INPUT', f'Active camera : {current_camera}')
    log('INPUT', 'Key bindings  :')
    log('INPUT', '  L  or  Enter  →  LIDAR  (triggers clip save on server)')
    log('INPUT', '  R             →  RADAR  (logged; shown as overlay on clips)')
    log('INPUT', '  F             →  RFID   (logged; shown as overlay on clips)')
    log('INPUT', '  C             →  change active camera target')
    log('INPUT', '  H             →  show this help')
    log('INPUT', '  Q             →  quit')
    print()


# ── Input loop ────────────────────────────────────────────────────────────────

def run_loop(client: TriggerClient, known_cameras: list[str]) -> None:
    """
    Read lines from stdin and dispatch the appropriate signal.

    The `camera_id` field in every JSON message tells the server which
    camera group to act on.  Press C to switch to a different camera.
    """
    # Choose initial camera
    if known_cameras:
        current_camera = known_cameras[0]
    else:
        current_camera = input(
            'Enter the camera ID to target [cam0]: '
        ).strip() or 'cam0'

    _print_help(current_camera)

    while True:
        try:
            line = input()
        except (EOFError, KeyboardInterrupt):
            break

        key = line.strip().lower()

        # ── Quit ──────────────────────────────────────────────────────────
        if key in QUIT_KEYS:
            log('INPUT', 'Quit.')
            break

        # ── Change camera ─────────────────────────────────────────────────
        if key in CHANGE_KEYS:
            current_camera = select_camera(known_cameras, current_camera)
            log('INPUT', f'Active camera changed to: {current_camera}')
            continue

        # ── Help ──────────────────────────────────────────────────────────
        if key == 'h':
            _print_help(current_camera)
            continue

        # ── Signal ────────────────────────────────────────────────────────
        if key not in KEY_MAP:
            log('INPUT',
                f'Unknown key "{key}". '
                'Press H for help, Q to quit.')
            continue

        signal_name = KEY_MAP[key]
        log('INPUT', f'Sending {signal_name} → [{current_camera}]…')
        client.send_signal(signal_name, current_camera)


# ── Argument parser ───────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description='Multi-signal video buffer client',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        '--host', default=DEFAULT_HOST,
        help='Server IP address',
    )
    p.add_argument(
        '--port', type=int, default=DEFAULT_PORT,
        help='Server TCP port',
    )
    p.add_argument(
        '--cameras', nargs='+', metavar='CAM_ID', default=[],
        help='Known camera IDs (e.g. cam0 cam1 cam2). '
             'Used to build a selection menu. '
             'If omitted, the ID is entered manually.',
    )
    return p.parse_args()


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    args   = parse_args()
    client = TriggerClient(host=args.host, port=args.port)

    log('MAIN', f'Connecting to {args.host}:{args.port}…')
    if not client.connect():
        log('MAIN', 'Could not connect — will retry on first signal.')

    try:
        run_loop(client, args.cameras)
    except KeyboardInterrupt:
        log('MAIN', 'Interrupted.')
    finally:
        client.close()
        log('MAIN', 'Client closed.')


if __name__ == '__main__':
    main()
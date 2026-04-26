"""Run gdb-mcp-server on a remote host over SSH.

This is useful when the MCP client runs on a workstation but GDB and the target
program live on a VM or remote Linux box.

Required environment variables:
  GDB_MCP_SSH_HOST

Optional environment variables:
  GDB_MCP_SSH_USER       default: current SSH username
  GDB_MCP_SSH_PASSWORD   omit to use SSH agent/key auth
  GDB_MCP_REMOTE_COMMAND default: gdb-mcp-server
  GDB_MCP_EOF_WAIT_SEC   default: 5
"""

import getpass
import os
import signal
import sys
import threading
import time

import paramiko


def pump_channel_to_stream(channel, stream, stderr=False):
    recv = channel.recv_stderr if stderr else channel.recv
    ready = channel.recv_stderr_ready if stderr else channel.recv_ready
    while True:
        if channel.closed or channel.exit_status_ready():
            while ready():
                data = recv(65536)
                if not data:
                    return
                stream.buffer.write(data)
                stream.buffer.flush()
            return
        if ready():
            data = recv(65536)
            if not data:
                return
            stream.buffer.write(data)
            stream.buffer.flush()
        else:
            channel.status_event.wait(0.02)


def main() -> int:
    host = os.environ["GDB_MCP_SSH_HOST"]
    user = os.environ.get("GDB_MCP_SSH_USER", getpass.getuser())
    password = os.environ.get("GDB_MCP_SSH_PASSWORD") or None
    command = os.environ.get("GDB_MCP_REMOTE_COMMAND", "gdb-mcp-server")

    ssh = paramiko.SSHClient()
    channel = None

    def close_remote(signum=None, frame=None):
        if channel is not None:
            try:
                channel.close()
            except Exception:
                pass
        try:
            ssh.close()
        except Exception:
            pass
        if signum is not None:
            raise SystemExit(128 + int(signum))

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, close_remote)
        except Exception:
            pass

    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(
        hostname=host,
        username=user,
        password=password,
        timeout=10,
        banner_timeout=10,
        auth_timeout=10,
    )

    transport = ssh.get_transport()
    if transport is None:
        raise RuntimeError("SSH transport unavailable")

    channel = transport.open_session()
    channel.exec_command(command)

    threads = [
        threading.Thread(target=pump_channel_to_stream, args=(channel, sys.stdout), daemon=True),
        threading.Thread(target=pump_channel_to_stream, args=(channel, sys.stderr, True), daemon=True),
    ]
    for thread in threads:
        thread.start()

    try:
        while True:
            data = sys.stdin.buffer.readline()
            if not data:
                try:
                    channel.shutdown_write()
                except Exception:
                    pass
                break
            channel.sendall(data)
    finally:
        deadline = time.time() + float(os.environ.get("GDB_MCP_EOF_WAIT_SEC", "5"))
        while not channel.exit_status_ready() and time.time() < deadline:
            time.sleep(0.05)
        for thread in threads:
            thread.join(timeout=2)
        code = channel.recv_exit_status() if channel.exit_status_ready() else 124
        close_remote()

    return code


if __name__ == "__main__":
    raise SystemExit(main())

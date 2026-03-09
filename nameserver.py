from __future__ import annotations

import argparse
import socket
import threading
import time
from typing import Any, Dict, Optional, Tuple

from messaging import (
    LogicalClocks,
    attach_clocks,
    make_msg,
    parse_json_line,
    recv_lines,
    send_ndjson,
    fmt_vc,
)

RegistryRecord = Dict[str, Any]


class NameServer:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._registry: Dict[str, RegistryRecord] = {}  # service -> record

    def register(self, service: str, record: RegistryRecord) -> None:
        with self._lock:
            self._registry[service] = record

    def lookup(self, service: str) -> Optional[RegistryRecord]:
        with self._lock:
            return self._registry.get(service)

    def list_services(self) -> Dict[str, RegistryRecord]:
        with self._lock:
            return dict(self._registry)


def send_with_clock(sock: socket.socket, clock: LogicalClocks, msg: Dict[str, Any]) -> None:
    lc, vc = clock.on_send()
    attach_clocks(msg, lc, vc)
    send_ndjson(sock, msg)


def handle_client(conn: socket.socket, addr: Tuple[str, int], ns: NameServer, clock: LogicalClocks) -> None:
    peer = f"{addr[0]}:{addr[1]}"
    server_src = {"type": "nameserver", "id": "ns-1"}

    with conn:
        for line in recv_lines(conn):
            msg, err = parse_json_line(line)
            if err:
                # evento de recebimento "inválido" ainda avança o relógio local
                lc, vc = clock.tick()
                bad = make_msg(
                    kind="error",
                    name="ns.bad_message",
                    src=server_src,
                    dst={"type": "client", "id": peer},
                    payload={"error": err},
                )
                attach_clocks(bad, lc, vc)
                send_ndjson(conn, bad)
                continue

            # Etapa 4: atualiza clocks ao receber
            clock.on_receive(msg.get("lc"), msg.get("vc"))

            name = msg["name"]
            payload = msg.get("payload", {}) or {}

            if msg["kind"] != "command":
                errm = make_msg(
                    kind="error",
                    name="ns.kind_not_command",
                    src=server_src,
                    dst=msg["src"],
                    reply_to=msg["id"],
                    payload={"error": "NameServer aceita apenas comandos"},
                )
                send_with_clock(conn, clock, errm)
                continue

            if name == "ns.register":
                service = str(payload.get("service", "")).strip()
                host = str(payload.get("host") or addr[0]).strip()
                port = int(payload.get("port"))
                proto = str(payload.get("proto", "tcp")).strip().lower()
                meta = payload.get("meta", {}) or {}
                if not service or not host or not port:
                    errm = make_msg(
                        kind="error",
                        name="ns.register_failed",
                        src=server_src,
                        dst=msg["src"],
                        reply_to=msg["id"],
                        payload={"error": "Campos obrigatórios: service, port (host é opcional)"},
                    )
                    send_with_clock(conn, clock, errm)
                    continue

                record = {
                    "service": service,
                    "host": host,
                    "port": port,
                    "proto": proto,
                    "meta": meta,
                    "registered_at": time.time(),
                }
                ns.register(service, record)

                rep = make_msg(
                    kind="reply",
                    name="ns.registered",
                    src=server_src,
                    dst=msg["src"],
                    reply_to=msg["id"],
                    payload={"ok": True, "record": record},
                )
                send_with_clock(conn, clock, rep)
                print(f"[NS] register {service} -> {host}:{port}/{proto}  |  L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")

            elif name == "ns.lookup":
                service = str(payload.get("service", "")).strip()
                record = ns.lookup(service)
                rep = make_msg(
                    kind="reply",
                    name="ns.lookup_result",
                    src=server_src,
                    dst=msg["src"],
                    reply_to=msg["id"],
                    payload={"service": service, "found": bool(record), "record": record},
                )
                send_with_clock(conn, clock, rep)
                print(f"[NS] lookup {service} -> {'FOUND' if record else 'MISS'}  |  L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")

            elif name == "ns.list":
                all_services = ns.list_services()
                rep = make_msg(
                    kind="reply",
                    name="ns.list_result",
                    src=server_src,
                    dst=msg["src"],
                    reply_to=msg["id"],
                    payload={"services": all_services},
                )
                send_with_clock(conn, clock, rep)

            else:
                errm = make_msg(
                    kind="error",
                    name="ns.unknown_command",
                    src=server_src,
                    dst=msg["src"],
                    reply_to=msg["id"],
                    payload={"error": f"comando desconhecido: {name}"},
                )
                send_with_clock(conn, clock, errm)


def serve(host: str, port: int) -> None:
    ns = NameServer()
    clock = LogicalClocks(pid="ns-1")

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen()
    print(f"[NS] NameServer online em {host}:{port} (TCP/NDJSON)")

    try:
        while True:
            conn, addr = server.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr, ns, clock), daemon=True)
            t.start()
    except KeyboardInterrupt:
        print("\n[NS] Encerrando...")
    finally:
        server.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=4000)
    args = ap.parse_args()
    serve(args.host, args.port)


if __name__ == "__main__":
    main()

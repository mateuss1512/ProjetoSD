from __future__ import annotations

import argparse
import random
import socket
import threading
import time
from typing import Any, Dict, Optional, Tuple

from colorama import Fore, Style, init

from messaging import (
    LogicalClocks,
    attach_clocks,
    compare_vector,
    fmt_vc,
    make_msg,
    parse_json_line,
    recv_lines,
    send_ndjson,
)

init(autoreset=True)


def banner(txt: str):
    print(f"\n{Style.BRIGHT}{Fore.CYAN}{'='*12} {txt} {'='*12}{Style.RESET_ALL}")


def send_with_clock(sock: socket.socket, clock: LogicalClocks, msg: Dict[str, Any]) -> None:
    lc, vc = clock.on_send()
    attach_clocks(msg, lc, vc)
    send_ndjson(sock, msg)


def ns_register(clock: LogicalClocks, ns_host: str, ns_port: int, service: str, host: str, port: int, proto: str, meta: Optional[Dict[str, Any]] = None) -> None:
    """Registro simples no NameServer (request/reply) com clocks."""
    meta = meta or {}
    with socket.create_connection((ns_host, ns_port), timeout=3) as s:
        req = make_msg(
            kind="command",
            name="ns.register",
            src={"type": "controller", "id": "ctrl-1"},
            dst={"type": "nameserver", "id": "ns-1"},
            payload={"service": service, "host": host, "port": port, "proto": proto, "meta": meta},
        )
        send_with_clock(s, clock, req)

        for line in recv_lines(s):
            rep, err = parse_json_line(line)
            if err:
                raise RuntimeError(f"NameServer respondeu com erro de protocolo: {err}")
            clock.on_receive(rep.get("lc"), rep.get("vc"))
            if rep.get("reply_to") == req["id"]:
                if rep.get("kind") == "reply":
                    print(f"{Fore.GREEN}[NS]{Style.RESET_ALL} Registrado serviço '{service}' em {host}:{port}/{proto}  |  L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")
                    return
                raise RuntimeError(f"NameServer recusou registro: {rep.get('payload')}")
        raise RuntimeError("NameServer não respondeu ao registro")


class ControllerState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.drones: Dict[str, Dict[str, Any]] = {}  # drone_id -> info

    def set_drone(self, drone_id: str, info: Dict[str, Any]) -> None:
        with self.lock:
            self.drones[drone_id] = info


def gerar_missao(clock: LogicalClocks, drone_id: str) -> Dict[str, Any]:
    # evento interno (decisão da missão) também avança relógio
    clock.tick()
    x = random.randint(-20, 20)
    y = random.randint(-20, 20)
    return {"mission_id": f"m-{int(time.time()*1000)}-{random.randint(100,999)}", "dest": {"x": x, "y": y}, "assigned_to": drone_id}


def send_assign_mission(clock: LogicalClocks, conn: socket.socket, drone_id: str, dest: Dict[str, int], mission_id: str) -> None:
    msg = make_msg(
        kind="command",
        name="controller.assign_mission",
        src={"type": "controller", "id": "ctrl-1"},
        dst={"type": "drone", "id": drone_id},
        payload={"mission_id": mission_id, "dest": dest},
    )
    send_with_clock(conn, clock, msg)


def handle_drone_conn(conn: socket.socket, addr: Tuple[str, int], state: ControllerState, clock: LogicalClocks) -> None:
    peer = f"{addr[0]}:{addr[1]}"
    print(f"{Fore.CYAN}[CTRL]{Style.RESET_ALL} Nova conexão de {peer}")

    with conn:
        for line in recv_lines(conn):
            msg, err = parse_json_line(line)
            if err:
                print(f"{Fore.RED}[CTRL] Mensagem inválida de {peer}: {err}{Style.RESET_ALL}")
                continue

            # Etapa 4: atualiza clocks ao receber
            clock.on_receive(msg.get("lc"), msg.get("vc"))

            name = msg["name"]
            src = msg["src"]
            drone_id = src.get("id", "unknown")

            remote_lc = msg.get("lc", "?")
            remote_vc = msg.get("vc", {})
            local_lc, local_vc = clock.snapshot()

            if msg["kind"] == "command" and name == "drone.register":
                caps = (msg.get("payload", {}) or {}).get("capabilities", {}) or {}
                print(f"{Fore.GREEN}[DRONE {drone_id}] Registrado!{Style.RESET_ALL} Caps={caps}  |  recv L={remote_lc} V={fmt_vc(remote_vc)}  -> local L={local_lc} V={fmt_vc(local_vc)}")

                state.set_drone(drone_id, {"conn": conn, "addr": peer, "last_seen": time.time(), "capabilities": caps})

                # atribui missão (assíncrono: envia comando e segue)
                missao = gerar_missao(clock, drone_id)
                send_assign_mission(clock, conn, drone_id, missao["dest"], missao["mission_id"])
                print(f"{Fore.YELLOW}→ Missão enviada para {drone_id}:{Style.RESET_ALL} ID={missao['mission_id']} Dest={missao['dest']}  |  send L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")

            elif msg["kind"] == "event" and name == "drone.mission_ack":
                p = msg.get("payload", {}) or {}
                print(f"{Fore.BLUE}[ACK]{Style.RESET_ALL} {drone_id} aceitou missão {p.get('mission_id')}  |  recv L={remote_lc} V={fmt_vc(remote_vc)}")

            elif msg["kind"] == "event" and name == "drone.mission_complete":
                p = msg.get("payload", {}) or {}
                print(f"{Fore.MAGENTA}[OK]{Style.RESET_ALL} {drone_id} completou missão {p.get('mission_id')} na posição {p.get('pos')}  |  recv L={remote_lc} V={fmt_vc(remote_vc)}")

                # reatribui nova missão
                time.sleep(1.0)
                missao = gerar_missao(clock, drone_id)
                send_assign_mission(clock, conn, drone_id, missao["dest"], missao["mission_id"])
                print(f"{Fore.YELLOW}↻ Nova missão atribuída:{Style.RESET_ALL} {missao['mission_id']} → {missao['dest']}  |  send L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")

            else:
                print(f"{Fore.WHITE}[CTRL]{Style.RESET_ALL} {msg['kind']} {msg['name']} de {drone_id}  |  recv L={remote_lc} V={fmt_vc(remote_vc)}")

    print(f"{Fore.RED}[CTRL]{Style.RESET_ALL} Drone desconectou: {peer}")


def tcp_server(host: str, port: int, state: ControllerState, clock: LogicalClocks) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen()
    banner(f"Controller TCP em {host}:{port}")

    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle_drone_conn, args=(conn, addr, state, clock), daemon=True).start()


def udp_telemetry_listener(host: str, port: int, clock: LogicalClocks) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((host, port))
    banner(f"Telemetria UDP {host}:{port}")

    # Para demonstrar causalidade x concorrência via VC:
    last_any: Optional[Tuple[str, Dict[str, int], int]] = None  # (drone_id, vc, lc)

    while True:
        data, addr = sock.recvfrom(65535)
        line = data.decode("utf-8", errors="replace").strip()
        msg, err = parse_json_line(line)
        if err:
            continue

        # Etapa 4: atualiza clocks ao receber
        clock.on_receive(msg.get("lc"), msg.get("vc"))

        if msg["name"] == "drone.telemetry":
            p = msg.get("payload", {}) or {}
            drone_id = msg["src"].get("id", "unknown")
            batt = float(p.get("battery", 0.0))
            bar = "█" * (int(batt) // 10) + "░" * (10 - int(batt) // 10)

            remote_vc = msg.get("vc", {}) or {}
            remote_lc = msg.get("lc", 0) or 0

            # Detecta relação causal vs concorrente com o último evento de outro drone
            relation_txt = ""
            if last_any and last_any[0] != drone_id:
                prev_id, prev_vc, prev_lc = last_any
                rel = compare_vector(prev_vc, remote_vc)
                if rel is None:
                    relation_txt = f"{Fore.LIGHTYELLOW_EX}[VC:CONCORRENTE]{Style.RESET_ALL} vs {prev_id}"
                elif rel == -1:
                    relation_txt = f"{Fore.LIGHTGREEN_EX}[VC:{prev_id} → {drone_id}]{Style.RESET_ALL}"
                elif rel == 1:
                    relation_txt = f"{Fore.LIGHTGREEN_EX}[VC:{drone_id} → {prev_id}]{Style.RESET_ALL}"
                else:
                    relation_txt = f"{Fore.LIGHTBLUE_EX}[VC:IGUAL]{Style.RESET_ALL}"

            last_any = (drone_id, dict(remote_vc), int(remote_lc))

            print(
                f"{Fore.GREEN}[TEL]{Style.RESET_ALL} {drone_id} "
                f"Pos=({p.get('x')},{p.get('y')}) | Batt={bar} {batt:.1f}% | Missão={p.get('mission_id')} "
                f"| recv L={remote_lc} V={fmt_vc(remote_vc)} {relation_txt}"
            )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0", help="host local do Controlador (bind)")
    ap.add_argument("--tcp-port", type=int, default=5000)
    ap.add_argument("--udp-port", type=int, default=6000)
    ap.add_argument("--ns-host", default="127.0.0.1")
    ap.add_argument("--ns-port", type=int, default=4000)
    ap.add_argument("--public-host", default="127.0.0.1", help="host anunciado no NameServer (IP/hostname acessível pelos drones)")
    args = ap.parse_args()

    banner("Controlador Central - Etapas 3/4")
    clock = LogicalClocks(pid="ctrl-1")

    # Registra endpoints no NameServer (descoberta)
    try:
        ns_register(clock, args.ns_host, args.ns_port, "drone_controller", args.public_host, args.tcp_port, "tcp", meta={"role": "control"})
        ns_register(clock, args.ns_host, args.ns_port, "drone_telemetry", args.public_host, args.udp_port, "udp", meta={"role": "telemetry"})
    except Exception as e:
        print(f"{Fore.RED}[AVISO]{Style.RESET_ALL} Falha ao registrar no NameServer: {e}")

    state = ControllerState()

    threading.Thread(target=udp_telemetry_listener, args=(args.host, args.udp_port, clock), daemon=True).start()
    tcp_server(args.host, args.tcp_port, state, clock)


if __name__ == "__main__":
    main()

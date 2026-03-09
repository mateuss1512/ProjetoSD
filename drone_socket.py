from __future__ import annotations

import argparse
import json
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple, Set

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
    print(f"\n{Style.BRIGHT}{Fore.CYAN}{'='*10} {txt} {'='*10}{Style.RESET_ALL}")


# ----------------------------- NDJSON send with clocks -----------------------------

def send_with_clock(sock: socket.socket, clock: LogicalClocks, msg: Dict[str, Any]) -> None:
    lc, vc = clock.on_send()
    attach_clocks(msg, lc, vc)
    send_ndjson(sock, msg)


def send_with_fixed_stamp(sock: socket.socket, msg: Dict[str, Any], lc: int, vc: Dict[str, int]) -> None:
    """
    Envia uma mensagem com carimbo fixo (usado no broadcast de REQUEST do mutex,
    que precisa de um único timestamp para a requisição).
    """
    attach_clocks(msg, lc, vc)
    send_ndjson(sock, msg)


# ----------------------------- NameServer helpers -----------------------------

def ns_command(clock: LogicalClocks, ns_host: str, ns_port: int, name: str, payload: Dict[str, Any], src_id: str) -> Dict[str, Any]:
    with socket.create_connection((ns_host, ns_port), timeout=3) as s:
        req = make_msg(
            kind="command",
            name=name,
            src={"type": "drone", "id": src_id},
            dst={"type": "nameserver", "id": "ns-1"},
            payload=payload,
        )
        send_with_clock(s, clock, req)

        for line in recv_lines(s):
            rep, err = parse_json_line(line)
            if err:
                raise RuntimeError(err)
            clock.on_receive(rep.get("lc"), rep.get("vc"))
            if rep.get("reply_to") == req["id"]:
                if rep["kind"] in ("reply", "error"):
                    return rep
        raise RuntimeError("Sem resposta do NameServer")


def ns_lookup(clock: LogicalClocks, ns_host: str, ns_port: int, service: str, drone_id: str) -> Dict[str, Any]:
    rep = ns_command(clock, ns_host, ns_port, "ns.lookup", {"service": service}, drone_id)
    if rep["kind"] == "reply":
        payload = rep.get("payload", {}) or {}
        if not payload.get("found"):
            raise RuntimeError(f"Serviço não encontrado: {service}")
        return payload["record"]
    raise RuntimeError(f"Lookup falhou: {rep.get('payload')}")


def ns_list(clock: LogicalClocks, ns_host: str, ns_port: int, drone_id: str) -> Dict[str, Any]:
    rep = ns_command(clock, ns_host, ns_port, "ns.list", {}, drone_id)
    if rep["kind"] == "reply":
        return (rep.get("payload", {}) or {}).get("services", {}) or {}
    raise RuntimeError(f"ns.list falhou: {rep.get('payload')}")


def ns_register(clock: LogicalClocks, ns_host: str, ns_port: int, service: str, host: str, port: int, proto: str, drone_id: str, meta: Optional[Dict[str, Any]] = None) -> None:
    meta = meta or {}
    rep = ns_command(
        clock,
        ns_host,
        ns_port,
        "ns.register",
        {"service": service, "host": host, "port": port, "proto": proto, "meta": meta},
        drone_id,
    )
    if rep["kind"] != "reply":
        raise RuntimeError(f"ns.register falhou: {rep.get('payload')}")


# ----------------------------- Drone state -----------------------------

@dataclass
class DroneState:
    drone_id: str
    x: float = 0.0
    y: float = 0.0
    battery: float = 100.0
    mission_id: Optional[str] = None
    dest_x: float = 0.0
    dest_y: float = 0.0
    in_mission: bool = False
    running: bool = True
    lock: threading.Lock = field(default_factory=threading.Lock)


# ----------------------------- Mutex (Ricart-Agrawala) -----------------------------

@dataclass
class MutexState:
    """
    Mutex distribuído simplificado (Ricart-Agrawala):

    - REQUEST é broadcast para todos os peers conhecidos
    - REPLY é enviado quando o peer concede permissão
    - Se dois drones pedem ao mesmo tempo: compara (timestamp Lamport, id)
    """
    drone_id: str
    clock: LogicalClocks
    ns_host: str
    ns_port: int
    public_host: str
    peer_port: int
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _cv: threading.Condition = field(init=False)
    requesting: bool = False
    request_ts: int = 0
    pending: Set[str] = field(default_factory=set)       # peers aguardando reply
    deferred: Dict[str, Tuple[str, int]] = field(default_factory=dict)  # peer_id -> (host, port)
    resource: str = "pad-1"

    def __post_init__(self) -> None:
        self._cv = threading.Condition(self._lock)

    def _discover_peers(self) -> Dict[str, Tuple[str, int]]:
        services = ns_list(self.clock, self.ns_host, self.ns_port, self.drone_id)
        peers: Dict[str, Tuple[str, int]] = {}
        for svc, rec in services.items():
            if not svc.startswith("drone_peer."):
                continue
            pid = svc.split("drone_peer.", 1)[1]
            if pid == self.drone_id:
                continue
            host = rec.get("host")
            port = rec.get("port")
            if host and port:
                peers[pid] = (str(host), int(port))
        return peers

    def request_enter(self, resource: str = "pad-1") -> None:
        """
        Pede acesso ao recurso (seção crítica) e bloqueia até receber REPLY de todos os peers.
        """
        peers = self._discover_peers()
        with self._cv:
            self.resource = resource
            self.requesting = True

            # timestamp único para este REQUEST (Lamport + VC)
            req_lc, req_vc = self.clock.tick()
            self.request_ts = req_lc

            self.pending = set(peers.keys())
            self.deferred = {}  # limpa deferrals antigas

        # broadcast REQUEST
        for pid, (host, port) in peers.items():
            try:
                with socket.create_connection((host, port), timeout=2) as s:
                    req = make_msg(
                        kind="command",
                        name="mutex.request",
                        src={"type": "drone", "id": self.drone_id},
                        dst={"type": "drone", "id": pid},
                        payload={
                            "resource": resource,
                            "reply_host": self.public_host,
                            "reply_port": self.peer_port,
                            "request_ts": req_lc,
                        },
                    )
                    send_with_fixed_stamp(s, req, req_lc, req_vc)
            except Exception:
                # se não conseguiu contatar, remove da lista pendente
                with self._cv:
                    self.pending.discard(pid)

        # aguarda replies
        with self._cv:
            while self.pending and self.requesting:
                self._cv.wait(timeout=0.5)

    def handle_reply(self, from_id: str) -> None:
        with self._cv:
            if from_id in self.pending:
                self.pending.remove(from_id)
                if not self.pending:
                    self._cv.notify_all()

    def handle_request(self, msg: Dict[str, Any]) -> Optional[Tuple[str, int]]:
        """
        Decide se responde imediatamente ou defere.
        Retorna endpoint (host,port) do solicitante para reply imediato, ou None se deferido.
        """
        from_id = msg["src"].get("id", "unknown")
        payload = msg.get("payload", {}) or {}
        reply_host = str(payload.get("reply_host", "127.0.0.1"))
        reply_port = int(payload.get("reply_port", 0))
        remote_ts = int(msg.get("lc", 0))  # timestamp Lamport do REQUEST (stamp fixo)

        with self._cv:
            if not self.requesting:
                return (reply_host, reply_port)

            # critério RA: concede se o outro tem prioridade (menor ts, ou ts igual e id menor)
            my_pair = (self.request_ts, self.drone_id)
            other_pair = (remote_ts, from_id)

            if other_pair < my_pair:
                return (reply_host, reply_port)

            # caso contrário, defere para depois do release
            self.deferred[from_id] = (reply_host, reply_port)
            return None

    def release(self) -> None:
        """
        Libera a seção crítica e envia replies deferidos.
        """
        with self._cv:
            self.requesting = False
            deferred = dict(self.deferred)
            self.deferred.clear()
            self.pending.clear()
            self._cv.notify_all()

        for pid, (host, port) in deferred.items():
            try:
                with socket.create_connection((host, port), timeout=2) as s:
                    rep = make_msg(
                        kind="reply",
                        name="mutex.reply",
                        src={"type": "drone", "id": self.drone_id},
                        dst={"type": "drone", "id": pid},
                        payload={"resource": self.resource},
                    )
                    send_with_clock(s, self.clock, rep)
            except Exception:
                pass


# ----------------------------- Peer server (P2P) -----------------------------

def handle_peer_conn(conn: socket.socket, addr: Tuple[str, int], clock: LogicalClocks, mutex: MutexState) -> None:
    peer = f"{addr[0]}:{addr[1]}"
    with conn:
        for line in recv_lines(conn):
            msg, err = parse_json_line(line)
            if err:
                continue

            # Etapa 4: atualiza clocks ao receber
            clock.on_receive(msg.get("lc"), msg.get("vc"))
            local_lc, local_vc = clock.snapshot()

            name = msg["name"]
            from_id = msg["src"].get("id", "unknown")
            remote_vc = msg.get("vc", {}) or {}

            # Demonstração de concorrência via VC (apenas log)
            rel = compare_vector(remote_vc, local_vc)
            rel_txt = "CONC" if rel is None else ("A<B" if rel == -1 else ("A>B" if rel == 1 else "EQ"))

            if msg["kind"] == "command" and name == "mutex.request":
                endpoint = mutex.handle_request(msg)

                if endpoint:
                    h, p = endpoint
                    try:
                        with socket.create_connection((h, p), timeout=2) as s2:
                            rep = make_msg(
                                kind="reply",
                                name="mutex.reply",
                                src={"type": "drone", "id": mutex.drone_id},
                                dst={"type": "drone", "id": from_id},
                                payload={"resource": (msg.get("payload", {}) or {}).get("resource", "pad-1")},
                            )
                            send_with_clock(s2, clock, rep)
                        print(
                            f"{Fore.LIGHTBLUE_EX}[MUTEX]{Style.RESET_ALL} REPLY imediato -> {from_id} "
                            f"| recv L={msg.get('lc')} V={fmt_vc(remote_vc)} ({rel_txt}) -> local L={local_lc} V={fmt_vc(local_vc)}"
                        )
                    except Exception:
                        pass
                else:
                    print(
                        f"{Fore.YELLOW}[MUTEX]{Style.RESET_ALL} REQUEST de {from_id} DEFERIDO "
                        f"| recv L={msg.get('lc')} V={fmt_vc(remote_vc)} ({rel_txt}) -> local L={local_lc} V={fmt_vc(local_vc)}"
                    )

            elif msg["kind"] in ("reply", "event") and name == "mutex.reply":
                mutex.handle_reply(from_id)
                print(
                    f"{Fore.LIGHTGREEN_EX}[MUTEX]{Style.RESET_ALL} REPLY recebido de {from_id} "
                    f"| recv L={msg.get('lc')} V={fmt_vc(remote_vc)} ({rel_txt})"
                )

            else:
                # Outros tópicos peer-to-peer podem ser adicionados aqui (ex.: eleição de líder)
                pass


def start_peer_server(bind_host: str, bind_port: int, clock: LogicalClocks, mutex: MutexState) -> int:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((bind_host, bind_port))
    srv.listen()
    actual_port = srv.getsockname()[1]

    def loop():
        while True:
            conn, addr = srv.accept()
            threading.Thread(target=handle_peer_conn, args=(conn, addr, clock, mutex), daemon=True).start()

    threading.Thread(target=loop, daemon=True).start()
    return actual_port


# ----------------------------- Drone behavior -----------------------------

def send_event(conn: socket.socket, clock: LogicalClocks, drone_id: str, name: str, payload: Dict[str, Any]) -> None:
    msg = make_msg(
        kind="event",
        name=name,
        src={"type": "drone", "id": drone_id},
        dst={"type": "controller", "id": "ctrl-1"},
        payload=payload,
    )
    send_with_clock(conn, clock, msg)


def telemetry_loop(state: DroneState, clock: LogicalClocks, udp_target: Tuple[str, int]) -> None:
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    while state.running:
        time.sleep(1.0)
        with state.lock:
            if not state.in_mission:
                continue
            state.battery = max(0.0, state.battery - 0.3)
            p = {
                "x": round(state.x, 2),
                "y": round(state.y, 2),
                "battery": round(state.battery, 1),
                "mission_id": state.mission_id,
            }

        # Envio de telemetria = evento lógico (tick no send)
        msg = make_msg(kind="event", name="drone.telemetry", src={"type": "drone", "id": state.drone_id}, payload=p)
        lc, vc = clock.on_send()
        attach_clocks(msg, lc, vc)
        udp.sendto((json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8"), udp_target)


def execute_mission(state: DroneState, clock: LogicalClocks, mutex: MutexState, conn: socket.socket) -> None:
    """
    Simula deslocamento contínuo até o destino. Ao concluir, entra em seção crítica (mutex distribuído)
    para simular acesso a um recurso compartilhado (ex.: "ponto de carga" ou "ponto de recurso").
    """
    step = 1.0
    while state.running:
        time.sleep(0.5)
        with state.lock:
            if not state.in_mission:
                return
            dx = state.dest_x - state.x
            dy = state.dest_y - state.y
            dist = (dx * dx + dy * dy) ** 0.5
            if dist <= 0.8:
                state.x = state.dest_x
                state.y = state.dest_y
                mission_id = state.mission_id
                state.in_mission = False
                state.mission_id = None

                # evento: missão concluída
                send_event(conn, clock, state.drone_id, "drone.mission_complete", {"mission_id": mission_id, "pos": {"x": state.x, "y": state.y}})
                print(f"{Fore.MAGENTA}[MISSÃO]{Style.RESET_ALL} {mission_id} concluída! Posição final ({state.x},{state.y})  |  L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")

                # ---------------- Mutex: acesso ao recurso compartilhado ----------------
                print(f"{Fore.YELLOW}[MUTEX]{Style.RESET_ALL} Solicitando acesso ao recurso '{mutex.resource}'...")
                mutex.request_enter(mutex.resource)

                # seção crítica (apenas 1 drone por vez)
                print(f"{Fore.RED}{Style.BRIGHT}[CS]{Style.RESET_ALL} Entrou na seção crítica ({mutex.resource}). Executando operação exclusiva...")
                time.sleep(2.0)
                print(f"{Fore.RED}{Style.BRIGHT}[CS]{Style.RESET_ALL} Saindo da seção crítica ({mutex.resource}).")
                mutex.release()

                return

            ux, uy = dx / dist, dy / dist
            state.x += ux * step
            state.y += uy * step


def control_reader(conn: socket.socket, state: DroneState, clock: LogicalClocks, mutex: MutexState) -> None:
    for line in recv_lines(conn):
        msg, err = parse_json_line(line)
        if err:
            continue

        # Etapa 4: atualiza clocks ao receber
        clock.on_receive(msg.get("lc"), msg.get("vc"))

        if msg["kind"] == "command" and msg["name"] == "controller.assign_mission":
            payload = msg.get("payload", {}) or {}
            mid = payload.get("mission_id")
            dest = payload.get("dest", {}) or {}

            with state.lock:
                state.mission_id = mid
                state.dest_x = float(dest.get("x", 0))
                state.dest_y = float(dest.get("y", 0))
                state.in_mission = True

            print(f"{Fore.YELLOW}[NOVO DESTINO]{Style.RESET_ALL} {mid} → ({dest.get('x')},{dest.get('y')})  |  recv L={msg.get('lc')} V={fmt_vc(msg.get('vc', {}))}")

            # evento de ACK
            send_event(conn, clock, state.drone_id, "drone.mission_ack", {"mission_id": mid, "status": "accepted"})

            # executa missão em thread
            threading.Thread(target=execute_mission, args=(state, clock, mutex, conn), daemon=True).start()

    state.running = False


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("drone_id", nargs="?", default="drone-1")
    ap.add_argument("--ns-host", default="127.0.0.1")
    ap.add_argument("--ns-port", type=int, default=4000)

    # fallback estático (se NameServer falhar)
    ap.add_argument("--static-controller-host", default=None)
    ap.add_argument("--static-controller-port", type=int, default=5000)
    ap.add_argument("--static-telemetry-host", default=None)
    ap.add_argument("--static-telemetry-port", type=int, default=6000)

    # P2P / mutex
    ap.add_argument("--peer-bind-host", default="0.0.0.0", help="bind do servidor peer (P2P)")
    ap.add_argument("--peer-port", type=int, default=0, help="porta do servidor peer (0 = aleatória)")
    ap.add_argument("--public-host", default="127.0.0.1", help="host publicado no NameServer para peers (IP acessível pelos outros drones)")
    ap.add_argument("--mutex-resource", default="pad-1", help="nome do recurso compartilhado (simulado)")
    args = ap.parse_args()

    drone_id = args.drone_id
    banner(f"Drone {drone_id} inicializando")

    clock = LogicalClocks(pid=drone_id)
    state = DroneState(drone_id=drone_id)

    # Inicializa mutex (peer_port real será definido após start_peer_server)
    mutex = MutexState(
        drone_id=drone_id,
        clock=clock,
        ns_host=args.ns_host,
        ns_port=args.ns_port,
        public_host=args.public_host,
        peer_port=args.peer_port,
        resource=args.mutex_resource,
    )

    # Inicia servidor peer e registra no NameServer
    actual_peer_port = start_peer_server(args.peer_bind_host, args.peer_port, clock, mutex)
    mutex.peer_port = actual_peer_port

    try:
        svc = f"drone_peer.{drone_id}"
        ns_register(clock, args.ns_host, args.ns_port, svc, args.public_host, actual_peer_port, "tcp", drone_id, meta={"role": "peer"})
        print(f"{Fore.CYAN}[PEER]{Style.RESET_ALL} Registrado {svc} em {args.public_host}:{actual_peer_port}  |  L={clock.snapshot()[0]} V={fmt_vc(clock.snapshot()[1])}")
    except Exception as e:
        print(f"{Fore.RED}[AVISO]{Style.RESET_ALL} Não foi possível registrar peer no NameServer ({e}). Mutex P2P pode falhar.")

    # Descoberta do Controller/Telemetry
    if args.static_controller_host is None:
        ctrl = ns_lookup(clock, args.ns_host, args.ns_port, "drone_controller", drone_id)
        tel = ns_lookup(clock, args.ns_host, args.ns_port, "drone_telemetry", drone_id)
        ctrl_host, ctrl_port = ctrl["host"], int(ctrl["port"])
        tel_host, tel_port = tel["host"], int(tel["port"])
    else:
        ctrl_host, ctrl_port = args.static_controller_host, int(args.static_controller_port)
        tel_host = args.static_telemetry_host or ctrl_host
        tel_port = int(args.static_telemetry_port)

    print(f"{Fore.CYAN}[DISCOVERY]{Style.RESET_ALL} Controller={ctrl_host}:{ctrl_port} | Telemetry={tel_host}:{tel_port}")

    # Conecta no controlador
    conn = socket.create_connection((ctrl_host, ctrl_port), timeout=5)
    conn.settimeout(None)
    print(f"{Fore.GREEN}[CONECTADO]{Style.RESET_ALL} ao controlador")

    # Envia registro (command)
    reg = make_msg(
        kind="command",
        name="drone.register",
        src={"type": "drone", "id": drone_id},
        dst={"type": "controller", "id": "ctrl-1"},
        payload={"capabilities": {"max_speed": 1.0, "battery_full": 100.0, "peer_port": actual_peer_port}},
    )
    send_with_clock(conn, clock, reg)

    # Telemetria (UDP stream)
    threading.Thread(target=telemetry_loop, args=(state, clock, (tel_host, tel_port)), daemon=True).start()

    # Loop de leitura do canal de controle
    try:
        control_reader(conn, state, clock, mutex)
    except KeyboardInterrupt:
        print(f"{Fore.RED}[STOP]{Style.RESET_ALL} Drone encerrando...")
    finally:
        state.running = False
        try:
            conn.close()
        except Exception:
            pass
        time.sleep(0.2)


if __name__ == "__main__":
    main()

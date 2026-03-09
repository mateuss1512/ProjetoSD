from __future__ import annotations

import argparse
import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Set

import nats
from colorama import Fore, Style, init

from messaging import (
    LogicalClocks,
    attach_clocks,
    dumps_json_bytes,
    fmt_vc,
    make_msg,
    parse_json_bytes,
)

init(autoreset=True)

# Subjects
SUB_REGISTER = "dronenet.register"
SUB_EVENT = "dronenet.event"
SUB_CMD_PREFIX = "dronenet.cmd"          # + .<drone_id>
SUB_TELEMETRY_PREFIX = "dronenet.telemetry"  # + .<drone_id>
SUB_PRESENCE = "dronenet.presence"

SUB_MUTEX_REQ = "dronenet.mutex.req"
SUB_MUTEX_REP_PREFIX = "dronenet.mutex.rep"  # + .<drone_id>

RESOURCE_NAME = "pad-1"  # recurso compartilhado simulado

def banner(txt: str) -> None:
    print(f"\n{Style.BRIGHT}{Fore.CYAN}{'='*10} {txt} {'='*10}{Style.RESET_ALL}")

def log(tag: str, msg: str, color=Fore.CYAN) -> None:
    print(f"{color}[{tag}]{Style.RESET_ALL} {msg}")

async def publish_with_clock(nc, clock: LogicalClocks, subject: str, msg: Dict[str, Any]) -> None:
    lc, vc = clock.on_send()
    attach_clocks(msg, lc, vc)
    await nc.publish(subject, dumps_json_bytes(msg))

async def publish_fixed(nc, subject: str, msg: Dict[str, Any], lc: int, vc: Dict[str, int]) -> None:
    """Publica sem tick extra (útil quando queremos manter request_ts estável)."""
    attach_clocks(msg, lc, vc)
    await nc.publish(subject, dumps_json_bytes(msg))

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

    # Mutex state (Ricart-Agrawala)
    requesting: bool = False
    in_cs: bool = False
    request_ts: int = 0
    request_id: str = ""
    peers_snapshot: Set[str] = field(default_factory=set)
    replies_received: Set[str] = field(default_factory=set)
    deferred: Set[str] = field(default_factory=set)

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    peers: Set[str] = field(default_factory=set)  # conhecidos via presence

def mission_step(state: DroneState, step: float = 1.0):
    dx = state.dest_x - state.x
    dy = state.dest_y - state.y
    dist = (dx*dx + dy*dy) ** 0.5
    if dist <= 0.8:
        state.x = state.dest_x
        state.y = state.dest_y
        return True
    ux, uy = dx/dist, dy/dist
    state.x += ux * step
    state.y += uy * step
    return False

async def telemetry_loop(nc, clock: LogicalClocks, state: DroneState):
    subject = f"{SUB_TELEMETRY_PREFIX}.{state.drone_id}"
    while state.running:
        await asyncio.sleep(1.0)
        async with state.lock:
            if not state.in_mission:
                continue
            state.battery = max(0.0, state.battery - 0.3)
            payload = {
                "x": round(state.x, 2),
                "y": round(state.y, 2),
                "battery": round(state.battery, 1),
                "mission_id": state.mission_id,
            }
        msg = make_msg(kind="event", name="drone.telemetry",
                       src={"type": "drone", "id": state.drone_id},
                       payload=payload)
        await publish_with_clock(nc, clock, subject, msg)

async def presence_loop(nc, clock: LogicalClocks, state: DroneState):
    """Anuncia presença periodicamente para facilitar lista de peers."""
    while state.running:
        msg = make_msg(kind="event", name="drone.presence",
                       src={"type":"drone","id": state.drone_id},
                       payload={"status":"online"})
        await publish_with_clock(nc, clock, SUB_PRESENCE, msg)
        await asyncio.sleep(5.0)

# -------------------------- Mutex (Ricart-Agrawala via NATS) --------------------------

async def request_mutex(nc, clock: LogicalClocks, state: DroneState, resource: str = RESOURCE_NAME):
    """Solicita entrada na seção crítica."""
    async with state.lock:
        if state.requesting or state.in_cs:
            return
        # snapshot de peers conhecidos (exclui self)
        peers = {p for p in state.peers if p != state.drone_id}
        state.peers_snapshot = set(peers)
        state.replies_received = set()
        state.deferred = set()
        state.requesting = True
        # evento interno: define timestamp da requisição
        ts, vc = clock.tick()
        state.request_ts = ts
        state.request_id = f"req-{state.drone_id}-{int(time.time()*1000)}"
        req_id = state.request_id
        req_ts = state.request_ts
        req_vc = vc

    log("MUTEX", f"[ricart-agrawala] REQUEST broadcast → {sorted(state.peers_snapshot)} | ts={req_ts}", Fore.YELLOW)

    # broadcast de request (1 publish)
    req = make_msg(
        kind="command",
        name="mutex.request",
        src={"type":"drone","id": state.drone_id},
        payload={"resource": resource, "request_id": req_id, "request_ts": req_ts}
    )
    await publish_fixed(nc, SUB_MUTEX_REQ, req, req_ts, req_vc)

    # aguarda replies
    while True:
        async with state.lock:
            pending = state.peers_snapshot - state.replies_received
            if not pending:
                state.in_cs = True
                break
        await asyncio.sleep(0.05)

    log("CS", f"[exclusão mútua] ENTROU na seção crítica '{resource}' — apenas este drone aqui", Fore.MAGENTA)
    await asyncio.sleep(3.0)  # simula operação exclusiva
    log("CS", f"[exclusão mútua] SAINDO — enviando REPLYs deferidos", Fore.MAGENTA)

    # libera
    async with state.lock:
        state.in_cs = False
        state.requesting = False
        to_release = set(state.deferred)
        state.deferred.clear()

    # envia replies deferidos
    for peer_id in sorted(to_release):
        rep = make_msg(
            kind="reply",
            name="mutex.reply",
            src={"type":"drone","id": state.drone_id},
            dst={"type":"drone","id": peer_id},
            payload={"resource": resource, "request_id": req_id}
        )
        await publish_with_clock(nc, clock, f"{SUB_MUTEX_REP_PREFIX}.{peer_id}", rep)
        log("MUTEX", f"[ricart-agrawala] REPLY deferido liberado → {peer_id}", Fore.YELLOW)

async def handle_mutex_request(nc, clock: LogicalClocks, state: DroneState, msg: Dict[str, Any]):
    from_id = msg["src"]["id"]
    payload = msg.get("payload") or {}
    resource = payload.get("resource")
    req_id = payload.get("request_id")
    req_ts = int(payload.get("request_ts", 0))

    if from_id == state.drone_id:
        return

    async with state.lock:
        # prioridade do outro
        other_pair = (req_ts, from_id)
        my_pair = (state.request_ts, state.drone_id)

        should_defer = False
        if state.in_cs:
            should_defer = True
        elif state.requesting and resource == RESOURCE_NAME:
            # se eu tenho prioridade (menor par), eu adio o reply
            if my_pair < other_pair:
                should_defer = True

        if should_defer:
            state.deferred.add(from_id)
            log("MUTEX", f"[ricart-agrawala] REQUEST de {from_id} DEFERIDO | meu_ts={state.request_ts} < ts_deles={req_ts}", Fore.YELLOW)
            return

    # reply imediato
    rep = make_msg(
        kind="reply",
        name="mutex.reply",
        src={"type":"drone","id": state.drone_id},
        dst={"type":"drone","id": from_id},
        payload={"resource": resource, "request_id": req_id}
    )
    await publish_with_clock(nc, clock, f"{SUB_MUTEX_REP_PREFIX}.{from_id}", rep)
    log("MUTEX", f"[ricart-agrawala] REPLY → {from_id} (sem conflito)", Fore.YELLOW)

async def handle_mutex_reply(state: DroneState, msg: Dict[str, Any]):
    from_id = msg["src"]["id"]
    payload = msg.get("payload") or {}
    req_id = payload.get("request_id")

    async with state.lock:
        if state.requesting and req_id == state.request_id:
            state.replies_received.add(from_id)

# -------------------------- Mission execution --------------------------

async def execute_mission(nc, clock: LogicalClocks, state: DroneState):
    while state.running:
        await asyncio.sleep(0.5)
        async with state.lock:
            if not state.in_mission:
                return
            arrived = mission_step(state)
            if arrived:
                mid = state.mission_id
                pos = {"x": round(state.x, 2), "y": round(state.y, 2)}
                state.in_mission = False
                state.mission_id = None
            else:
                continue

        # fora do lock: publica conclusão
        evt = make_msg(kind="event", name="drone.mission_complete",
                       src={"type":"drone","id": state.drone_id},
                       payload={"mission_id": mid, "pos": pos})
        await publish_with_clock(nc, clock, SUB_EVENT, evt)
        log("DONE", f"[evento] missão {mid} concluída → publicando em drone.event.<id>", Fore.MAGENTA)

        # Após completar, tenta acessar recurso compartilhado
        await request_mutex(nc, clock, state, RESOURCE_NAME)

async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("drone_id", nargs="?", default="drone-1")
    ap.add_argument("--nats-url", default="nats://127.0.0.1:4222")
    args = ap.parse_args()

    drone_id = args.drone_id
    clock = LogicalClocks(pid=drone_id)
    state = DroneState(drone_id=drone_id)

    banner(f"Drone {drone_id} (Etapa 5) - NATS")
    log("NATS", f"Conectando ao middleware {args.nats_url} ...")
    nc = await nats.connect(args.nats_url, name=f"drone-{drone_id}")
    log("NATS", "Middleware ativo — sem sockets diretos, sem NameServer", Fore.GREEN)

    # Subscribe: comandos do Controller
    async def on_cmd(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            log("CMD", f"Mensagem inválida: {err}", Fore.RED)
            return

        # atualiza clocks
        lc_in = msg.get("lc")
        vc_in = msg.get("vc")
        lc_now, vc_now = clock.on_receive(lc_in, vc_in)

        if msg["kind"] == "command" and msg["name"] == "controller.assign_mission":
            payload = msg.get("payload") or {}
            mid = payload.get("mission_id")
            dest = payload.get("dest") or {}
            async with state.lock:
                state.mission_id = mid
                state.dest_x = float(dest.get("x", 0))
                state.dest_y = float(dest.get("y", 0))
                state.in_mission = True
            log("CMD", f"[lamport] missão recebida | lc_ctrl={lc_in} → lc_drone={lc_now}  dest=({dest.get('x')},{dest.get('y')})", Fore.CYAN)

            # ACK
            evt = make_msg(kind="event", name="drone.mission_ack",
                           src={"type":"drone","id": drone_id},
                           payload={"mission_id": mid, "status":"accepted"})
            await publish_with_clock(nc, clock, SUB_EVENT, evt)

            # inicia execução (task)
            asyncio.create_task(execute_mission(nc, clock, state))

    await nc.subscribe(f"{SUB_CMD_PREFIX}.{drone_id}", cb=on_cmd)

    # Subscribe: presence (para manter lista de peers)
    async def on_presence(nats_msg):
            msg, err = parse_json_bytes(nats_msg.data)
            if err:
                return
            lc_in = msg.get("lc")
            vc_in = msg.get("vc")
            clock.on_receive(lc_in, vc_in)
            pid = msg["src"]["id"]
            async with state.lock:
                if pid != drone_id:
                    state.peers.add(pid)

    await nc.subscribe(SUB_PRESENCE, cb=on_presence)

    # Subscribe: mutex requests (broadcast)
    async def on_mutex_req(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            return
        # clocks update
        lc_in = msg.get("lc")
        vc_in = msg.get("vc")
        clock.on_receive(lc_in, vc_in)
        if msg.get("name") == "mutex.request":
            await handle_mutex_request(nc, clock, state, msg)

    await nc.subscribe(SUB_MUTEX_REQ, cb=on_mutex_req)

    # Subscribe: mutex replies para mim
    async def on_mutex_rep(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            return
        lc_in = msg.get("lc")
        vc_in = msg.get("vc")
        clock.on_receive(lc_in, vc_in)
        if msg.get("name") == "mutex.reply":
            await handle_mutex_reply(state, msg)

    await nc.subscribe(f"{SUB_MUTEX_REP_PREFIX}.{drone_id}", cb=on_mutex_rep)

    # Anuncia presença antes de registrar — garante peers_snapshot populado no primeiro mutex
    presence_msg = make_msg(kind="event", name="drone.presence",
                            src={"type":"drone","id": drone_id},
                            payload={"status":"online"})
    await publish_with_clock(nc, clock, SUB_PRESENCE, presence_msg)
    log("DISC", "[service discovery] presença anunciada via NATS presence", Fore.CYAN)
    await asyncio.sleep(0.2)  # aguarda outros drones processarem o presence

    # Publica registro (para o Controller)
    reg = make_msg(kind="command", name="drone.register",
                   src={"type":"drone","id": drone_id},
                   dst={"type":"controller","id":"ctrl-1"},
                   payload={"capabilities": {"max_speed": 1.0, "battery_full": 100.0}})
    await publish_with_clock(nc, clock, SUB_REGISTER, reg)
    log("DISC", "[pub/sub] registro publicado em drone.register → controller reage via sub", Fore.GREEN)

    # Inicia loops
    tasks = [
        asyncio.create_task(telemetry_loop(nc, clock, state)),
        asyncio.create_task(presence_loop(nc, clock, state)),
    ]

    log("READY", f"Subscriptions: drone.{drone_id}.command | dronenet.mutex.req | dronenet.presence", Fore.GREEN)
    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        log("STOP", "Encerrando drone...", Fore.YELLOW)
    finally:
        async with state.lock:
            state.running = False
        for t in tasks:
            t.cancel()
        await nc.drain()

if __name__ == "__main__":
    asyncio.run(main())

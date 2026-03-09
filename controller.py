from __future__ import annotations

import argparse
import asyncio
import random
import time
from typing import Any, Dict, Optional

import nats
from colorama import Fore, Style, init

from messaging import (
    LogicalClocks,
    attach_clocks,
    compare_vector,
    dumps_json_bytes,
    fmt_vc,
    make_msg,
    parse_json_bytes,
)

init(autoreset=True)

# Subjects (NATS)
SUB_REGISTER = "dronenet.register"
SUB_EVENT = "dronenet.event"
SUB_TELEMETRY_WILDCARD = "dronenet.telemetry.*"
SUB_CMD_PREFIX = "dronenet.cmd"  # + .<drone_id>

def banner(txt: str) -> None:
    print(f"\n{Style.BRIGHT}{Fore.CYAN}{'='*12} {txt} {'='*12}{Style.RESET_ALL}")

def log_info(tag: str, msg: str) -> None:
    print(f"{Fore.CYAN}[{tag}]{Style.RESET_ALL} {msg}")

def log_ok(tag: str, msg: str) -> None:
    print(f"{Fore.GREEN}[{tag}]{Style.RESET_ALL} {msg}")

def log_warn(tag: str, msg: str) -> None:
    print(f"{Fore.YELLOW}[{tag}]{Style.RESET_ALL} {msg}")

def log_evt(tag: str, msg: str) -> None:
    print(f"{Fore.MAGENTA}[{tag}]{Style.RESET_ALL} {msg}")

# ── Filtro de telemetria ─────────────────────────────────────────────────
# Telemetria só é impressa quando detecta evento distribuído notável:
# [VC:CONCORRENTE] ou relação causal entre drones.
# Telemetria "silenciosa" (sem relação VC) é descartada.

def update_tel(drone_id: str, line: str, vc_note: str) -> None:
    """Imprime telemetria apenas quando há algo distribuído para mostrar."""
    if vc_note:
        print(line)

def generate_mission(drone_id: str) -> Dict[str, Any]:
    x = random.randint(-20, 20)
    y = random.randint(-20, 20)
    return {
        "mission_id": f"m-{int(time.time()*1000)}-{random.randint(100,999)}",
        "dest": {"x": x, "y": y},
        "assigned_to": drone_id,
    }

async def publish_with_clock(nc, clock: LogicalClocks, subject: str, msg: Dict[str, Any]) -> None:
    lc, vc = clock.on_send()
    attach_clocks(msg, lc, vc)
    await nc.publish(subject, dumps_json_bytes(msg))

async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--nats-url", default="nats://127.0.0.1:4222")
    ap.add_argument("--controller-id", default="ctrl-1")
    args = ap.parse_args()

    ctrl_id = args.controller_id
    clock = LogicalClocks(pid=ctrl_id)

    banner("Controller (Etapa 5) - NATS Middleware")
    log_info("NATS", f"Conectando ao middleware {args.nats_url} ...")
    nc = await nats.connect(args.nats_url, name=f"controller-{ctrl_id}")
    log_ok("NATS", "Middleware ativo — transporte pub/sub substituindo sockets TCP/UDP")

    # Estado para comparação de VCs
    last_vc: Dict[str, Dict[str, int]] = {}  # drone_id -> vc
    known_drones: set[str] = set()

    async def handle_register(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            log_warn("REG", f"Mensagem inválida: {err}")
            return

        # Atualiza clocks pelo recebimento
        lc_in = msg.get("lc")
        vc_in = msg.get("vc")
        lc_now, vc_now = clock.on_receive(lc_in, vc_in)

        drone_id = msg["src"]["id"]
        known_drones.add(drone_id)
        caps = (msg.get("payload") or {}).get("capabilities", {})

        log_ok("DISC", f"[service discovery] '{drone_id}' registrado via NATS subject | L={lc_now}")

        # Envia missão (command) para o drone via subject direto
        mission = generate_mission(drone_id)
        cmd = make_msg(
            kind="command",
            name="controller.assign_mission",
            src={"type": "controller", "id": ctrl_id},
            dst={"type": "drone", "id": drone_id},
            payload={"mission_id": mission["mission_id"], "dest": mission["dest"]},
        )
        await publish_with_clock(nc, clock, f"{SUB_CMD_PREFIX}.{drone_id}", cmd)
        log_info("CMD", f"[pub/sub p2p] missão -> {drone_id} dest={mission['dest']} | L={clock.snapshot()[0]}")

    async def handle_event(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            log_warn("EVT", f"Mensagem inválida: {err}")
            return

        lc_in = msg.get("lc")
        vc_in = msg.get("vc")
        lc_now, vc_now = clock.on_receive(lc_in, vc_in)

        name = msg["name"]
        drone_id = msg["src"]["id"]
        payload = msg.get("payload") or {}

        if name == "drone.mission_ack":
            log_evt("ACK", f"[async] {drone_id} confirmou recebimento | lc_drone={lc_in} lc_ctrl={lc_now}")
        elif name == "drone.mission_complete":
            pos = payload.get("pos")
            mid = payload.get("mission_id")
            log_evt("DONE", f"[lamport] {drone_id} concluiu missão | lc_drone={lc_in} → lc_ctrl={lc_now}  (ctrl sempre > drone = causalidade OK)")

            # opcional: atribui nova missão após pequena pausa
            await asyncio.sleep(0.3)
            mission = generate_mission(drone_id)
            cmd = make_msg(
                kind="command",
                name="controller.assign_mission",
                src={"type": "controller", "id": ctrl_id},
                dst={"type": "drone", "id": drone_id},
                payload={"mission_id": mission["mission_id"], "dest": mission["dest"]},
            )
            await publish_with_clock(nc, clock, f"{SUB_CMD_PREFIX}.{drone_id}", cmd)
            log_info("CMD", f"[pub/sub p2p] missão -> {drone_id} dest={mission['dest']} | L={clock.snapshot()[0]}")
        else:
            log_info("EVT", f"{drone_id} enviou {name} | recv L={lc_in} -> local L={lc_now}")

    async def handle_telemetry(nats_msg):
        msg, err = parse_json_bytes(nats_msg.data)
        if err:
            log_warn("TEL", f"Mensagem inválida: {err}")
            return

        lc_in = msg.get("lc")
        vc_in = msg.get("vc") or {}
        lc_now, vc_now = clock.on_receive(lc_in, vc_in)

        drone_id = msg["src"]["id"]
        payload = msg.get("payload") or {}
        batt = float(payload.get("battery", 0.0))
        bar = "█" * (int(batt) // 10) + "░" * (10 - int(batt) // 10)

        # Comparação de VC com o último VC de outro drone (para mostrar concorrência/causalidade)
        vc_note = ""
        other_id = None
        for did in last_vc.keys():
            if did != drone_id:
                other_id = did
                break
        if other_id is not None:
            cmp = compare_vector(vc_in, last_vc[other_id])
            if cmp is None:
                vc_note = f"{Fore.YELLOW}[VC:CONCORRENTE]{Style.RESET_ALL} {drone_id} || {other_id}  ← eventos simultâneos sem causalidade"
            elif cmp == -1:
                vc_note = f"{Fore.GREEN}[VC:CAUSAL]{Style.RESET_ALL} {drone_id} → {other_id}  ← aconteceu-antes"
            elif cmp == 1:
                vc_note = f"{Fore.GREEN}[VC:CAUSAL]{Style.RESET_ALL} {other_id} → {drone_id}  ← aconteceu-antes"
            else:
                vc_note = f"{Fore.WHITE}[VC:IGUAL]{Style.RESET_ALL}"

        last_vc[drone_id] = dict(vc_in)

        # Abrevia mission_id para as últimas 6 chars para não poluir
        vc_suffix = f" {vc_note}" if vc_note else ""
        line = (
            f"{Fore.GREEN}[VC]{Style.RESET_ALL} "
            f"{drone_id:<10} "
            f"pos=({payload.get('x'):>7},{payload.get('y'):>7}) "
            f"L={lc_now:<4}"
            f"{vc_suffix}"
        )
        update_tel(drone_id, line, vc_note)

    # Subscriptions
    await nc.subscribe(SUB_REGISTER, cb=handle_register)
    await nc.subscribe(SUB_EVENT, cb=handle_event)
    await nc.subscribe(SUB_TELEMETRY_WILDCARD, cb=handle_telemetry)

    log_ok("READY", "Subjects ativos: drone.register | drone.event.> | drone.telemetry.*")
    
    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        log_warn("CTRL", "Encerrando...")
    finally:
        await nc.drain()

if __name__ == "__main__":
    asyncio.run(main())

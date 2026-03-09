from __future__ import annotations

import json
import socket
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple, Iterable, Union

PROTOCOL_VERSION = 1
KIND_VALUES = {"command", "event", "reply", "error"}


# --------------------------- Timestamps/IDs ---------------------------

def iso_ts() -> str:
    # ISO 8601 com timezone local (mantém offset)
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def new_id() -> str:
    return str(uuid.uuid4())


# --------------------------- Logical Clocks (Etapa 4) ---------------------------

VectorClock = Dict[str, int]

@dataclass
class LogicalClocks:
    """
    Mantém:
    - Lamport clock (lc)
    - Vector clock (vc) como dict dinâmica (não exige N fixo).

    Regras:
    - Evento interno / envio: incrementa Lamport e incrementa entrada do próprio pid no vetor.
    - Recebimento: lamport = max(lamport, lc_in) + 1; vetor = max por componente; depois incrementa o próprio pid.
    """
    pid: str
    lamport: int = 0
    vector: VectorClock = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def _ensure_self(self) -> None:
        if self.pid not in self.vector:
            self.vector[self.pid] = 0

    def tick(self) -> Tuple[int, VectorClock]:
        """Evento interno (ou antes de enviar)."""
        with self._lock:
            self._ensure_self()
            self.lamport += 1
            self.vector[self.pid] += 1
            return self.lamport, dict(self.vector)

    def on_send(self) -> Tuple[int, VectorClock]:
        """Atualiza relógios para um envio e retorna os stamps a anexar."""
        return self.tick()

    def on_receive(self, lc_in: Optional[int], vc_in: Optional[VectorClock]) -> Tuple[int, VectorClock]:
        """Atualiza relógios ao receber uma mensagem."""
        with self._lock:
            self._ensure_self()

            if isinstance(lc_in, int):
                self.lamport = max(self.lamport, lc_in)

            if isinstance(vc_in, dict):
                for k, v in vc_in.items():
                    try:
                        vi = int(v)
                    except Exception:
                        continue
                    self.vector[k] = max(self.vector.get(k, 0), vi)

            # passo do receive (+1) e "evento local" do recebimento
            self.lamport += 1
            self.vector[self.pid] = self.vector.get(self.pid, 0) + 1
            return self.lamport, dict(self.vector)

    def snapshot(self) -> Tuple[int, VectorClock]:
        with self._lock:
            self._ensure_self()
            return self.lamport, dict(self.vector)


def attach_clocks(msg: Dict[str, Any], lc: int, vc: VectorClock) -> None:
    msg["lc"] = lc
    msg["vc"] = vc


def compare_vector(a: VectorClock, b: VectorClock) -> Optional[int]:
    """
    Retorna:
      -1 se a aconteceu-antes de b (a <= b e a != b)
       1 se b aconteceu-antes de a
       0 se iguais
       None se concorrentes/simultâneos (incomparáveis)
    """
    keys = set(a.keys()) | set(b.keys())
    a_le_b = True
    b_le_a = True
    a_eq_b = True
    for k in keys:
        av = a.get(k, 0)
        bv = b.get(k, 0)
        if av > bv:
            a_le_b = False
        if bv > av:
            b_le_a = False
        if av != bv:
            a_eq_b = False

    if a_eq_b:
        return 0
    if a_le_b:
        return -1
    if b_le_a:
        return 1
    return None


def fmt_vc(vc: VectorClock, limit: int = 6) -> str:
    """Formata vector clock em uma string curta para logs."""
    items = sorted(vc.items(), key=lambda kv: kv[0])
    if len(items) > limit:
        head = items[:limit]
        return "{" + ", ".join(f"{k}:{v}" for k, v in head) + ", ...}"
    return "{" + ", ".join(f"{k}:{v}" for k, v in items) + "}"


# --------------------------- Message envelope ---------------------------

def make_msg(
    *,
    kind: str,
    name: str,
    src: Dict[str, str],
    dst: Optional[Dict[str, str]] = None,
    payload: Optional[Dict[str, Any]] = None,
    reply_to: Optional[str] = None,
    mid: Optional[str] = None,
    ts: Optional[str] = None,
    v: int = PROTOCOL_VERSION,
) -> Dict[str, Any]:
    if kind not in KIND_VALUES:
        raise ValueError(f"kind inválido: {kind}")
    msg: Dict[str, Any] = {
        "v": v,
        "id": mid or new_id(),
        "ts": ts or iso_ts(),
        "kind": kind,
        "name": name,
        "src": src,
    }
    if dst is not None:
        msg["dst"] = dst
    if reply_to is not None:
        msg["reply_to"] = reply_to
    if payload is not None:
        msg["payload"] = payload
    return msg


def validate_msg(msg: Dict[str, Any]) -> Tuple[bool, str]:
    # validação mínima, suficiente para depuração
    if not isinstance(msg, dict):
        return False, "msg não é dict"
    for k in ("v", "id", "ts", "kind", "name", "src"):
        if k not in msg:
            return False, f"campo obrigatório ausente: {k}"
    if msg["v"] != PROTOCOL_VERSION:
        return False, f"versão não suportada: {msg['v']}"
    if msg["kind"] not in KIND_VALUES:
        return False, f"kind inválido: {msg['kind']}"
    if not isinstance(msg["src"], dict) or "id" not in msg["src"] or "type" not in msg["src"]:
        return False, "src inválido"

    # Etapa 4 (opcionais): lc/vc
    if "lc" in msg and not isinstance(msg["lc"], int):
        return False, "lc deve ser int"
    if "vc" in msg and not isinstance(msg["vc"], dict):
        return False, "vc deve ser dict"

    return True, "ok"


# --------------------------- TCP NDJSON helpers ---------------------------

def send_ndjson(sock: socket.socket, msg: Dict[str, Any]) -> None:
    data = (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")
    sock.sendall(data)


def recv_lines(sock: socket.socket, bufsize: int = 4096):
    """
    Generator: lê do socket e produz linhas completas (terminadas em '\n').
    """
    buffer = b""
    while True:
        chunk = sock.recv(bufsize)
        if not chunk:
            break
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            yield line.decode("utf-8", errors="replace").strip()


def parse_json_line(line: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not line:
        return None, "linha vazia"
    try:
        msg = json.loads(line)
    except json.JSONDecodeError as e:
        return None, f"json inválido: {e}"
    ok, why = validate_msg(msg)
    if not ok:
        return None, why
    return msg, None


# --------------------------- NATS/Bytes helpers (Etapa 5) ---------------------------


def dumps_json_bytes(msg: Dict[str, Any]) -> bytes:
    """Serializa mensagem para bytes UTF-8 (sem newline). Útil para NATS."""
    return json.dumps(msg, ensure_ascii=False).encode("utf-8")


def parse_json_bytes(data: bytes) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Parse/valida uma mensagem em JSON (bytes). Útil para NATS."""
    try:
        line = data.decode("utf-8", errors="replace").strip()
    except Exception as e:
        return None, f"decode inválido: {e}"
    return parse_json_line(line)

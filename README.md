# DroneNet – Etapa 5 (Middleware NATS) – Sistemas Distribuídos

Nesta etapa final, o DroneNet integra um middleware real: **NATS** (pub/sub).
A comunicação que antes era feita via sockets diretos (TCP/UDP e P2P) passa a ser feita via **subjects** no NATS.

## O que foi integrado com NATS

- **Controle (comandos)**:
  - Controller publica comandos em `dronenet.cmd.<drone_id>`
  - Drone assina `dronenet.cmd.<drone_id>` e executa a missão

- **Eventos**:
  - Drone publica eventos em `dronenet.event` (ACK e COMPLETE)
  - Controller assina `dronenet.event`

- **Telemetria (fluxo)**:
  - Drone publica em `dronenet.telemetry.<drone_id>`
  - Controller assina `dronenet.telemetry.*`

- **Presença/descoberta de peers (para mutex)**:
  - Drones publicam `dronenet.presence` periodicamente
  - Drones assinam `dronenet.presence` para montar a lista de peers

- **Exclusão mútua distribuída (Ricart–Agrawala simplificado, Etapa 4) via NATS**:
  - Request broadcast: `dronenet.mutex.req`
  - Reply por drone: `dronenet.mutex.rep.<drone_id>`

## Requisitos

- Python 3.10+
- Dependências:
  ```bash
  pip install nats-py colorama
  ```

## 1) Iniciar o NATS Server

### Opção A: Docker
```bash
docker run -p 4222:4222 -p 8222:8222 --name nats-server -ti nats:latest
```

### Opção B: Binário nats-server
Se você tiver o `nats-server` instalado, basta executar:
```bash
nats-server
```

## 2) Executar o DroneNet (NATS)

Abra 3 terminais:

### Controller
```bash
python controller.py --nats-url nats://127.0.0.1:4222
```

### Drones (rode 2+ para ver concorrência e mutex)
```bash
python drone.py drone-1 --nats-url nats://127.0.0.1:4222
python drone.py drone-2 --nats-url nats://127.0.0.1:4222
```

## O que observar nos logs

- Todas as mensagens exibem **Lamport (L=...)** e **Vector (V=...)**
- No Controller, a telemetria pode indicar **concorrência** via VC
- Nos Drones, observe o mutex:
  - `REQUEST ...`
  - `DEFERIDO`
  - `[CS] Entrou na seção crítica`
  - `[CS] Saindo...`
  - Apenas **um drone por vez** entra na seção crítica do recurso `pad-1`

## Arquivos legados (Etapa 4)
- `controller_socket.py` e `drone_socket.py`: versão anterior usando sockets diretos + NameServer.
- `README_stage4.md`: instruções da etapa anterior.

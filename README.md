# 🐰 Demo Interativa de RabbitMQ — Publish / Subscribe

Aplicação para **demonstrar RabbitMQ em aula** de forma interativa e visual.
Um **dashboard web** mostra, em tempo real, um *publisher* enviando mensagens e
**N subscribers** recebendo, cada um num painel próprio. Quase tudo é
configurável na tela: tipo de exchange, routing keys, prefetch, ack, etc.

Também há **scripts de terminal** (`cli/`) para a demonstração clássica de
"abra vários terminais".

> 📖 **Novo na ferramenta ou quer entender os conceitos?** Leia o
> **[GUIA.md](GUIA.md)** — explica cada tipo de exchange, ack/nack, filas,
> prefetch e **todos os campos do dashboard**, com analogias. É a cola de aula.

> Cada publisher e cada subscriber roda em sua **própria thread** com sua
> **própria conexão** com o broker — exatamente como recomenda o RabbitMQ.

---

## ✅ Pré-requisitos

- **Docker** + **Docker Compose** (para subir o RabbitMQ)
- **Python 3.10+**

Não precisa instalar RabbitMQ na máquina: ele sobe num container.

---

## 🚀 Como rodar (1 comando)

```bash
./run.sh
```

Isso vai: subir o RabbitMQ no Docker, criar um *virtualenv*, instalar as
dependências e iniciar o dashboard.

- **Dashboard:** http://localhost:8000
- **Management UI do RabbitMQ:** http://localhost:15672 — usuário `demo`, senha `demo`
  (ótimo para mostrar filas, exchanges, bindings e taxas "por dentro").

> Se o Docker pedir permissão, o `run.sh` tenta `sudo` automaticamente. Para
> rodar sem sudo: `sudo usermod -aG docker $USER` e reabra a sessão.

### Passo a passo manual (se preferir)

```bash
docker compose up -d                 # sobe o RabbitMQ
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cd app && uvicorn main:app --reload  # http://localhost:8000
```

Para derrubar o broker depois: `docker compose down`.

---

## 🎛️ O que dá para demonstrar (e mexer ao vivo)

| Conceito | Onde / como |
|---|---|
| **Tipos de exchange** | `fanout`, `direct`, `topic`, `headers` (no publisher e no subscriber) |
| **Routing keys / binding keys** | campos de texto; no `topic`, curingas `*` (1 palavra) e `#` (várias) |
| **Broadcast (pub/sub real)** | `fanout`, ou filas diferentes na mesma exchange → todos recebem tudo |
| **Work queue / competing consumers** | vários subscribers na **mesma fila** → round-robin |
| **Prefetch / QoS (fair dispatch)** | campo *Prefetch* + *Proc. (ms)* para simular trabalho |
| **Ack manual vs automático** | checkbox *auto-ack* |
| **Nack + requeue / falhas** | *Prob. nack* e checkbox *requeue* (veja a ↻ reentrega) |
| **Durabilidade / persistência** | *exchange durável*, *fila durável*, *msg persistente* |
| **Taxa e tamanho** | *Taxa (msg/s)*, *Padding (bytes)*, *Qtd* |

Os **botões de Cenário** no topo (Fanout, Direct, Topic, Work Queue, Headers)
já preenchem os formulários — é só clicar em *Iniciar publisher* / *Adicionar
subscriber*.

---

## 🧪 Roteiro sugerido de aula

1. **Pub/Sub (fanout).** Cenário *Fanout* → Iniciar publisher → adicione 2-3
   subscribers. Mostre que **todos recebem todas** as mensagens (broadcast).
2. **Roteamento (direct).** Cenário *Direct* → um subscriber com bind `error`,
   outro com `info` e `warning`. Cada um só recebe o que casa.
3. **Curingas (topic).** Cenário *Topic* → subscribers com `pedido.*`, `*.erro`
   e `#`. Discuta `*` vs `#`.
4. **Work queue.** Cenário *Work Queue* → 3 subscribers na fila `tarefas`,
   `prefetch=1`, `proc=800ms`. Mostre o **fair dispatch** dividindo o trabalho.
   Remova um subscriber e veja a carga se redistribuir.
5. **Confiabilidade.** Aumente *Prob. nack* e desligue *requeue*: mensagens são
   descartadas. Ligue *requeue*: aparece a ↻ (reentrega).
6. **Por dentro.** Abra a **Management UI** (15672) e mostre filas crescendo,
   bindings e taxas de entrega.

---

## 💻 Demo em terminais separados (CLI)

Clássico "vários terminais". (Ative o venv antes: `source .venv/bin/activate`.)

**Terminal 1 — publisher (topic):**
```bash
python cli/emit.py --exchange demo.topic --type topic \
    --routing-key pedido.criado pedido.pago log.erro --rate 2
```

**Terminais 2 e 3 — subscribers:**
```bash
python cli/receive.py --exchange demo.topic --type topic --binding 'pedido.*'
python cli/receive.py --exchange demo.topic --type topic --binding '#'
```

**Work queue (competindo na mesma fila):** abra 2-3 terminais com:
```bash
python cli/receive.py --exchange "" --queue tarefas --prefetch 1 --work-ms 800
```
e em outro terminal:
```bash
python cli/emit.py --exchange "" --routing-key tarefas --rate 5 --count 30
```

Use `--help` em qualquer um dos scripts para ver todas as opções.

---

## 🗂️ Estrutura

```
exemplos_rabbitmq_demo/
├── docker-compose.yml      # RabbitMQ + Management UI
├── requirements.txt
├── run.sh                  # sobe broker + venv + dashboard
├── app/
│   ├── main.py             # FastAPI: REST de controle + WebSocket (tempo real)
│   ├── manager.py          # threads de publisher/subscriber sobre pika
│   └── static/             # dashboard (HTML/CSS/JS, sem build)
└── cli/
    ├── emit.py             # publisher de terminal
    └── receive.py          # subscriber de terminal
```

---

## 🔧 Resolução de problemas

- **"sem conexão" no topo do dashboard:** o RabbitMQ ainda está subindo
  (espere uns segundos) ou não está rodando — confira `docker compose ps`.
- **Erro `PRECONDITION_FAILED` no log:** publisher e subscriber declararam a
  **mesma exchange com tipos diferentes** (ou durabilidade diferente). Use o
  mesmo tipo nos dois, ou troque o nome da exchange. *(Isso é didático: mostra
  que a definição da exchange é imutável.)*
- **Docker pede senha:** rode `./run.sh` (ele usa `sudo`) ou adicione seu
  usuário ao grupo docker.
```

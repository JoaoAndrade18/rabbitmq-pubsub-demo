#!/usr/bin/env bash
# Sobe a demo inteira: RabbitMQ (Docker) + ambiente Python + dashboard web.
set -e
cd "$(dirname "$0")"

# Docker precisa de permissão; tenta sem sudo, cai pra sudo se necessário.
DOCKER="docker"
if ! docker info >/dev/null 2>&1; then
  if sudo -n docker info >/dev/null 2>&1 || sudo docker info >/dev/null 2>&1; then
    DOCKER="sudo docker"
    echo "ℹ️  usando 'sudo docker' (seu usuário não está no grupo docker)"
  else
    echo "❌ não consegui falar com o Docker. Inicie o serviço ou rode com sudo."
    exit 1
  fi
fi

echo "🐰 subindo RabbitMQ (docker compose)…"
$DOCKER compose up -d

echo "⏳ esperando o RabbitMQ ficar saudável…"
for i in $(seq 1 30); do
  status=$($DOCKER inspect -f '{{.State.Health.Status}}' rabbitmq_demo 2>/dev/null || echo "")
  if [ "$status" = "healthy" ]; then echo "✅ RabbitMQ pronto!"; break; fi
  sleep 2
done

# Ambiente Python isolado
if [ ! -d ".venv" ]; then
  echo "🐍 criando venv e instalando dependências…"
  python3 -m venv .venv
  ./.venv/bin/pip install -q --upgrade pip
  ./.venv/bin/pip install -q -r requirements.txt
fi

echo ""
echo "======================================================================"
echo "  Dashboard:      http://localhost:8000"
echo "  Management UI:   http://localhost:15672   (usuário: demo / senha: demo)"
echo "======================================================================"
echo ""

cd app
exec ../.venv/bin/uvicorn main:app --host 0.0.0.0 --port 8000 --reload

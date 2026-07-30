#!/usr/bin/env bash
# scripts/sandbox.sh — terminal interativo para o Payment Flow Simulator v2
# Uso: ./scripts/sandbox.sh [API_URL]

set -euo pipefail

API="${1:-http://localhost:8080}"
BOLD="\033[1m"
DIM="\033[2m"
RED="\033[31m"
GREEN="\033[32m"
YELLOW="\033[33m"
BLUE="\033[34m"
CYAN="\033[36m"
RESET="\033[0m"

# ─── helpers ──────────────────────────────────────────────────────────────────

log()  { echo -e "${DIM}$(date +%H:%M:%S)${RESET}  $*"; }
ok()   { echo -e "${GREEN}✓${RESET} $*"; }
fail() { echo -e "${RED}✗${RESET} $*"; }
info() { echo -e "${CYAN}ℹ${RESET} $*"; }
sep()  { echo -e "${DIM}──────────────────────────────────────────────────────${RESET}"; }
hdr()  { echo -e "\n${BOLD}${BLUE}$*${RESET}"; sep; }

# pretty: JSON colorido sempre no stderr
pretty() {
  if command -v jq &>/dev/null; then
    echo "$1" | jq -C . >&2
  else
    echo "$1" >&2
  fi
}

# _http_get / _http_post: primitivas internas que retornam json no stdout
# e display (status + pretty json) no stderr.
_http_post() {
  local path="$1" body="$2"
  local resp http_code json
  resp=$(curl -s -w "\n%{http_code}" -X POST "$API$path" \
    -H "Content-Type: application/json" -d "$body")
  http_code=$(echo "$resp" | tail -1)
  json=$(echo "$resp" | sed '$d')
  status_color "$http_code" >&2
  pretty "$json"
  echo "$json"   # stdout: json puro para captura
}

_http_get() {
  local path="$1"
  local resp http_code json
  resp=$(curl -s -w "\n%{http_code}" "$API$path")
  http_code=$(echo "$resp" | tail -1)
  json=$(echo "$resp" | sed '$d')
  status_color "$http_code" >&2
  pretty "$json"
  echo "$json"   # stdout: json puro para captura
}

# post: mostra resposta e descarta stdout (uso: post /path '{}' — sem captura)
post() { _http_post "$@" > /dev/null; }

# get: mostra resposta e descarta stdout (uso: get /path — sem captura)
get() { _http_get "$@" > /dev/null; }

# capture_post / capture_get: retornam JSON no stdout (uso: out=$(capture_get /path))
capture_post() { _http_post "$@"; }
capture_get()  { _http_get  "$@"; }

status_color() {
  case "$1" in
    2*) echo -e "  ${GREEN}HTTP $1${RESET}" ;;
    4*) echo -e "  ${YELLOW}HTTP $1${RESET}" ;;
    5*) echo -e "  ${RED}HTTP $1${RESET}" ;;
    *)  echo -e "  HTTP $1" ;;
  esac
}

extract_id() {
  if command -v jq &>/dev/null; then
    echo "$1" | jq -r '.transaction.id // .id // empty'
  else
    echo "$1" | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4
  fi
}

wait_for_status() {
  local tx_id="$1" target="$2" attempts=0
  echo -ne "  ${DIM}aguardando status '$target'${RESET}"
  while [ $attempts -lt 15 ]; do
    sleep 1
    local resp
    resp=$(curl -s "$API/v1/payments/$tx_id")
    local status
    if command -v jq &>/dev/null; then
      status=$(echo "$resp" | jq -r '.status')
    else
      status=$(echo "$resp" | grep -o '"status":"[^"]*"' | head -1 | cut -d'"' -f4)
    fi
    echo -ne "."
    if [ "$status" = "$target" ]; then
      echo -e " ${GREEN}✓${RESET}"
      return 0
    fi
    # terminal states — stop waiting
    if [ "$status" = "failed" ] || [ "$status" = "reversed" ]; then
      echo -e " ${YELLOW}(stopped at '$status')${RESET}"
      return 1
    fi
    attempts=$((attempts + 1))
  done
  echo -e " ${RED}timeout${RESET}"
  return 1
}

# ─── commands ─────────────────────────────────────────────────────────────────

cmd_health() {
  hdr "health check"
  get "/health"
}

cmd_pay() {
  local amount="${1:-4999}"
  local merchant="${2:-MERCHANT_ACME}"
  local card="${3:-4242}"
  local idem="order-$(date +%s%N | cut -c1-13)"

  hdr "POST /v1/payments  (amount=${amount}c merchant=${merchant} card=****${card})"
  local out
  out=$(capture_post "/v1/payments" "{
    \"idempotency_key\": \"$idem\",
    \"amount\": $amount,
    \"currency\": \"BRL\",
    \"merchant_id\": \"$merchant\",
    \"card_last_four\": \"$card\"
  }")

  local tx_id
  tx_id=$(extract_id "$out")
  if [ -n "$tx_id" ]; then
    ok "transaction id: $tx_id"
    echo "$tx_id"   # so callers can capture
  fi
}

cmd_status() {
  local tx_id="$1"
  hdr "GET /v1/payments/$tx_id"
  get "/v1/payments/$tx_id"
}

cmd_list() {
  hdr "GET /v1/payments"
  local out
  out=$(capture_get "/v1/payments")
  if command -v jq &>/dev/null; then
    echo "$out" | jq -C '.transactions[] | {id: .id[0:8], amount: .amount, status: .status, merchant: .merchant_id, retries: .retry_count}'
    echo -e "\n${DIM}total: $(echo "$out" | jq '.count')${RESET}"
  fi
}

cmd_reverse() {
  local tx_id="$1"
  hdr "POST /v1/payments/$tx_id/reverse"
  post "/v1/payments/$tx_id/reverse" "{}"
}

cmd_reconcile() {
  hdr "GET /v1/reconcile"
  get "/v1/reconcile"
}

cmd_demo_idempotency() {
  hdr "demo: idempotência"
  info "enviando o mesmo idempotency_key duas vezes"
  local idem="idem-demo-$(date +%s)"
  local body="{\"idempotency_key\":\"$idem\",\"amount\":2500,\"merchant_id\":\"ACME\",\"card_last_four\":\"4242\"}"

  echo -e "\n${BOLD}1ª chamada:${RESET}"
  post "/v1/payments" "$body"

  echo -e "\n${BOLD}2ª chamada (mesmo key):${RESET}"
  local out
  out=$(capture_post "/v1/payments" "$body")
  if echo "$out" | grep -q '"idempotent":true'; then
    ok "idempotência funcionando — retornou transação existente"
  fi
}

cmd_demo_fraud() {
  hdr "demo: antifraud"

  info "1. card bloqueado (last4=0000)"
  post "/v1/payments" "{\"idempotency_key\":\"fraud-card-$(date +%s)\",\"amount\":1000,\"merchant_id\":\"ACME\",\"card_last_four\":\"0000\"}"

  echo ""
  info "2. valor acima do limite (R\$2000)"
  post "/v1/payments" "{\"idempotency_key\":\"fraud-val-$(date +%s)\",\"amount\":200000,\"merchant_id\":\"ACME\",\"card_last_four\":\"4242\"}"

  echo ""
  info "3. merchant de risco"
  post "/v1/payments" "{\"idempotency_key\":\"fraud-merch-$(date +%s)\",\"amount\":99000,\"merchant_id\":\"RISKY_MERCHANT\",\"card_last_four\":\"4242\"}"
}

cmd_demo_retry() {
  hdr "demo: retry + settlement"
  info "worker em modo 'flaky': falha nas 2 primeiras tentativas, sucesso na 3ª"
  info "configure FAILURE_MODE=flaky no docker-compose e reinicie o worker"
  echo ""

  local tx_id
  tx_id=$(capture_post "/v1/payments" "{\"idempotency_key\":\"retry-$(date +%s)\",\"amount\":1500,\"merchant_id\":\"MERCHANT_BETA\",\"card_last_four\":\"5678\"}" | jq -r '.transaction.id // empty')
  if [ -z "$tx_id" ]; then
    fail "não conseguiu extrair tx_id"
    return
  fi

  echo ""
  info "acompanhando: authorized (pode demorar ~10s com backoff)..."
  if wait_for_status "$tx_id" "authorized"; then
    echo ""
    info "acompanhando: settled (auto-settle em 5s)..."
    wait_for_status "$tx_id" "settled"
  fi

  echo ""
  cmd_status "$tx_id"
  if command -v jq &>/dev/null; then
    curl -s "$API/v1/payments/$tx_id" | jq '.timeline[] | "\(.at[11:19]) \(.from) → \(.to)  (\(.reason))"'
  fi
}

cmd_demo_backpressure() {
  local count="${1:-20}"
  local amount="${2:-4999}"

  hdr "demo: backpressure (${count} pagamentos)"
  info "para visualizar melhor: ACQUIRER_LATENCY_MS=2000 docker compose up --build"
  info "acompanhe payments.process em http://localhost:15672"
  echo ""

  local accepted=0
  for i in $(seq 1 "$count"); do
    local idem="load-$(date +%s%N)-$i"
    local body="{\"idempotency_key\":\"$idem\",\"amount\":$amount,\"merchant_id\":\"MERCHANT_LOAD\",\"card_last_four\":\"4242\"}"
    local resp http_code json tx_id
    resp=$(curl -s -w "\n%{http_code}" -X POST "$API/v1/payments" \
      -H "Content-Type: application/json" -d "$body")
    http_code=$(echo "$resp" | tail -1)
    json=$(echo "$resp" | sed '$d')
    tx_id=$(extract_id "$json")
    if [[ "$http_code" == 2* ]]; then
      accepted=$((accepted + 1))
      echo -e "  ${GREEN}HTTP $http_code${RESET} ${tx_id:0:8} amount=${amount}c"
    else
      echo -e "  ${YELLOW}HTTP $http_code${RESET} request=$i"
    fi
  done

  echo ""
  ok "submetidos: $accepted/$count"
  cmd_reconcile
}

cmd_demo_full() {
  hdr "demo completo"

  info "[1/5] health check"
  curl -s "$API/health" | (command -v jq &>/dev/null && jq -C . || cat)

  echo ""
  info "[2/5] pagamento normal"
  local tx_id
  tx_id=$(capture_post "/v1/payments" "{\"idempotency_key\":\"demo-full-$(date +%s)\",\"amount\":4999,\"merchant_id\":\"MERCHANT_ACME\",\"card_last_four\":\"4242\"}" | jq -r '.transaction.id // empty')
  ok "tx_id=${tx_id:0:8}..."

  echo ""
  info "[3/5] idempotência"
  cmd_demo_idempotency

  echo ""
  info "[4/5] antifraud (3 cenários)"
  cmd_demo_fraud

  echo ""
  info "[5/5] reconciliação"
  cmd_reconcile

  sep
  ok "demo concluído. Use 'list' para ver todas as transações."
}

print_help() {
  echo -e "
${BOLD}Payment Flow Simulator — sandbox${RESET}
${DIM}API: $API${RESET}

${BOLD}comandos:${RESET}
  health                           health check
  pay [amount] [merchant] [card]   submeter pagamento (amount em centavos)
  status <tx_id>                   ver transação + timeline
  list                             listar transações
  reverse <tx_id>                  reverter transação
  reconcile                        relatório de reconciliação

${BOLD}demos:${RESET}
  demo:idempotency                 mostra dedup por idempotency key
  demo:fraud                       3 cenários de bloqueio antifraud
  demo:retry                       acompanha retry + settlement em tempo real
  demo:backpressure [n] [amount]   gera carga para observar fila/prefetch
  demo:full                        roda tudo em sequência

  help                             este menu
  exit                             sair
"
}

# ─── main loop ────────────────────────────────────────────────────────────────

echo -e "${BOLD}${BLUE}"
echo "╔═══════════════════════════════════════════════╗"
echo "║   Payment Flow Simulator — sandbox v2        ║"
echo "╚═══════════════════════════════════════════════╝${RESET}"
echo -e "${DIM}API: $API${RESET}"

# Check connectivity
if ! curl -sf "$API/health" >/dev/null 2>&1; then
  echo -e "\n${YELLOW}⚠  API não acessível em $API${RESET}"
  echo -e "${DIM}Rode: docker compose up --build${RESET}\n"
fi

print_help

while true; do
  echo -ne "\n${BOLD}>${RESET} "
  read -r input || break
  input=$(echo "$input" | xargs)   # trim whitespace
  [ -z "$input" ] && continue

  read -ra parts <<< "$input"
  cmd="${parts[0]:-}"
  arg1="${parts[1]:-}"
  arg2="${parts[2]:-}"
  arg3="${parts[3]:-}"

  case "$cmd" in
    health)            cmd_health ;;
    pay)               cmd_pay "$arg1" "$arg2" "$arg3" ;;
    status)            [ -n "$arg1" ] && cmd_status "$arg1" || fail "uso: status <tx_id>" ;;
    list)              cmd_list ;;
    reverse)           [ -n "$arg1" ] && cmd_reverse "$arg1" || fail "uso: reverse <tx_id>" ;;
    reconcile)         cmd_reconcile ;;
    demo:idempotency)  cmd_demo_idempotency ;;
    demo:fraud)        cmd_demo_fraud ;;
    demo:retry)        cmd_demo_retry ;;
    demo:backpressure) cmd_demo_backpressure "$arg1" "$arg2" ;;
    demo:full)         cmd_demo_full ;;
    help|h|\?)         print_help ;;
    exit|quit|q)       echo "bye"; exit 0 ;;
    *)                 fail "comando desconhecido: '$cmd' — tente 'help'" ;;
  esac
done

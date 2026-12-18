#!/usr/bin/env bash
# Создаёт тестовых пользователей через REST API Order Service — чтобы не
# создавать их вручную при проверке эндпоинтов.
#
# Использование:
#   ./scripts/seed-users.sh [количество] [--with-deposit]
#
#   --with-deposit  дополнительно пополнить баланс каждого пользователя
#                   (USDT и BTC через POST /v1/accounts/deposit)
#
# Переменные окружения:
#   ORDER_API_URL   базовый URL Order Service (по умолчанию http://localhost:8080)
#   USER_PASSWORD   пароль всех создаваемых пользователей (по умолчанию password123)
#
# Повторный запуск безопасен: существующие email пропускаются с предупреждением.
set -euo pipefail

API="${ORDER_API_URL:-http://localhost:8080}"
PASSWORD="${USER_PASSWORD:-password123}"
COUNT=3
WITH_DEPOSIT=false
DEPOSIT_USDT="${DEPOSIT_USDT:-100000}"
DEPOSIT_BTC="${DEPOSIT_BTC:-10}"

for arg in "$@"; do
  case "$arg" in
    --with-deposit) WITH_DEPOSIT=true ;;
    --*) echo "неизвестный флаг: $arg" >&2; exit 1 ;;
    *) COUNT="$arg" ;;
  esac
done

case "$COUNT" in
  ''|*[!0-9]*) echo "количество должно быть числом, получено: $COUNT" >&2; exit 1 ;;
esac

post() { # post <path> <json> -> тело ответа
  curl -sS -X POST "$API$1" \
    -H 'Content-Type: application/json' \
    -d "$2" 2>/dev/null || true
}

field() { # field <json> <key> -> значение строкового поля
  printf '%s' "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p"
}

echo "Order Service: $API"
echo "Создаю $COUNT пользователей (пароль: $PASSWORD)"
[ "$WITH_DEPOSIT" = true ] && echo "С пополнением: USDT=$DEPOSIT_USDT, BTC=$DEPOSIT_BTC"
echo

created=0
skipped=0

for i in $(seq 1 "$COUNT"); do
  email="user${i}@example.com"
  resp=$(post "/v1/users" "{\"email\":\"$email\",\"password\":\"$PASSWORD\"}")
  id=$(field "$resp" id)

  if [ -z "$id" ]; then
    if [ -z "$resp" ]; then
      echo "ОШИБКА: нет ответа от $API — Order Service запущен?" >&2
      exit 1
    fi
    echo "пропуск $email: $resp"
    skipped=$((skipped + 1))
    continue
  fi

  created=$((created + 1))

  if [ "$WITH_DEPOSIT" = true ]; then
    post "/v1/accounts/deposit" "{\"user_id\":\"$id\",\"asset\":\"USDT\",\"amount\":\"$DEPOSIT_USDT\"}" >/dev/null
    post "/v1/accounts/deposit" "{\"user_id\":\"$id\",\"asset\":\"BTC\",\"amount\":\"$DEPOSIT_BTC\"}" >/dev/null
    echo "user$id: id=$id $email (пополнен)"
  else
    echo "user$i: id=$id $email"
  fi
done

echo
echo "Готово: создано $created, пропущено (уже есть) $skipped"
echo "Пароль у всех: $PASSWORD"

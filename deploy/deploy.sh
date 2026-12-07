#!/usr/bin/env bash
# Обновляет менеджер загрузок из локального архива образа.
# Использование: ./deploy.sh [путь к архиву]
set -euo pipefail

cd "$(dirname "$(readlink -f "$0")")"

IMAGE="download-manager:latest"
ARCHIVE="${1:-download-manager.tar.gz}"

if ! docker compose version >/dev/null 2>&1; then
    echo "Ошибка: не найден docker compose (пакет docker-compose-plugin)" >&2
    exit 1
fi

if [ ! -f "$ARCHIVE" ]; then
    echo "Ошибка: архив образа '$ARCHIVE' не найден" >&2
    exit 1
fi

mkdir -p downloads data
old_image_id="$(docker image inspect --format '{{.Id}}' "$IMAGE" 2>/dev/null || true)"

echo "==> Загружаю образ из $ARCHIVE"
load_output="$(docker load -i "$ARCHIVE")"
printf '%s\n' "$load_output"
if ! grep -Fxq "Loaded image: $IMAGE" <<< "$load_output"; then
    echo "Ошибка: в архиве нет образа '$IMAGE'" >&2
    exit 1
fi

echo "==> Запускаю менеджер загрузок"
docker compose up -d --wait --wait-timeout 60 --remove-orphans

new_image_id="$(docker image inspect --format '{{.Id}}' "$IMAGE")"
if [ -n "$old_image_id" ] && [ "$old_image_id" != "$new_image_id" ]; then
    docker image rm "$old_image_id" >/dev/null ||
        echo "Старый образ оставлен: Docker не смог удалить $old_image_id" >&2
fi

docker compose ps
echo "==> Готово. Логи: docker compose logs -f"

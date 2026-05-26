#!/bin/bash
# Быстрый коммит с проверкой тестов
# Использование: ./commit.sh "feat: описание изменений"

set -e

if [ -z "$1" ]; then
    echo "Ошибка: укажи сообщение коммита"
    echo "Пример: ./commit.sh \"feat: добавить очередь сообщений\""
    exit 1
fi

echo ">> Запуск тестов..."
go test ./... 2>&1
if [ $? -ne 0 ]; then
    echo "Ошибка: тесты не прошли. Коммит отменён."
    exit 1
fi

echo ">> Тесты прошли. Создаю коммит..."
git add -A
git status
git commit -m "$1"

echo ">> Готово."

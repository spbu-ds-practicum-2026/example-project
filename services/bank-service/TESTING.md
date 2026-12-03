# Проверка Bank

Команды выполняются из каталога `services/bank-service`. Для интеграционных тестов нужен доступ к Docker Engine.

| Команда | Что проверяет |
|---|---|
| `go test -short ./...` | Валидацию gRPC, арифметику в копейках и быстрые тесты маршрутизации |
| `go test -count=1 -v ./internal/grpc -run TestTransferMoneyIntegration` | Вызывает Bank по gRPC, проверяет остатки в PostgreSQL, доставку события через RabbitMQ и повтор перевода |
| `go test -count=1 -v ./internal/domain -run TestCrossShardTransferRecoveryAndTopUp` | Проверяет перевод между отдельными базами, восстановление незавершённой операции и пополнение |
| `go test -count=1 -v ./internal/domain -run TestRecoveryContinuesAfterFirstShardUnavailable` | Отключает первый шард от Bank и проверяет на втором компенсацию, сохранение принятого решения о зачислении и отправку события |
| `go test -count=1 -v ./internal/domain -run TestLegacyTransferUpgradeBackfillsStableEventAndKey` | Обновляет прошлогоднюю запись и проверяет исходный идентификатор, время события и результат повтора |
| `go test -count=1 -timeout=12m ./...` | Запускает весь набор тестов сервиса, включая контейнерные |

Для проверки всех сервисов выполните `make test-integration` из корня проекта. Сквозная приёмка отдельно проверяет отказ мастера и расширение кольца во время перевода через публичный API. [Сценарии и ожидаемые результаты](../../docs/testplan.md)

Тесты в `internal/sharding` также умеют проверять повторные перемещения, конкурентные команды и вывод шарда C на отдельном стенде с тремя PostgreSQL-кластерами. Сетевые адреса задаются теми же переменными `SHARD_NODES` и `SHARD_CANDIDATES`, что у Bank. В среде с доступом к этим адресам запустите `WALLET_TOPOLOGY_TEST=1 go test -count=1 -v ./internal/sharding`. Тесты меняют состав кольца на этом стенде и завершаются с активными шардами A и B.

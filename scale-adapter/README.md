# Масштабирование двух очередей

Один `scale-adapter` загружает `performance.onnx` и `savings.onnx` при старте. Каждые 10 секунд он получает отдельный снимок для `SQS_GO → faas-m` и `SQS_SYNC → faas-s`. Каждая модель возвращает предложение от 0 до 5 реплик. Go вычисляет `int(performanceWeight * a - savingsWeight * b)` и ограничивает итоговый размер пула.

| Настройки | По умолчанию |
| --- | --- |
| `MAP_PERFORMANCE_WEIGHT`, `MAP_SAVINGS_WEIGHT` | 1, 1 |
| `SYNC_PERFORMANCE_WEIGHT`, `SYNC_SAVINGS_WEIGHT` | 1, 1 |
| `MAP_MIN_REPLICAS`, `SYNC_MIN_REPLICAS` | 2 |
| `MAP_MAX_REPLICAS`, `SYNC_MAX_REPLICAS` | 5 |

По умолчанию бинарник работает в режиме `SCALE_MODE=rules`. Манифест `k8s.yaml` выбирает `shadow`, в котором модели записывают решения, а вебхуки Alertmanager управляют пулом. В режиме `model` адаптер применяет решения моделей и пропускает вебхуки для соответствующего пула, пока цикл успешно работает. При ошибке сбора метрик или инференса следующий вебхук снова может изменить число реплик.

## Обучение и локальная сборка

Из каталога `scale-adapter` в окружении Python 3.11 с установленными зависимостями `models/requirements.txt`:

```powershell
python models/train.py
docker build -f models/Dockerfile -t scale-models:local build/models
docker build --build-arg MODELS_IMAGE=scale-models:local -t scale-adapter:local .
docker run --rm scale-adapter:local --check-models
```

Без входных данных скрипт обучает сети на синтетических всплесках. Он сравнивает пару, одну сеть и приближённую симуляцию правил на отдельной синтетической выборке. Показатель `p95_backlog_delay_seconds` оценивает время разгрузки остатка очереди по снимкам, а не задержку отдельного запроса. В симуляции правила запрашивают до 20 реплик, модели — до 5. Время запуска реплики моделируется в диапазоне 10–30 секунд.

Для реального потока нужно обновить оба оператора, обе функции, RAG и роутер. `monitoring.yaml` содержит настройки сбора для Docker Desktop с сервисами showcase на хосте. В Prometheus должны появиться `sqs_jobs_sent_total` у отправителей и `faas_service_seconds_count` у воркеров для обеих очередей. Для каждого пула нужны наблюдения с завершёнными заданиями.

```powershell
python models/capture.py --url http://127.0.0.1:9090 --minutes 30
python models/train.py --traces build/traces.json
```

Для этого примера Prometheus доступен на локальном порту 9090. При прямой отправке в SQS в обход RAG или роутера счётчики отправителей не учитывают эти сообщения. Для каждой очереди файл хранит число поступивших заданий за шаг и среднее время обработки. При отсутствии новых завершений используется последнее измерение.

В Grafana запрос `scale_adapter_decision{queue_name="SQS_GO"}` показывает предложения, взвешенную разницу, шаг до и после ограничения и целевое число реплик. `scale_adapter_errors_total` учитывает пропущенные циклы. В режиме `shadow` поле `applied_delta` показывает потенциальный шаг после ограничения.

## Публикация

Ручной workflow `train-scale-models.yaml` публикует пару и вызывает `deploy-scale.yaml` с digest этой сборки. После успешной сборки и проверки адаптера на `master` эта пара получает тег `scale-models:latest`.

При обычном push адаптер фиксирует digest образа `scale-models:latest` перед сборкой. Для явного закрепления версии задайте `SCALE_MODELS_IMAGE` в переменных репозитория или передайте `models_image` при ручном запуске адаптера. Оба значения принимают полное имя образа с `@sha256:…`. При локальной загрузке в Kubernetes задайте точный тег образа адаптера в Deployment.

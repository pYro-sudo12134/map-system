# Демонстрация Map System

Map System строит маршруты и ищет объекты по текстовым и голосовым запросам. В этом сценарии клиент получает JWT, запускает синхронизацию графа и отправляет два текстовых запроса. Роутер возвращает идентификатор каждого задания, по которому клиент запрашивает результат.

| Где запущено | Что там работает |
| --- | --- |
| Docker Compose | Auth Service и PostgreSQL, Map Router и Redis, RAG Agent и Ollama, Neo4j, OpenSearch, LocalStack |
| Kubernetes | OpenFaaS с воркерами `faas-m` и `faas-s`. Для демонстрации масштабирования также используются два оператора очередей, Prometheus, Alertmanager и Scale Adapter |

Гибридная схема выбрана, чтобы на локальном компьютере расходовать меньше памяти. Воркеры в Kubernetes подключаются к LocalStack, Neo4j и OpenSearch через `host.docker.internal`. Роутер и RAG обращаются к тем же сервисам по именам внутри сети Compose.

## Если стенд уже запущен

Выполняйте команды из корня репозитория в PowerShell. Скрипт получает JWT, отправляет запросы и проверяет результаты. При каждом запуске он создаёт отдельную демонстрационную учётную запись с ролью `ADMIN`.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File demo/run.ps1
```

## Развёртывание с нуля

Понадобятся Docker Desktop с запущенным Kubernetes, `kubectl`, Helm, `faas-cli` и PowerShell. Используйте локальный кластер Docker Desktop. Проверьте контекст командой `kubectl config current-context`, прежде чем создавать ресурсы.

### 1. Запустить сервисы в Docker

```powershell
docker compose -f docker-compose-showcase.yaml up -d localstack
docker compose -f docker-compose-showcase.yaml ps
```

После того как LocalStack станет `healthy`, создайте ресурсы AWS внутри эмулятора. Если Terraform уже применён к этому LocalStack, достаточно сверить очереди и подписку командами ниже. Для пустого LocalStack используйте Kubernetes Job из репозитория. Конфигурация Terraform в ConfigMap направляет все AWS API на локальный порт `4566`.

```powershell
kubectl create namespace ism-mq
@'
apiVersion: v1
kind: Secret
metadata:
  name: localstack-secret
  namespace: ism-mq
type: Opaque
stringData:
  AWS_ACCESS_KEY_ID: test
  AWS_SECRET_ACCESS_KEY: test
  ACCOUNT_ID: "000000000000"
  TRUSTED_ACCOUNTS: '["arn:aws:iam::000000000000:root"]'
'@ | kubectl apply -f -
kubectl apply -f kubernetes/mq/localstack/configmap-tf.yaml
kubectl apply -f kubernetes/mq/localstack/tf-init-job.yaml
kubectl -n ism-mq wait --for=condition=complete job/terraform-init --timeout=300s
```

Команды создания namespace и Secret предназначены для пустого кластера. Для ошибки Job откройте `kubectl -n ism-mq logs job/terraform-init`. После успешного применения проверьте LocalStack. Ожидаются очереди `SQS_RAG`, `SQS_GO`, `SQS_SYNC`, `SQS_RESULTS` и `DLQ`, а также подписка `SQS_RESULTS` на SNS-тему `ISM_Topic`.

```powershell
docker compose -f docker-compose-showcase.yaml exec -T localstack awslocal sqs list-queues
docker compose -f docker-compose-showcase.yaml exec -T localstack awslocal sns list-subscriptions
docker compose -f docker-compose-showcase.yaml up -d
docker compose -f docker-compose-showcase.yaml exec -T ollama ollama pull llama3.2:3b
```

Первый запуск скачивает образы, модель Ollama и модель эмбеддингов RAG. Auth Service доступен на `http://localhost:8081`, Map Router на `http://localhost:8091`, Neo4j Browser на `http://localhost:7474`, OpenSearch на `http://localhost:9200`. Описание HTTP API лежит в [OpenAPI Map Router](../map-router/src/main/resources/static/openapi.yaml).

### 2. Установить OpenFaaS и развернуть воркеры

```powershell
helm repo add openfaas https://openfaas.github.io/faas-netes/
helm repo update
kubectl create namespace openfaas-fn
helm upgrade --install openfaas openfaas/openfaas --version 13.0.0 --namespace openfaas --create-namespace --set functionNamespace=openfaas-fn --set generateBasicAuth=true --wait --timeout 5m
kubectl -n openfaas port-forward svc/gateway 8089:8080
```

Оставьте проброс порта открытым. Во втором PowerShell из корня репозитория войдите в шлюз OpenFaaS и разверните функции из файлов `stack.yaml`. В них уже указаны адреса Docker Desktop, имена очередей и образы воркеров. Если у вас свои образы, замените поле `image` перед развёртыванием.

```powershell
$gatewayPassword = kubectl -n openfaas get secret basic-auth -o jsonpath='{.data.basic-auth-password}'
[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($gatewayPassword)) | faas-cli login --gateway http://localhost:8089 --username admin --password-stdin
faas-cli deploy -f map-operator/deploy/stack.yaml
faas-cli deploy -f sync-operator/deploy/stack.yaml
kubectl -n openfaas-fn get pods
```

Дождитесь, пока поды обеих функций станут `Running` и `Ready`. `faas-s` читает задания синхронизации из `SQS_SYNC` и копирует узлы и рёбра из Neo4j в OpenSearch. `faas-m` читает запросы из `SQS_GO`, выполняет поиск и отправляет результат в SNS. Роутер получает его через `SQS_RESULTS` и сохраняет в Redis.

### Образы GDS для локального кластера Docker Desktop

Соберите образы из каталогов операторов. `faas-cli build` разрешает путь `handler` относительно рабочего каталога.

```powershell
Push-Location map-operator/deploy
faas-cli build -f stack.yaml
Pop-Location
Push-Location sync-operator/deploy
faas-cli build -f stack.yaml
Pop-Location

cmd.exe /d /c 'docker image save pyrodocker1/faas-m:gds-20261214 pyrodocker1/faas-s:gds-20261214 | docker exec -i desktop-control-plane ctr -n k8s.io images import --platform linux/amd64 -'
```

После деплоя через gateway сверьте тег и готовность реплик. Для импортированных локально образов установите `imagePullPolicy: IfNotPresent` в контейнерах функций. Если существующий Deployment сохранил `latest`, задайте тег из соответствующего `stack.yaml`.

```powershell
kubectl -n openfaas-fn set image deployment/faas-m faas-m=pyrodocker1/faas-m:gds-20261214
kubectl -n openfaas-fn set image deployment/faas-s faas-s=pyrodocker1/faas-s:gds-20261214
kubectl -n openfaas-fn rollout status deployment/faas-m
kubectl -n openfaas-fn rollout status deployment/faas-s
```

### 3. Загрузить данные и выполнить запросы

[seed.cypher](seed.cypher) загружает восемь учебных точек и девять дорог. Идентификаторы с префиксом `demo-` и операция `MERGE` позволяют повторять загрузку без дублей. Координаты используются для геопоиска. GDS выбирает путь с минимальным числом рёбер, а `total_distance` суммирует длины дорог маршрута в километрах.

```powershell
Get-Content -Raw demo/seed.cypher | docker compose -f docker-compose-showcase.yaml exec -T neo4j sh -c 'export NEO4J_USERNAME=${NEO4J_AUTH%/*} NEO4J_PASSWORD=${NEO4J_AUTH#*/}; exec cypher-shell'
powershell -NoProfile -ExecutionPolicy Bypass -File demo/run.ps1
```

| Запрос | Ожидаемый результат |
| --- | --- |
| `how to get from station to airport` | `station → city center → airport`, суммарная длина `40.4` |
| `how to get from history museum to university` | `history museum → riverside park → university`, **11,2 км** |
| `how to get from riverside park to airport` | `riverside park → cargo terminal → airport`, **34 км** |
| `how to get from airport to station` | `airport → city center → station`, **40,4 км** |
| `routes near city center within 3 km` | Три точки, среди них заправка `Demo Fuel` |

Скрипт сначала вызывает `POST /api/v1/admin/sync/full`. Ответ `full_sync_started` означает, что задание поставлено в очередь. Затем скрипт отправляет оба запроса на `POST /api/v1/route` и опрашивает `GET /api/v1/result/{requestId}`. На свежем стенде индексация и поиск могут пересечься по времени. Если первый геопоиск завершится раньше индексации, дождитесь появления данных в OpenSearch и повторите прогон.

```powershell
curl.exe -fsS 'http://localhost:9200/nodes/_doc/demo-center'
curl.exe -fsS 'http://localhost:9200/nodes/_doc/demo-fuel'
curl.exe -fsS 'http://localhost:9200/edges/_doc/demo-station-center'
curl.exe -fsS 'http://localhost:9200/edges/_doc/demo-center-airport'
```

### 4. Подключить мониторинг и масштабирование

Этот шаг нужен, если в ролике показывается рост числа реплик при накоплении заданий. Для логина, синхронизации и двух запросов достаточно предыдущих шагов.

```powershell
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm upgrade --install prometheus prometheus-community/kube-prometheus-stack --version 58.0.0 --namespace monitoring --create-namespace -f map-operator/deploy/am-values.yaml
kubectl create namespace ism-system
kubectl -n ism-system create secret generic map-operator-secrets --from-literal=AWS_ACCESS_KEY_ID=test --from-literal=AWS_SECRET_ACCESS_KEY=test
kubectl -n ism-system create secret generic sync-operator-secrets --from-literal=AWS_ACCESS_KEY_ID=test --from-literal=AWS_SECRET_ACCESS_KEY=test
helm upgrade --install map-operator ./helm/ism-system/charts/map-operator -n ism-system --set mapOperator.secrets.sealedSecrets.enabled=false --set config.awsEndpointUrl=http://host.docker.internal:4566 --set config.sqsGoUrl=http://host.docker.internal:4566/000000000000/SQS_GO
helm upgrade --install sync-operator ./helm/ism-system/charts/sync-operator -n ism-system --set syncOperator.secrets.sealedSecrets.enabled=false --set config.awsEndpointUrl=http://host.docker.internal:4566 --set config.sqsSyncUrl=http://host.docker.internal:4566/000000000000/SQS_SYNC
kubectl apply -f scale-adapter/k8s.yaml
kubectl apply -f map-operator/deploy/service-monitor.yaml -f sync-operator/deploy/service-monitor.yaml
kubectl apply -f map-operator/deploy/prometheus-rule.yaml -f sync-operator/deploy/prometheus-role.yaml
```

Операторы измеряют длину очередей. Prometheus собирает метрики, Alertmanager передаёт события в Scale Adapter, а он меняет количество реплик воркеров. В Prometheus можно смотреть `sqs_map_queue_length` и `sqs_sync_queue_length`. Grafana ставится тем же чартом с настройками из `am-values.yaml`.

## Как посмотреть дашборд

Для уже запущенного кластера выполните нужные команды, каждую в отдельном терминале. Пока команда работает, соответствующий адрес доступен в браузере. Если проброс Grafana уже открыт, используйте его.

| Локальный адрес | Команда | Что смотреть |
| --- | --- | --- |
| [Grafana, порт 3000](http://localhost:3000) | `kubectl -n monitoring port-forward svc/prometheus-grafana 3000:80` | Дашборд `db-cp7` |
| [Prometheus, порт 9090](http://localhost:9090) | `kubectl -n monitoring port-forward svc/prometheus-prometheus-kube-prometheus-prometheus 9090:9090` | Запросы PromQL и состояние целей сбора в **Status → Targets** |
| [Sync Operator, порт 9091](http://localhost:9091/metrics) | `kubectl -n ism-system port-forward svc/sync-operator 9091:9091` | Метрики очереди синхронизации в текстовом виде |
| [Alertmanager, порт 9093](http://localhost:9093) | `kubectl -n monitoring port-forward svc/prometheus-kube-prometheus-alertmanager 9093:9093` | Активные алерты по длине очередей |

Таблица использует имена сервисов и порты действующего кластера. Если чарт установлен под другим именем или с другими портами, сверьтесь с `kubectl -n monitoring get svc` и `kubectl -n ism-system get svc`. Для проверки сырых метрик Map Operator можно открыть `kubectl -n ism-system port-forward svc/map-operator 9092:9090` и перейти на `http://localhost:9092/metrics`.

В текущей Grafana уже сохранён [db-cp7](http://localhost:3000/d/adkn24h/db-cp7) и настроен источник данных **Prometheus**. При необходимости имя пользователя и начальный пароль можно посмотреть в Kubernetes Secret `prometheus-grafana` в namespace `monitoring`. Если пароль менялся в Grafana, используйте действующий пароль.

### Импорт в другую Grafana

1. Проверьте, есть ли источник **Prometheus** в **Connections → Data sources**. Если его нужно создать, выберите тип **Prometheus**, укажите URL `http://prometheus-prometheus-kube-prometheus-prometheus.monitoring.svc.cluster.local:9090` и нажмите **Save & test**. Этот URL доступен Grafana внутри кластера. [Настройка источника данных в Grafana](https://grafana.com/docs/grafana/latest/datasources/prometheus/configure/)
2. Откройте **Dashboards → New → Import**, загрузите [db-cp7.json](db-cp7.json), выберите источник **Prometheus** и нажмите **Import**. [Инструкция по импорту Grafana](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/)

### Что показать на графике

| PromQL | Что показывает                          |
| --- |-----------------------------------------|
| `sqs_map_queue_length{namespace="ism-system"}` | Число сообщений в очереди поиска        |
| `sqs_sync_queue_length{namespace="ism-system"}` | Число сообщений в очереди синхронизации |
| `kube_deployment_spec_replicas{namespace="openfaas-fn",deployment=~"faas-m\| faas-s"}`                               | Сколько реплик задано для каждой функции |
| `kube_deployment_status_replicas_available{namespace="openfaas-fn",deployment=~"faas-m\| faas-s"}`                               | Сколько реплик доступно |
| `sum by (alertname) (ALERTS{alertstate="firing",alertname=~"SQS.*"})` | Активные алерты очередей                |

Эти запросы можно выполнить в **Explore** в Grafana или напрямую в Prometheus. Для ролика удобно поставить диапазон **Last 15 minutes** и смотреть глубину очередей вместе с заданными и доступными репликами. Пара запросов из `run.ps1` обычно обрабатывается без срабатывания порогов масштабирования.

## Где смотреть, если запрос остаётся в pending

```powershell
docker compose -f docker-compose-showcase.yaml logs --tail 40 java-router rag-agent
kubectl -n openfaas-fn logs -l faas_function=faas-m -c faas-m --tail=30
kubectl -n openfaas-fn logs -l faas_function=faas-s -c faas-s --tail=30
```

Ищите `request_id` в логах роутера, RAG и `faas-m`. Если воркер пишет `NonExistentQueue`, проверьте Terraform и адрес LocalStack. Если геопоиск возвращает пустой список, проверьте документы в индексе `nodes` и логи `faas-s`.

# Обработка потоковых метрик на Go

HTTP-сервис. Принимает события с CPU и RPS в Kubernetes, строит прогноз скользящим средним и выделяет аномалии с помощью z-score.

## API

| Метод | Путь | Результат |
| --- | --- | --- |
| POST | /metrics | Принимает событие и возвращает его прогноз и признаки аномалии |
| GET | /analyze | Возвращает последний опубликованный результат и заголовок X-Analysis-Cache |
| GET | /analyze?cache=off | Вычисляет тот же результат по сохранённому окну для контрольного замера |
| GET | /metrics | Экспортирует метрики Prometheus |
| GET | /healthz | Проверяет процесс |
| GET | /readyz | Проверяет подключение к Redis |

```sh
curl -fsS http://127.0.0.1:18081/metrics \
  -H 'Content-Type: application/json' \
  --data '{"timestamp":"2026-12-06T08:00:00Z","cpu":40,"rps":500}'
curl -isS http://127.0.0.1:18081/analyze
curl -isS 'http://127.0.0.1:18081/analyze?cache=off'
```

CPU задаётся в процентах. Timestamp передаётся в RFC 3339. Сервис сортирует поток по порядку приёма в Redis. Перед добавлением события Redis возвращает до 50 предыдущих наблюдений. После прогрева Go сравнивает каждое поле с диапазоном ±2σ. Поле anomaly устанавливается, если хотя бы один показатель вышел за пределы. При σ = 0 любое отличающееся значение считается выбросом, z_score имеет значение null. Кэш результата живёт до 15 минут. При промахе GET пересчитывает его из сохранённого снимка того же окна.

## Локальный запуск

Понадобятся Go 1.24+, Docker, Minikube, kubectl, Helm и k6. Изолированный профиль Minikube оставляет текущий контекст kubectl в распоряжении пользователя.

```sh
go test -race -v ./...
docker build -t go-stream-analytics:1.0.0 .
minikube start --profile=go-stream-analytics --driver=docker \
  --container-runtime=containerd --cpus=4 --memory=4500mb \
  --kubernetes-version=v1.36.1 --keep-context --addons=metrics-server,ingress
minikube --profile=go-stream-analytics image load go-stream-analytics:1.0.0
./scripts/deploy.sh go-stream-analytics go-stream-analytics:1.0.0
kubectl --context go-stream-analytics --namespace go-stream-analytics \
  apply -f kubernetes/application/ingress.yaml
```

Для локальных адресов откройте отдельные сессии терминала.

```sh
kubectl --context go-stream-analytics --namespace ingress-nginx \
  port-forward service/ingress-nginx-controller 18081:80
kubectl --context go-stream-analytics --namespace go-stream-analytics \
  port-forward service/prometheus-server 19090:80
kubectl --context go-stream-analytics --namespace go-stream-analytics \
  port-forward service/grafana 13000:3000
kubectl --context go-stream-analytics --namespace go-stream-analytics \
  port-forward service/prometheus-alertmanager 19093:9093
```

В Grafana доступны «Поток HTTP», «Аномалии потока» и «Масштабирование сервиса». Оповещение TooManyStreamAnomalies срабатывает выше 5 аномалий в минуту. Alertmanager показывает предупреждение в своём интерфейсе. Внешний получатель для лаборатории не требуется.

## Замеры

```sh
./scripts/run-load.sh load-500 ingest 500 300
MIN_SUCCESSFUL_RPS=1000 ./scripts/run-load.sh load-1200 ingest 1200 50
./scripts/run-load.sh cache-off bypass 500 15
./scripts/run-load.sh cache-on cache 500 15
```

Один цикл k6 выполняет один HTTP-запрос. Скрипт проверяет долю успешных запросов, минимальную пропускную способность, число пропусков генератора и p95 менее 50 мс. Логи и JSON сохраняются в evidence/logs. Перед сравнением кэша примите хотя бы одно событие, затем остановите отправку, чтобы обе ветки анализировали одну версию. При необходимости укажите K6_BINARY или SERVICE_ORIGIN.

HPA реагирует на среднюю загрузку CPU в процентах от запроса CPU пода. В лабораторном профиле запрос откалиброван для демонстрации на одном Mac. Границы HPA составляют 2–5 реплик при цели 70%. Отдельный headless Service даёт Prometheus адреса всех Go-подов.

Для pprof откройте доступ только к одному поду и снимайте профиль под нагрузкой.

```sh
kubectl --context go-stream-analytics --namespace go-stream-analytics \
  port-forward deployment/go-stream-analytics 16060:6060
curl -fsS 'http://127.0.0.1:16060/debug/pprof/profile?seconds=15' -o go-stream-analytics.prof
go tool pprof -top go-stream-analytics.prof
```

Лабораторный Redis работает в одном экземпляре без дискового тома. Для витрины включён volatile-lru с 64 MiB. Записи состояния окна и номера версии не имеют TTL, поэтому их не выбирает политика eviction. Перезапуск Redis сбрасывает состояние. Принятое Redis событие может попасть в окно даже при таймауте клиента до получения ответа. Для производственного потока потребуется ключ идемпотентности и политика повторов.

Завершить работу локального стенда с сохранением профиля Minikube можно командой `minikube stop --profile=go-stream-analytics`. Исторические графики нужно выгрузить до остановки, так как учебный Prometheus работает без постоянного тома.

## Сравнение задержки кэша

В комплекте измерены три пары по 15 секунд без записи событий. Файлы read-bypass и read-cache хранят итоговые цифры k6. Скрипт `scripts/compare-cache.py` сопоставляет время HTTP-обработчика по двум счётчикам Prometheus и использует центральные 10 секунд каждого прогона. k6 измеряет запрос до Ingress и обратно, поэтому его результат включает сетевой путь. Успешные ответы сравниваются отдельно от пропущенных генератором запусков.

Проверки HPA с разными запросами CPU описаны в отчёте. Первичный пятиминутный прогон и тест 1 200 запросов/с сохранены под именами load-500 и load-1200. Повторный пятиминутный прогон после калибровки сохраняется как load-500-calibrated.

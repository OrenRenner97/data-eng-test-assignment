# Data Engineering Test Assignment

Тестовое задание для инженера данных: обработка данных о показах рекламы и событиях с использованием PySpark и Apache Airflow.

## Структура проекта

```
data-eng-test-assignment/
│
├── README.md
│
├── data/
│   ├── interview.X.csv          # Лог показов (impressions)
│   └── interview.y.csv          # Лог событий (conversions)
│
├── src/
│   ├── etl/
│   │   ├── main.py              # Точка входа ETL pipeline
│   │   ├── utils/               # Переиспользуемые утилиты
│   │   └── aggregations/        # Модули агрегации (3 витрины)
│   │       └── build_aggregations.py
│   └── airflow/
│       └── dags/
│           └── de_assignment_dag.py  # Airflow DAG
│
├── output/                      # Результаты обработки (Parquet файлы)
│
└── docker/
    ├── Dockerfile.spark         # Docker образ для Spark
    ├── Dockerfile.airflow       # Docker образ для Airflow
    └── docker-compose.yml       # Docker Compose конфигурация
```

## Описание решения

### Задача 1: PySpark ETL Pipeline

**Файл:** `src/etl/main.py`

Основной ETL pipeline выполняет следующие шаги:

1. **Чтение данных**: Загружает `interview.X.csv` и `interview.y.csv` в PySpark DataFrames
2. **Преобразование даты**: Создает колонку `reg_date` из `reg_time` (только дата, без времени)
3. **Объединение данных**: Выполняет LEFT JOIN по ключу `uid` (чтобы сохранить все показы)
4. **Агрегация**: Создает три витрины данных:
   - Витрина 1: по `reg_date` и `mm_dma`
   - Витрина 2: по `reg_date` и `site_id`
   - Витрина 3: по `reg_date` и `hardware`
5. **Сохранение**: Сохраняет результаты в формате Parquet с партиционированием по `reg_date`

**Модуль агрегации:** `src/etl/aggregations/build_aggregations.py`

Использует универсальную функцию `build_base_aggregation()` для создания агрегаций:
- `impression_count`: общее количество показов
- `event_count_{tag}`: количество событий каждого типа (динамически для всех уникальных тегов)

Используется эффективный подход с `pivot()` для подсчета событий по типам.

### Задача 2: Apache Airflow DAG

**Файл:** `src/airflow/dags/de_assignment_dag.py`

DAG настроен для:
- Ежедневного запуска (`schedule_interval='@daily'`)
- Обработки исторических данных (`catchup=True`)
- Запуска PySpark скрипта через `spark-submit`

## Запуск проекта

### Требования

- Docker и Docker Compose
- Минимум 4GB свободной RAM

### Инструкция по запуску

1. **Перейдите в директорию docker:**
   ```bash
   cd docker
   ```

2. **Запустите контейнеры:**
   ```bash
   docker-compose up --build
   ```

3. **Доступ к сервисам:**
   - Airflow Web UI: http://localhost:8081
     - Username: `admin`
     - Password: `admin`
   - Spark Master UI: http://localhost:8080

4. **Запуск DAG в Airflow:**
   - Откройте Airflow Web UI
   - Найдите DAG `de_assignment_etl`
   - Включите DAG (toggle switch)
   - Запустите DAG вручную или дождитесь автоматического запуска
   - Для обработки исторических данных включите "Trigger DAG w/ config" и выберите нужный период

### Ручной запуск ETL без Airflow (пример тестового прогона)

Быстрый успешный прогон, который записывает витрины в `output/`:

```bash
# 1) Поднять стек (из каталога docker)
cd docker
docker compose up -d

# 2) Выполнить ETL внутри Airflow контейнера в локальном режиме Spark
docker compose exec airflow-webserver bash -lc \
  'export PYTHONPATH=/opt/airflow/src:$PYTHONPATH && \
   spark-submit --master local[2] /opt/airflow/src/etl/main.py \
     --input-dir /data --output-dir /output --process-date 2021-07-21'

# 3) Проверить результирующие партиции на хосте
ls -R ../output
```

Альтернативно можно запускать на кластере Spark (если в окружении отсутствуют проблемы rename на bind-монтах):

```bash
docker compose exec airflow-webserver bash -lc \
  'export PYTHONPATH=/opt/airflow/src:$PYTHONPATH && \
   spark-submit --master spark://spark-master:7077 /opt/airflow/src/etl/main.py \
     --input-dir /data --output-dir /output --process-date 2021-07-21'
```

## Результаты

После выполнения ETL pipeline в директории `output/` будут созданы три директории с Parquet файлами:

- `output/mm_dma_aggregation/` - агрегация по региону (mm_dma)
- `output/site_id_aggregation/` - агрегация по сайту (site_id)
- `output/hardware_aggregation/` - агрегация по типу устройства (hardware)

Каждая директория партиционирована по `reg_date` для оптимизации запросов.

Пример путей после тестового прогона за конкретную дату:

```bash
output/mm_dma_aggregation/reg_date=2021-07-21/
output/site_id_aggregation/reg_date=2021-07-21/
output/hardware_aggregation/reg_date=2021-07-21/
```

## Технологии

- **PySpark 3.4.0** - обработка больших данных
- **Apache Airflow 2.7.0** - оркестрация ETL процессов.э
- **Docker** - контейнеризация окружения
- **Parquet** - колоночный формат для хранения результатов

## Особенности реализации

1. **Универсальная схема агрегации**: Легко расширяется для добавления новых измерений
2. **Эффективная обработка**: Использует pivot для подсчета событий без загрузки данных в драйвер
3. **Партиционирование**: Результаты партиционированы по дате для оптимизации запросов
4. **Обработка отсутствующих данных**: Корректно обрабатывает показы без событий (LEFT JOIN)


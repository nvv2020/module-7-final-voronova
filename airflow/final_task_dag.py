from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import os
import pandas as pd
import pandera as pa
from pandera import DataFrameSchema, Column, Check, Float, Int, String

BUCKET_NAME = "r-mlops-bucket-8-1-4-32159417"
RAW_DATA_PREFIX = "raw_data"
TRANSFORMED_DATA_PREFIX = "transformed_data"

def strict_datetime_column(series: pd.Series) -> bool:
    def is_strict_format(val):
        try:
            datetime.strptime(val, "%Y-%m-%d %H:%M:%S UTC")
            return True
        except:
            return False
    # Здесь получаем булевую маску для всего столбца
    mask = series.apply(is_strict_format)
    # Колоночная проверка — либо ВСЕ True, либо ошибка
    return mask

def process_s3_data(**context):
    """Обрабатывает данные из S3 и сохраняет результаты обратно в S3"""
    # Локальная директория для временного хранения файлов
    local_dir = f"/tmp/worker_data"
    os.makedirs(local_dir, exist_ok=True)

    # Создаём S3Hook для взаимодействия с S3
    s3_hook = S3Hook(aws_conn_id='aws_default')

    # Скачиваем исходные файлы из S3
    files_to_download = ['uber.csv']
    for filename in files_to_download:
        s3_key = f"{RAW_DATA_PREFIX}/{filename}"
        local_path = os.path.join(local_dir, filename)

        file_content = s3_hook.read_key(
            key=s3_key,
            bucket_name=BUCKET_NAME
        )

        # Записываем содержимое в локальный файл
        with open(local_path, 'w', encoding='utf-8') as f:
            f.write(file_content)

        print(f"Downloaded {s3_key} from S3 to {local_path}")

    df = pd.read_csv(os.path.join(local_dir, "uber.csv"))
    df = df[
        [
            "pickup_datetime", "fare_amount", "pickup_longitude", "pickup_latitude",
            "dropoff_longitude", "dropoff_latitude", "passenger_count"
        ]
    ]  

    # УДАЛЯЕМ пустые значения, иначе приведение к Int упадет
    df = df.dropna()

    # Теперь валидируем
    try:
        df = taxi_schema.validate(df, lazy=True)
    except pa.errors.SchemaErrors as err:
        df = df[~df.index.isin(err.failure_cases["index"])]


    # df = taxi_schema(
    #     pd.read_csv(os.path.join(local_dir, "uber.csv")).drop(columns="Unnamed: 0", errors='ignore'),
    #     lazy=True
    # )
    # df_year = years_schema(
    #     pd.read_csv(os.path.join(local_dir, "uber.csv"))[["id", "year"]],
    #     lazy=True
    # )

    # Сохраняем обработанные данные локально
    processed_dataset_path = os.path.join(local_dir, "processed_uber.csv")
    # processed_data_path = os.path.join(local_dir, "processed_data.csv")

    df.to_csv(processed_dataset_path, index=False)
    # df_year.to_csv(processed_data_path, index=False)

    # Загружаем обработанные файлы обратно в S3
    files_to_upload = [
        ("processed_uber.csv", processed_dataset_path)
        # ,("processed_data.csv", processed_data_path)
    ]

    uploaded_keys = []
    for s3_filename, local_path in files_to_upload:
        s3_key = f"{TRANSFORMED_DATA_PREFIX}/{s3_filename}"

        s3_hook.load_file(
            filename=local_path,
            key=s3_key,
            bucket_name=BUCKET_NAME,
            replace=True
        )
        uploaded_keys.append(s3_key)
        print(f"Uploaded {local_path} to S3 as {s3_key}")

    return {
        "uploaded_files": uploaded_keys,
        "bucket_name": BUCKET_NAME
    }


taxi_schema = pa.DataFrameSchema(
    columns={
        "pickup_datetime": Column(
            String,
            checks=Check(strict_datetime_column, 
                         error="pickup_datetime не все значения соответствуют формату 'YYYY-MM-DD HH:MM:SS UTC'")
        ),
        "fare_amount": Column(
            Float,
            checks=[
                Check.ge(0),
                Check.le(1000)
            ]
        ),
        "pickup_longitude": Column(
            Float,
            checks=[
                Check.ge(-180),
                Check.le(180)
            ]
        ),
        "pickup_latitude": Column(
            Float,
            checks=[
                Check.ge(-180),
                Check.le(180)
            ]
        ),
        "dropoff_longitude": Column(
            Float,
            checks=[
                Check.ge(-180),
                Check.le(180)
            ]
        ),
        "dropoff_latitude": Column(
            Float,
            checks=[
                Check.ge(-180),
                Check.le(180) 
            ]
        ),
        "passenger_count": Column(
            Int,
            checks=[
                Check.ge(1),   
                Check.lt(10)   
            ]
        ),
    },
    coerce=True,
    strict=True,
    ordered=False
)

##################### MAIN DAG ################################ 

with DAG(
        'MyS3Task_09',
        start_date=datetime(2026, 3, 11),
        schedule="@hourly",
        tags=['VoronovaAnastasiya'],
        catchup=False,
        description='HW for 7 unit.'
) as dag:
    # Шаг 1: Проверка существования исходных файлов в S3 перед началом обработки
    check_raw_files_in_s3 = S3KeySensor(
        task_id='check_raw_files_in_s3',
        bucket_name=BUCKET_NAME,
        bucket_key=[
            f"{RAW_DATA_PREFIX}/uber.csv"
        ],
        aws_conn_id='aws_default',
        timeout=60,  # 5 минут timeout
        poke_interval=30,  # проверка каждые 30 секунд
        mode='poke'
    )

    # Шаг 2: Обработка данных из S3 и сохранение результатов обратно в S3
    process_data_from_s3 = PythonOperator(
        task_id='process_data_from_s3',
        python_callable=process_s3_data
    )

    # Шаг 3: Проверка существования обработанных файлов в S3 после завершения ETL
    check_transformed_files_in_s3 = S3KeySensor(
        task_id='check_transformed_files_in_s3',
        bucket_name=BUCKET_NAME,
        bucket_key=[
            f"{TRANSFORMED_DATA_PREFIX}/processed_uber.csv"
        ],
        aws_conn_id='aws_default',
        timeout=60,  # 5 минут timeout
        poke_interval=10,  # проверка каждые 10 секунд
        mode='poke'
    )

    # Определение последовательности выполнения задач
    check_raw_files_in_s3 >> process_data_from_s3 >> check_transformed_files_in_s3
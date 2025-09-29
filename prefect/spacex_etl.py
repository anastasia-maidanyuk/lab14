from prefect import flow, task
from prefect_shell import ShellOperation

@task
def collect_and_send_data():
    """Збір даних з SpaceX API та відправка у Kafka"""
    ShellOperation(
        commands=["python /opt/prefect/flows/collect_data.py"],
        stream_output=True
    ).run()

@task
def save_to_bronze():
    """Збереження сирих даних у Bronze таблицю"""
    ShellOperation(
        commands=["python /opt/prefect/flows/save_to_bronze.py"],
        stream_output=True
    ).run()

@task
def save_to_silver():
    """Очищення та трансформація даних у Silver таблицю"""
    ShellOperation(
        commands=["python /opt/prefect/flows/save_to_silver.py"],
        stream_output=True
    ).run()

@task
def save_to_gold():
    """Агрегація та аналітика у Gold таблицю"""
    ShellOperation(
        commands=["python /opt/prefect/flows/save_to_gold.py"],
        stream_output=True
    ).run()

@flow(name="SpaceX Fairings ETL Pipeline")
def spacex_flow():
    """
    Основний ETL pipeline для аналізу даних про обтічники SpaceX
    """
    # Послідовне виконання завдань з очікуванням завершення попередніх
    data = collect_and_send_data.submit()
    bronze = save_to_bronze.submit(wait_for=[data])
    silver = save_to_silver.submit(wait_for=[bronze])
    save_to_gold.submit(wait_for=[silver])

if __name__ == "__main__":
    spacex_flow()
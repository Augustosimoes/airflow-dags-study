from airflow.decorators import dag, task
from datetime import datetime


@dag(
    dag_id="dag_xcom_registros",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False
)
def dag_xcom_registros():

    @task
    def contar_clientes():
        total = 1500
        print(f"Total clientes: {total}")
        return total

    @task
    def validar_quantidade(total):
        if total < 100:
            raise Exception("Poucos registros encontrados")

        print("Validação OK")

    total = contar_clientes()

    validar_quantidade(total)


dag = dag_xcom_registros()
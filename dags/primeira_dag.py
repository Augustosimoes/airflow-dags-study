from airflow.decorators import dag, task
from datetime import datetime


@dag(
    dag_id="primeira_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["estudo"]
)
def minha_primeira_dag():

    @task
    def inicio():
        print("Iniciando DAG")

    @task
    def processamento():
        print("Processando dados")

    @task
    def fim():
        print("Finalizando DAG")

    inicio() >> processamento() >> fim()


dag = minha_primeira_dag()
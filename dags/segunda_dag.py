from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="dag_xcom_exemplo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False
)
def dag_xcom_exemplo():

    @task
    def gerar_numero():
        numero = 42
        print(f"Gerando número: {numero}")
        # Retornamos um dicionário em vez do número primitivo
        return {"numero_gerado": numero}

    @task
    def consumir_numero(dados_recebidos):
        # Extraímos o valor de dentro do dicionário
        numero = dados_recebidos["numero_gerado"]
        
        print(f"Recebi o número: {numero}")
        print(f"Número multiplicado por 10: {numero * 10}")

    # O fluxo da DAG permanece o mesmo
    valor = gerar_numero()
    consumir_numero(valor)

dag = dag_xcom_exemplo()
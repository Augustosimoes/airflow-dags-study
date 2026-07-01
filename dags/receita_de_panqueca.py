from airflow.decorators import dag, task
from datetime import datetime


@dag(
    dag_id='pancake_recipe',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=['estudo', 'panqueca']
)
def receita():

    @task
    def ingredientes():

        farinha = 10
        leite = 15
        ovo = 2
        sal = 5

        print(
            f'Farinha: {farinha}, '
            f'Leite: {leite}, '
            f'Ovos: {ovo}, '
            f'Sal: {sal}'
        )

        return {
            'flour': farinha,
            'milk': leite,
            'egg': ovo,
            'salt': sal
        }

    @task
    def soma_ingredientes(ingredientes):

        total = (
            ingredientes['flour']
            + ingredientes['milk']
            + ingredientes['egg']
            + ingredientes['salt']
        )

        print(f'Total de ingredientes: {total}')

        return total

    dados = ingredientes()

    soma_ingredientes(dados)


dag = receita()
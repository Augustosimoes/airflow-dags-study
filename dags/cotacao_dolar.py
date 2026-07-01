from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.utils.dates import days_ago
import json

def _process_exchange_rate(ti):
    exchange_rate_data = ti.xcom_pull(task_ids='fetch_exchange_rate')
    if exchange_rate_data:
        # Assuming the API returns a JSON with "USDBRL" as a key for dollar-to-real
        # and inside it, a "bid" key for the buying price.
        data = json.loads(exchange_rate_data)
        dolar_real_bid = data['USDBRL']['bid']
        print(f"Cotação Dólar/Real (Compra): {dolar_real_bid}")
        # You can push this value to XCom for further tasks if needed
        ti.xcom_push(key='dolar_real_bid', value=dolar_real_bid)
    else:
        print("Não foi possível obter os dados da cotação do dólar.")

with DAG(
    dag_id='cotacao_dolar_vs_real',
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    tags=['cotacao', 'dolar', 'api'],
) as dag:
    fetch_exchange_rate = SimpleHttpOperator(
        task_id='fetch_exchange_rate',
        http_conn_id='awesome_api_connection', # This connection needs to be configured in Airflow UI
        endpoint='json/last/USD-BRL',
        method='GET',
        response_filter=lambda response: response.text,
        log_response=True,
    )

    process_exchange_rate = PythonOperator(
        task_id='process_exchange_rate',
        python_callable=_process_exchange_rate,
    )

    fetch_exchange_rate >> process_exchange_rate
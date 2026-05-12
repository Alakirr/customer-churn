from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


with DAG(
    dag_id='main_dag',
    start_date=datetime(2024, 1, 1),
    schedule='0 20 * * *',
    catchup=False,
    tags=['main', 'activate_flow'],
) as dag:

    run_update_stg2ods = TriggerDagRunOperator(
        task_id='run_update_stg2ods__move_dag',
        trigger_dag_id='run_update_stg2ods__move_dag',
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    run_update_ods2dds_move_inference = TriggerDagRunOperator(
        task_id='run_update_ods2dds_move_inference_dag',
        trigger_dag_id='run_update_ods2dds_move_inference_dag',
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    run_update_dds2dm_move = TriggerDagRunOperator(
        task_id='run_update_dds2dm_move_dag',
        trigger_dag_id='run_update_dds2dm_move_dag',
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    (
        run_update_stg2ods >> run_update_ods2dds_move_inference >> run_update_dds2dm_move
    )
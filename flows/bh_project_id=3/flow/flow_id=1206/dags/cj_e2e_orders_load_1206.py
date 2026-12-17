
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='cj_e2e_orders_load_1206', dag_params={})
lineage_task = LineageTask(dag_id='cj_e2e_orders_load_1206', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='cj_e2e_orders_load_1206',
    default_args=default_args,
    schedule='0 0 * * *',
    catchup=False,
    tags=['12346', 'dev'],
    params={
    "customer_root_base": "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test",
    "pipelines_base_path": "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/pipelines",
    "runtime_params_base_path": "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/runtime_params",
    "bh_environment_name": "test-azure-manage-identity",
    "bh_environment_id": 424,
    "bh_kc_secret_url": "bh-app-vinaytenant-azure-keycloak-424-v2-secrets",
    "region": "eastus2",
    "azure_region": "eastus2",
    "cloud_type": "azure",
    "cloud_provider": "azure"
}
) as dag:


    from airflow.operators.python import PythonOperator
    start_flow_task = PythonOperator(
        task_id='start_flow_task',
        python_callable=common_task.start_dag_task,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        params = {
            'flow_id': 1206,
            'flow_name': 'cj_e2e_orders_load',
            'flow_key': 'cj_e2e_orders_load',
            'bh_project_id': 3,
            'project_name': 'DemoProject',
            'flow_tags': [{'key': 'drn', 'value': '12346'}, {'key': 'environment', 'value': 'dev'}],
            'flow_type': 'DATA_PIPELINE',
            'tenant_id': 2,
            'flow_status': 'In Progress',
        }
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.azure_container_job import acquire_azure_container_job

    _acquire_params = {
        "compute_config_id": 213,
        "airflow_connection_id": "azure_default",
        "ingestion_group_id": None,
        "flow_id": 1206
    }
    create_compute = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='create_compute',
        python_callable=acquire_azure_container_job,
        params=_acquire_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.azure_container_job import submit_job_to_azure_container_job
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_job_{{ ts_nodash }}",
            "job_type": "container",
            "parameters": [
                "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/pipelines/bh_project_id=3/pipeline/pipeline_id=2990/cj_e2e_orders_load.json",
                "azure",
                "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/schemas"
            ],
            "args": [
                "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/pipelines/bh_project_id=3/pipeline/pipeline_id=2990/cj_e2e_orders_load.json",
                "azure",
                "abfss://tmp@bhdevdatalake.dfs.core.windows.net/container-job-test/schemas"
            ]
        },
        "engine_type": "python",
        "pool_enabled": False,
        "airflow_connection_id": "azure_default",
        "ingestion_group_id": None,
        "flow_id": 1206,
        "pipeline_id": 2990,
        "pipeline_name": "cj_e2e_orders_load",
        "pipeline_key": "cj_e2e_orders_load",
        "compute_xcom_key": "return_value",
        "facts_source": "azure_container_job",
        "cloud_provider": "azure",
        "compute_config_id": 213,
        "feed_name": "cj_e2e_orders_load",
        "feed_id": "cj_e2e_orders_load"
    }
    run_job = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_job',
        python_callable=submit_job_to_azure_container_job,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.azure_container_job import safety_release_azure_container_job

    _release_params = {
        "compute_task_id": "create_compute",
        "ingestion_group_id": None,
        "flow_id": 1206
    }
    delete_compute = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='delete_compute',
        python_callable=safety_release_azure_container_job,
        params=_release_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        trigger_rule='all_done',
    )


    from airflow.operators.python import PythonOperator
    end_flow_task = PythonOperator(
        task_id='end_flow_task',
        pre_execute=common_task.pre_execute_callback,
        python_callable=common_task.end_dag_task,
        on_success_callback=common_task.flow_success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    start_flow_task >> create_compute
    create_compute >> run_job
    run_job >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task

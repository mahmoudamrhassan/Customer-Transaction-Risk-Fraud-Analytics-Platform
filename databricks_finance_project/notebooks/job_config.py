# Databricks Workflow (Job) Definition
# Deploy via Databricks CLI: databricks jobs create --json-file job_config.json
# Or import via Workflows UI > Create Job > "Edit as JSON"

job_config = {
    "name": "finance_banking_etl_pipeline",
    "tags": {"project": "finance_banking_analytics"},
    "tasks": [
        {
            "task_key": "bronze_ingestion",
            "notebook_task": {
                "notebook_path": "/Repos/finance_project/notebooks/01_bronze_ingestion"
            },
            "new_cluster": {
                "spark_version": "14.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2",
                "num_workers": 2
            }
        },
        {
            "task_key": "silver_transformation",
            "depends_on": [{"task_key": "bronze_ingestion"}],
            "notebook_task": {
                "notebook_path": "/Repos/finance_project/notebooks/02_silver_transformation"
            },
            "new_cluster": {
                "spark_version": "14.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2",
                "num_workers": 2
            }
        },
        {
            "task_key": "gold_aggregation",
            "depends_on": [{"task_key": "silver_transformation"}],
            "notebook_task": {
                "notebook_path": "/Repos/finance_project/notebooks/03_gold_aggregation"
            },
            "new_cluster": {
                "spark_version": "14.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2",
                "num_workers": 2
            }
        }
    ],
    "schedule": {
        "quartz_cron_expression": "0 0 2 * * ?",
        "timezone_id": "Africa/Cairo",
        "pause_status": "UNPAUSED"
    },
    "email_notifications": {
        "on_failure": ["data-team@bank.com"]
    }
}

if __name__ == "__main__":
    import json
    print(json.dumps(job_config, indent=2))

class PipelineConfig:

    # Caminhos dentro do container
    RESTAURANTS_PATH = "/opt/bitnami/spark/storage/mysql/restaurants/01JS4W5A7YWTYRQKDA7F7N95VY.jsonl"
    USERS_PATH       = "/opt/bitnami/spark/storage/mongodb/users/01JS4W5A7WWZBQ6Y1C465EYR76.jsonl"
    ORDERS_PATH      = "/opt/bitnami/spark/storage/kafka/orders/01JS4W5A7XY65S9Z69BY51BEJ4.jsonl"
    DRIVERS_PATH     = "/opt/bitnami/spark/storage/postgres/drivers/01JS4W5A74BK7P4BPTJV1D3MHA.jsonl"

    OUTPUT_BASE            = "/opt/bitnami/spark/jobs/output"
    ORDERS_OUTPUT          = f"{OUTPUT_BASE}/orders_analysis"
    RESTAURANTS_OUTPUT     = f"{OUTPUT_BASE}/restaurants_analysis"
    

    APP_NAME     = "Spark ETL Design Patterns"
    SPARK_MASTER = "spark://etl-spark-master:7077"
    SPARK_CONF   = {
        "spark.sql.shuffle.partitions": "10",
        "spark.sql.adaptive.enabled": "true",
        "spark.driver.memory": "1g",
    }

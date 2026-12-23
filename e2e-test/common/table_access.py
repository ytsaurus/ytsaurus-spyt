spark_conf_distributed_enabled = {"spark.yt.read.ytDistributedReading.enabled": "true"}

spark_conf_distributed_disabled = {"spark.yt.read.ytDistributedReading.enabled": "false"}

spark_conf_partitioning_disabled = spark_conf_distributed_disabled | {"spark.yt.read.ytPartitioning.enabled": "false"}


def create_table_with_acl(yt_client, table_path, acl_rules, optimize_for: str = "lookup"):
    yt_client.create(
        "table",
        table_path,
        attributes={
            "schema": [
                {"name": "key", "type": "int64"},
                {"name": "value", "type": "string"},
            ],
            "optimize_for": optimize_for,
            "acl": acl_rules,
        },
    )
    yt_client.write_table(table_path, [{"key": i, "value": str(i)} for i in range(5)])


def create_rls_table(yt_client, table_path, user_name, optimize_for: str = "lookup"):
    acl_rules = [
        {
            "action": "allow",
            "subjects": [user_name],
            "permissions": ["read"],
            "row_access_predicate": "key in (3, 4)",
        },
    ]
    create_table_with_acl(yt_client, table_path, acl_rules, optimize_for)


def create_cls_table(yt_client, table_path, user_name, optimize_for: str = "lookup"):
    acl_rules = [
        {
            "action": "deny",
            "subjects": [user_name],
            "permissions": ["read"],
            "columns": ["value"],
        },
    ]
    create_table_with_acl(yt_client, table_path, acl_rules, optimize_for)

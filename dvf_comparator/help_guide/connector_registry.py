# help_guide/connector_registry.py

db_connectors = {
    "snowflake": {
        "description": "Snowflake is a fully managed, cloud-native data warehouse that supports highly scalable analytics workloads. It separates compute from storage, supports automatic scaling, and allows for seamless data sharing.",
        "required_params": [
            "user",
            "password",
            "account",
            "warehouse",
            "database",
            "role",
        ],
        "Optional_params": ["schema"],
    },
    "oracle": {
        "description": "Oracle Database is a multi-model relational database used widely in enterprise environments. It is known for reliability, performance, and advanced features like stored procedures, triggers, and partitioning.",
        "required_params": ["user", "password", "host", "port", "sid"],
        "Optional_params": ["schema"],
    },
    "postgres": {
        "description": "PostgreSQL is a powerful, open-source object-relational database system known for standards compliance, reliability, and advanced querying capabilities.",
        "required_params": ["user", "password", "host", "port", "database"],
        "Optional_params": ["schema"],
    },
    "API": {
        "description": "APIs (Application Programming Interfaces) allow your application to connect with external services to fetch or send data over HTTP/S protocols. This could include RESTful APIs, GraphQL, or other formats returning JSON/XML responses.",
        "required_params": ["url", "method"],
        "Optional_params": [
            "headers",
            "query_params",
            "payload",
            "path_params",
        ],
    },
}

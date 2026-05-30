# help_guide/rules_registry.py

rules_info = {
    "cbc": {
        "description": "Column-by-Column comparison between source and target datasets.",
        "required_keys": ["source_one_query", "source_two_query"],
    },
    "consistency_check": {
        "description": "Checks data consistency within a single dataset.",
        "required_keys": ["source_one_query"],
    },
    "range_check": {
        "description": "Validates if column values fall within a defined range.",
        "required_keys": ["source_one_query", "range"],
    },
}

"""
Basic Template for generating an algorithm summary report.
"""
def print_report(report):
    """
    Log summary report in terminal
    """
    print(f"\n**📅 Date:** {report['date']}")
    print(f"**🧠 Objective:** {report['objective']}\n")

    print("---\n\n## 🖥️ Environment Configuration\n")
    print("| Component | Value |")
    print("| --------- | ----- |")
    for k, v in report["environment"].items():
        if isinstance(v, dict):
            print(f"| **{k}** | *(see below)* |")
            print("```python")
            for sub_k, sub_v in v.items():
                print(f'SparkSession.builder.config("{sub_k}", "{sub_v}")')
            print("```")
        else:
            print(f"| **{k}** | {v} |")

    print("\n---\n\n## ⏱️ Execution Timings (Stage-Wise)\n")

    # Table header with fixed widths for alignment
    col1, col2, col3 = 40, 30, 25
    print(
        f"| {'Stage':<{col1}} | {'Time Taken':<{col2}} | {'Analytical Engine':<{col3}} |"
    )
    print(f"|{'-'*col1}|{'-'*col2}|{'-'*col3}|")

    total_time = 0.0
    for stage in report["stages"]:
        stage_name = f"✅ {stage['stage']}"
        time_taken = stage["time_taken"]
        engine = stage["analytical_engine"]
        print(
            f"| {stage_name:<{col1}} | {time_taken:<{col2}} | {engine:<{col3}} |"
        )

        # Extract float from '5.1 seconds'
        total_time += float(time_taken.split()[0])

    print("\n---\n\n## ⏳ **Total Execution Time**\n")
    print(
        f"**⏱️ ~{int(total_time // 60)} minutes {round(total_time % 60, 2)} seconds "
        f"({round(total_time, 2)} seconds)**"
    )

    print("\n---\n\n## 📦 Dataset Summary\n")
    print("| Metric | Value |")
    print("| ------ | ----- |")
    for k, v in report["dataset_summary"].items():
        print(f"| {k} | {v} |")

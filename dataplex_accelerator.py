import os
import time
from typing import List, Optional
from google.cloud import bigquery
from google.cloud import dataplex_v1
from google.api_core.exceptions import AlreadyExists

from rich.console import Console
from rich.prompt import Prompt
from rich.panel import Panel
from rich.table import Table

console = Console()

def get_project_id() -> str:
    console.print(Panel.fit("Welcome to the Dataplex Data Quality Accelerator", style="bold blue"))
    project_id = Prompt.ask("Please enter your GCP Project ID")
    return project_id

def get_location() -> str:
    location = Prompt.ask("Please enter the GCP Location for the Dataplex Scans", default="us-central1")
    return location

def get_bq_datasets(project_id: str) -> List[str]:
    try:
        client = bigquery.Client(project=project_id)
        datasets = list(client.list_datasets())
        return [d.dataset_id for d in datasets]
    except Exception as e:
        console.print(f"[red]Failed to list datasets: {e}[/red]")
        return []

def prompt_dataset_selection(datasets: List[str]) -> List[str]:
    if not datasets:
        console.print("[yellow]No datasets found in the given project.[/yellow]")
        return []

    console.print("\n[bold]Available Datasets:[/bold]")
    for idx, ds in enumerate(datasets, start=1):
        console.print(f"  {idx}. {ds}")
    
    all_index = len(datasets) + 1
    console.print(f"  {all_index}. All Datasets")

    selection = Prompt.ask(
        "\nWhich dataset(s) would you like to set up Data Quality for? (Enter comma-separated numbers)"
    )

    selected_indices = []
    for s in selection.split(","):
        s = s.strip()
        if s.isdigit():
            selected_indices.append(int(s))
    
    if all_index in selected_indices:
        return datasets
    
    selected_datasets = []
    for idx in selected_indices:
        if 1 <= idx <= len(datasets):
            selected_datasets.append(datasets[idx - 1])
    
    return selected_datasets

def get_bq_tables(project_id: str, dataset_id: str) -> List[str]:
    client = bigquery.Client(project=project_id)
    tables = list(client.list_tables(f"{project_id}.{dataset_id}"))
    return [t.table_id for t in tables]

def setup_and_run_dq(project_id: str, location: str, dataset_id: str, table_id: str) -> Optional[str]:
    client = dataplex_v1.DataScanServiceClient()
    bq_client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    
    try:
        table = bq_client.get_table(table_ref)
    except Exception as e:
        console.print(f"[red]Could not read table schema for {table_ref}: {e}[/red]")
        return None

    rules = []
    
    # 1. Rule: Table constraint - at least 1 row
    rules.append(
        dataplex_v1.DataQualityRule(
            dimension="COMPLETENESS",
            table_condition_expectation=dataplex_v1.DataQualityRule.TableConditionExpectation(
                sql_expression="COUNT(*) > 0"
            ),
            name="table-not-empty",
            description="Table should have more than 0 rows to be valid."
        )
    )
    
    # 2. Dynamic Rules based on Schema Inference
    if table.schema:
        for field in table.schema:
            col_name = field.name
            col_lower = col_name.lower()
            safe_col = col_name.replace('_', '-').lower()

            # Primary/First column completeness
            if field == table.schema[0]:
                rules.append(
                    dataplex_v1.DataQualityRule(
                        column=col_name,
                        dimension="COMPLETENESS",
                        non_null_expectation=dataplex_v1.DataQualityRule.NonNullExpectation(),
                        name=f"non-null-{safe_col}",
                        description=f"Primary/First column {col_name} should not contain null values."
                    )
                )
            
            # Uniqueness for Identifier Columns
            if col_lower.endswith("id") or col_lower == "id":
                rules.append(
                    dataplex_v1.DataQualityRule(
                        column=col_name,
                        dimension="UNIQUENESS",
                        uniqueness_expectation=dataplex_v1.DataQualityRule.UniquenessExpectation(),
                        name=f"unique-{safe_col}",
                        description=f"Identifier column {col_name} should contain unique values."
                    )
                )
                
            # Formatting for Email Columns
            if "email" in col_lower:
                rules.append(
                    dataplex_v1.DataQualityRule(
                        column=col_name,
                        dimension="VALIDITY",
                        regex_expectation=dataplex_v1.DataQualityRule.RegexExpectation(
                            regex="^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\\.[a-zA-Z0-9-.]+$"
                        ),
                        name=f"valid-email-{safe_col}",
                        description=f"Email column {col_name} should match standard email address formatting."
                    )
                )
                
            # Non-Null for core temporal or state fields
            if field.field_type in ["TIMESTAMP", "DATE"] or "status" in col_lower:
                rules.append(
                    dataplex_v1.DataQualityRule(
                        column=col_name,
                        dimension="COMPLETENESS",
                        non_null_expectation=dataplex_v1.DataQualityRule.NonNullExpectation(),
                        name=f"mandatory-{safe_col}",
                        description=f"Temporal or state column {col_name} must not be null."
                    )
                )
        
    spec = dataplex_v1.DataQualitySpec(rules=rules)
    
    # Generate a safe data scan ID
    raw_scan_id = f"dq-{dataset_id}-{table_id}"
    # Valid characters are lower-case letters, numbers, and hyphens
    safe_scan_id = "".join([c if c.isalnum() else "-" for c in raw_scan_id.lower()])[:63].strip("-")
    
    scan = dataplex_v1.DataScan(
        data=dataplex_v1.DataSource(
            resource=f"//bigquery.googleapis.com/projects/{project_id}/datasets/{dataset_id}/tables/{table_id}"
        ),
        data_quality_spec=spec
    )
    
    parent = f"projects/{project_id}/locations/{location}"
    scan_name = f"{parent}/dataScans/{safe_scan_id}"
    
    try:
        # Check if exists to avoid exception
        client.get_data_scan(name=scan_name)
        console.print(f"[yellow]Scan {safe_scan_id} already exists for {table_ref}. Re-running.[/yellow]")
    except Exception:
        # Doesn't exist, create it
        req = dataplex_v1.CreateDataScanRequest(
            parent=parent,
            data_scan_id=safe_scan_id,
            data_scan=scan
        )
        try:
            operation = client.create_data_scan(request=req)
            operation.result()
            console.print(f"[green]Successfully created Data Quality Scan: {safe_scan_id}[/green]")
        except AlreadyExists:
            pass
        except Exception as e:
            console.print(f"[red]Error creating scan for {table_ref}: {e}[/red]")
            return None
            
    # Run the scan
    try:
        run_req = dataplex_v1.RunDataScanRequest(name=scan_name)
        client.run_data_scan(request=run_req)
        console.print(f"Triggered execution for scan [cyan]{safe_scan_id}[/cyan]...")
        return scan_name
    except Exception as e:
        console.print(f"[red]Error running scan for {table_ref}: {e}[/red]")
        return None

def wait_and_fetch_results(scan_name: str) -> None:
    client = dataplex_v1.DataScanServiceClient()
    
    # Wait a few seconds to let job spin up
    time.sleep(5)
    
    latest_job = None
    # Polling logic
    for _ in range(30): # max 5 mins
        jobs = list(client.list_data_scan_jobs(parent=scan_name))
        if jobs:
            latest_job = jobs[0]
            if latest_job.state in (
                dataplex_v1.DataScanJob.State.SUCCEEDED, 
                dataplex_v1.DataScanJob.State.FAILED, 
                dataplex_v1.DataScanJob.State.CANCELLED
            ):
                break
        console.print(f"Waiting for results of {scan_name} (checking in 10s)...")
        time.sleep(10)
        
    if not latest_job or latest_job.state != dataplex_v1.DataScanJob.State.SUCCEEDED:
        console.print(f"[red]Scan did not succeed or timed out. State: {latest_job.state if latest_job else 'Unknown'}[/red]")
        return
        
    res = latest_job.data_quality_result
    
    score = res.score
    passed = res.passed
    
    table = Table(title=f"Data Quality Results for {scan_name.split('/')[-1]}")
    table.add_column("Rule Name", style="cyan")
    table.add_column("Dimension", style="magenta")
    table.add_column("Passed", justify="center")
    table.add_column("Failing Rows Ratio", justify="right")
    
    failed_rules = []
    
    for rule_res in res.rules:
        r_passed = "[green]Yes[/green]" if rule_res.passed else "[red]No[/red]"
        failing_ratio = f"{rule_res.null_expectation_result.ratio:.2f}" if rule_res.null_expectation_result else "N/A"
        # Extract generic metrics if available
        if hasattr(rule_res, 'evaluated_count') and rule_res.evaluated_count > 0:
            if hasattr(rule_res, 'passed_count'):
                fail_perc = (rule_res.evaluated_count - rule_res.passed_count) / rule_res.evaluated_count * 100
                failing_ratio = f"{fail_perc:.2f}%"

        table.add_row(rule_res.rule.name, rule_res.rule.dimension, r_passed, failing_ratio)
        
        if not rule_res.passed:
            failed_rules.append(rule_res.rule)

    console.print(f"\n[bold]Overall Score:[/bold] {score:.2f}% (Passed: {passed})")
    console.print(table)
    
    console.print("\n[bold]Areas of Improvement:[/bold]")
    if not failed_rules:
        console.print("[green]All data quality rules passed! Keep up the good data hygiene.[/green]")
    else:
        for fr in failed_rules:
            console.print(f"[yellow]- Insight: Rule '{fr.name}' failed. Description: {fr.description}[/yellow]")
            console.print("  [white]Actionable Item: Investigate the underlying data source or ETL process feeding this table.[/white]")
            
def main():
    project_id = get_project_id()
    if not project_id:
        return
        
    location = get_location()

    datasets = get_bq_datasets(project_id)
    selected_datasets = prompt_dataset_selection(datasets)
    
    if not selected_datasets:
        console.print("No datasets selected. Exiting.")
        return
        
    console.print(f"Starting Data Quality Setup for datasets: {', '.join(selected_datasets)}")
    
    scans_to_monitor = []
    
    for dataset in selected_datasets:
        console.print(f"\n[bold]Processing Dataset: {dataset}[/bold]")
        tables = get_bq_tables(project_id, dataset)
        
        if not tables:
            console.print(f"No tables found in {dataset}.")
            continue
            
        for table in tables:
            scan_name = setup_and_run_dq(project_id, location, dataset, table)
            if scan_name:
                scans_to_monitor.append(scan_name)
                
    console.print("\n" + "="*50)
    console.print("[bold]Data Quality Scans Initiated.[/bold]")
    console.print("="*50 + "\n")
    
    for scan_name in scans_to_monitor:
        wait_and_fetch_results(scan_name)

if __name__ == "__main__":
    main()

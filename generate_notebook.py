import json

notebook = {
 "cells": [
  {
   "cell_type": "markdown",
   "metadata": {},
   "source": [
    "# Dataplex Data Quality Accelerator\n",
    "Modify the variables in the initial cells and run iteratively."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "!pip install google-cloud-bigquery google-cloud-dataplex rich"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "import os\n",
    "import time\n",
    "from typing import List, Optional\n",
    "from google.cloud import bigquery\n",
    "from google.cloud import dataplex_v1\n",
    "from google.api_core.exceptions import AlreadyExists\n",
    "from rich.console import Console\n",
    "from rich.table import Table\n",
    "\n",
    "console = Console()"
   ]
  },
  {
   "cell_type": "markdown",
   "metadata": {},
   "source": [
    "## 1. Setup Configuration"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "# Hardcoded per your instruction\n",
    "PROJECT_ID = \"sadeeq-1200-20251125115341\"\n",
    "LOCATION = \"us-central1\"\n",
    "print(f\"Targeting Project: {PROJECT_ID} in {LOCATION}\")"
   ]
  },
  {
   "cell_type": "markdown",
   "metadata": {},
   "source": [
    "## 2. Dynamic Fetch & Select Datasets"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "def get_bq_datasets(project_id: str) -> List[str]:\n",
    "    client = bigquery.Client(project=project_id)\n",
    "    return [d.dataset_id for d in client.list_datasets()]\n",
    "\n",
    "datasets = get_bq_datasets(PROJECT_ID)\n",
    "print(\"Available Datasets:\")\n",
    "for idx, ds in enumerate(datasets, start=1):\n",
    "    print(f\"{idx}. {ds}\")\n",
    "all_index = len(datasets) + 1\n",
    "print(f\"{all_index}. All Datasets\")\n",
    "\n",
    "selection = input(\"\\nWhich dataset(s) would you like to set up Data Quality for? (Enter comma-separated numbers): \")\n",
    "selected_indices = [int(s.strip()) for s in selection.split(\",\") if s.strip().isdigit()]\n",
    "\n",
    "if all_index in selected_indices:\n",
    "    SELECTED_DATASETS = datasets\n",
    "else:\n",
    "    SELECTED_DATASETS = [datasets[idx - 1] for idx in selected_indices if 1 <= idx <= len(datasets)]\n",
    "\n",
    "print(\"\\nSelected for DQ:\", SELECTED_DATASETS)\n"
   ]
  },
  {
   "cell_type": "markdown",
   "metadata": {},
   "source": [
    "## 3. Core Engine Functions\n",
    "This encapsulates creation and polling."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "def get_bq_tables(project_id: str, dataset_id: str) -> List[str]:\n",
    "    client = bigquery.Client(project=project_id)\n",
    "    return [t.table_id for t in client.list_tables(f\"{project_id}.{dataset_id}\")]\n",
    "\n",
    "def setup_and_run_dq(project_id: str, location: str, dataset_id: str, table_id: str) -> Optional[str]:\n",
    "    client = dataplex_v1.DataScanServiceClient()\n",
    "    bq_client = bigquery.Client(project=project_id)\n",
    "    table_ref = f\"{project_id}.{dataset_id}.{table_id}\"\n",
    "    \n",
    "    try:\n",
    "        table = bq_client.get_table(table_ref)\n",
    "    except Exception as e:\n",
    "        console.print(f\"[red]Could not read table schema for {table_ref}: {e}[/red]\")\n",
    "        return None\n",
    "\n",
    "    rules = []\n",
    "    rules.append(\n",
    "        dataplex_v1.DataQualityRule(\n",
    "            dimension=\"COMPLETENESS\",\n",
    "            table_condition_expectation=dataplex_v1.DataQualityRule.TableConditionExpectation(\n",
    "                sql_expression=\"COUNT(*) > 0\"\n",
    "            ),\n",
    "            name=\"table-not-empty\",\n",
    "            description=\"Table should have more than 0 rows to be valid.\"\n",
    "        )\n",
    "    )\n",
    "    \n",
    "    if table.schema:\n",
    "        for field in table.schema:\n",
    "            col_name = field.name\n",
    "            col_lower = col_name.lower()\n",
    "            safe_col = col_name.replace('_', '-').lower()\n",
    "\n",
    "            if field == table.schema[0]:\n",
    "                rules.append(dataplex_v1.DataQualityRule(\n",
    "                    column=col_name,\n",
    "                    dimension=\"COMPLETENESS\",\n",
    "                    non_null_expectation=dataplex_v1.DataQualityRule.NonNullExpectation(),\n",
    "                    name=f\"non-null-{safe_col}\",\n",
    "                    description=f\"Primary/First column {col_name} should not contain null values.\"\n",
    "                ))\n",
    "            if col_lower.endswith(\"id\") or col_lower == \"id\":\n",
    "                rules.append(dataplex_v1.DataQualityRule(\n",
    "                    column=col_name, dimension=\"UNIQUENESS\",\n",
    "                    uniqueness_expectation=dataplex_v1.DataQualityRule.UniquenessExpectation(),\n",
    "                    name=f\"unique-{safe_col}\", description=f\"Identifier column {col_name} should contain unique values.\"\n",
    "                ))\n",
    "            if \"email\" in col_lower:\n",
    "                rules.append(dataplex_v1.DataQualityRule(\n",
    "                    column=col_name, dimension=\"VALIDITY\",\n",
    "                    regex_expectation=dataplex_v1.DataQualityRule.RegexExpectation(regex=\"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\\\\.[a-zA-Z0-9-.]+$\"),\n",
    "                    name=f\"valid-email-{safe_col}\", description=f\"Email column {col_name} should match email formatting.\"\n",
    "                ))\n",
    "            if field.field_type in [\"TIMESTAMP\", \"DATE\"] or \"status\" in col_lower:\n",
    "                rules.append(dataplex_v1.DataQualityRule(\n",
    "                    column=col_name, dimension=\"COMPLETENESS\",\n",
    "                    non_null_expectation=dataplex_v1.DataQualityRule.NonNullExpectation(),\n",
    "                    name=f\"mandatory-{safe_col}\", description=f\"Temporal/state column {col_name} must not be null.\"\n",
    "                ))\n",
    "        \n",
    "    spec = dataplex_v1.DataQualitySpec(rules=rules)\n",
    "    raw_scan_id = f\"dq-{dataset_id}-{table_id}\"\n",
    "    safe_scan_id = \"\".join([c if c.isalnum() else \"-\" for c in raw_scan_id.lower()])[:63].strip(\"-\")\n",
    "    \n",
    "    scan = dataplex_v1.DataScan(\n",
    "        data=dataplex_v1.DataSource(\n",
    "            resource=f\"//bigquery.googleapis.com/projects/{project_id}/datasets/{dataset_id}/tables/{table_id}\"\n",
    "        ),\n",
    "        data_quality_spec=spec\n",
    "    )\n",
    "    \n",
    "    parent = f\"projects/{project_id}/locations/{location}\"\n",
    "    scan_name = f\"{parent}/dataScans/{safe_scan_id}\"\n",
    "    \n",
    "    try:\n",
    "        client.get_data_scan(name=scan_name)\n",
    "        console.print(f\"[yellow]Scan {safe_scan_id} already exists. Re-running.[/yellow]\")\n",
    "    except Exception:\n",
    "        try:\n",
    "            client.create_data_scan(request=dataplex_v1.CreateDataScanRequest(parent=parent, data_scan_id=safe_scan_id, data_scan=scan)).result()\n",
    "            console.print(f\"[green]Created scan: {safe_scan_id}[/green]\")\n",
    "        except AlreadyExists:\n",
    "            pass\n",
    "        except Exception as e:\n",
    "            console.print(f\"[red]Error creating scan {safe_scan_id}: {e}[/red]\")\n",
    "            return None\n",
    "            \n",
    "    try:\n",
    "        client.run_data_scan(request=dataplex_v1.RunDataScanRequest(name=scan_name))\n",
    "        console.print(f\"Triggered execution for scan [cyan]{safe_scan_id}[/cyan]...\")\n",
    "        return scan_name\n",
    "    except Exception as e:\n",
    "        console.print(f\"[red]Error running scan: {e}[/red]\")\n",
    "        return None\n",
    "\n",
    "def wait_and_fetch_results(scan_name: str) -> None:\n",
    "    client = dataplex_v1.DataScanServiceClient()\n",
    "    time.sleep(5)\n",
    "    latest_job = None\n",
    "    for _ in range(30):\n",
    "        jobs = list(client.list_data_scan_jobs(parent=scan_name))\n",
    "        if jobs:\n",
    "            latest_job = jobs[0]\n",
    "            if latest_job.state in (dataplex_v1.DataScanJob.State.SUCCEEDED, dataplex_v1.DataScanJob.State.FAILED, dataplex_v1.DataScanJob.State.CANCELLED):\n",
    "                break\n",
    "        console.print(f\"Waiting for results of {scan_name} (checking in 10s)...\")\n",
    "        time.sleep(10)\n",
    "        \n",
    "    if not latest_job or latest_job.state != dataplex_v1.DataScanJob.State.SUCCEEDED:\n",
    "        console.print(\"[red]Scan did not succeed or timed out.[/red]\")\n",
    "        return\n",
    "        \n",
    "    res = latest_job.data_quality_result\n",
    "    table = Table(title=f\"Results for {scan_name.split('/')[-1]}\")\n",
    "    table.add_column(\"Rule\", style=\"cyan\")\n",
    "    table.add_column(\"Passed\", justify=\"center\")\n",
    "    table.add_column(\"Failing Ratio\", justify=\"right\")\n",
    "    \n",
    "    failed_rules = []\n",
    "    for rule_res in res.rules:\n",
    "        r_passed = \"[green]Yes[/green]\" if rule_res.passed else \"[red]No[/red]\"\n",
    "        failing_ratio = \"N/A\"\n",
    "        if hasattr(rule_res, 'evaluated_count') and rule_res.evaluated_count > 0:\n",
    "            fail_perc = (rule_res.evaluated_count - getattr(rule_res, 'passed_count', 0)) / rule_res.evaluated_count * 100\n",
    "            failing_ratio = f\"{fail_perc:.2f}%\"\n",
    "        table.add_row(rule_res.rule.name, r_passed, failing_ratio)\n",
    "        if not rule_res.passed: failed_rules.append(rule_res.rule)\n",
    "\n",
    "    console.print(f\"\\n[bold]Overall Score:[/bold] {res.score:.2f}% (Passed: {res.passed})\")\n",
    "    console.print(table)\n",
    "    \n",
    "    if failed_rules:\n",
    "        console.print(\"\\n[bold]Areas of Improvement:[/bold]\")\n",
    "        for fr in failed_rules:\n",
    "            console.print(f\"[yellow]- Review Rule '{fr.name}' failing condition: {fr.description}[/yellow]\")\n",
    "    else:\n",
    "        console.print(\"\\n[green]All checks passed successfully.[/green]\")\n"
   ]
  },
  {
   "cell_type": "markdown",
   "metadata": {},
   "source": [
    "## 4. Run Pipeline\n",
    "Loop through all selected datasets, trigger tables, and fetch results iteratively."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": None,
   "metadata": {},
   "outputs": [],
   "source": [
    "scans_to_monitor = []\n",
    "\n",
    "for dataset in SELECTED_DATASETS:\n",
    "    console.print(f\"\\n[bold]Processing Dataset: {dataset}[/bold]\")\n",
    "    tables = get_bq_tables(PROJECT_ID, dataset)\n",
    "    for table in tables:\n",
    "        scan_name = setup_and_run_dq(PROJECT_ID, LOCATION, dataset, table)\n",
    "        if scan_name: scans_to_monitor.append(scan_name)\n",
    "\n",
    "console.print(\"\\n===========================\\nWaiting on executed scans\\n===========================\")\n",
    "for scan_name in scans_to_monitor:\n",
    "    wait_and_fetch_results(scan_name)"
   ]
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {"name": "ipython", "version": 3},
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.10.12"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 2
}

with open("dataplex_accelerator_pipeline.ipynb", "w") as f:
    json.dump(notebook, f, indent=1)

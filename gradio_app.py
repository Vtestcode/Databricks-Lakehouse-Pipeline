import os
import shutil
import subprocess
from pathlib import Path

import gradio as gr

from run_pipeline import ROOT, resolve_python_executable
from utils.schema_normalizer import load_tabular_dataset, normalize_uploaded_dataframe


UPLOAD_DIR = ROOT / "uploads"
STAGES = ["Bronze", "Silver", "dbt seed", "dbt run", "dbt test"]
CSS = """
.gradio-container {
    background:
        radial-gradient(circle at top left, #f6efe5 0%, rgba(246, 239, 229, 0) 32%),
        radial-gradient(circle at top right, #dce8dd 0%, rgba(220, 232, 221, 0) 30%),
        linear-gradient(180deg, #f7f3eb 0%, #ebe3d5 100%);
}
#hero {
    padding: 28px;
    border: 1px solid #b99c73;
    border-radius: 24px;
    background:
        linear-gradient(135deg, rgba(255, 250, 243, 0.98) 0%, rgba(246, 237, 224, 0.95) 100%);
    box-shadow: 0 18px 50px rgba(94, 72, 37, 0.12);
}
#hero h1 {
    font-size: 2.4rem;
    margin-bottom: 0.25rem;
    letter-spacing: -0.03em;
    color: #1f2a44;
    font-weight: 800;
    text-shadow: 0 1px 0 rgba(255, 255, 255, 0.75);
}
#hero p {
    color: #4f4336;
    margin: 0;
    font-size: 1.05rem;
}
.panel {
    border: 1px solid #d3c4ac;
    border-radius: 20px;
    background: rgba(255, 252, 247, 0.92);
    box-shadow: 0 10px 24px rgba(88, 69, 37, 0.08);
}
"""


def _store_upload(uploaded_file):
    upload_path = Path(uploaded_file)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    dataset_path = UPLOAD_DIR / upload_path.name
    shutil.copyfile(upload_path, dataset_path)
    return dataset_path


def _render_stage_progress(active_stage, completed_stages=None):
    completed_stages = set(completed_stages or [])
    blocks = []

    for stage in STAGES:
        if stage in completed_stages:
            style = "background:#214d3d;color:#f6f1e8;border:1px solid #214d3d;box-shadow:0 10px 18px rgba(33,77,61,0.18);"
            marker = "Done"
        elif stage == active_stage:
            style = "background:#1f2a44;color:#f9f3ea;border:1px solid #1f2a44;box-shadow:0 10px 18px rgba(31,42,68,0.18);"
            marker = "Running"
        else:
            style = "background:#f7efe2;color:#4f4336;border:1px solid #cfb897;box-shadow:0 8px 16px rgba(120,94,58,0.08);"
            marker = "Waiting"

        blocks.append(
            f"<div style='flex:1;min-width:120px;padding:12px 14px;border-radius:16px;{style}'>"
            f"<div style='font-size:0.78rem;opacity:0.9;text-transform:uppercase;letter-spacing:0.08em'>{marker}</div>"
            f"<div style='font-size:1rem;font-weight:700;line-height:1.2'>{stage}</div>"
            f"</div>"
        )

    return "<div style='display:flex;gap:12px;flex-wrap:wrap;margin:8px 0 6px 0;'>" + "".join(blocks) + "</div>"


def _get_stage_state(output_lines):
    completed = set()
    active = None

    for line in output_lines:
        if "Running Bronze Layer" in line:
            active = "Bronze"
        elif "Bronze table created successfully" in line:
            completed.add("Bronze")
            active = "Silver"
        elif "Running Silver Layer" in line:
            active = "Silver"
        elif "Silver table created successfully" in line:
            completed.add("Silver")
            active = "dbt seed"
        elif "Running dbt seeds" in line:
            active = "dbt seed"
        elif "Completed successfully" in line and active == "dbt seed":
            completed.add("dbt seed")
            active = "dbt run"
        elif "Running dbt models" in line:
            active = "dbt run"
        elif "Done. PASS=2" in line or "Finished running 1 table model, 1 view model" in line:
            completed.add("dbt run")
            active = "dbt test"
        elif "Running dbt tests" in line:
            active = "dbt test"
        elif "Done. PASS=3" in line or "Finished running 3 data tests" in line:
            completed.add("dbt test")

    return active, completed


def _detect_schema(raw_df):
    normalized_columns = {str(column).strip().lower().replace(" ", "_") for column in raw_df.columns}
    sales_columns = {"order_id", "customer_id", "product", "category", "quantity", "price", "order_date"}
    stock_columns = {"date", "open", "high", "low", "close", "volume"}

    if sales_columns.issubset(normalized_columns):
        return "Sales schema"
    if stock_columns.issubset(normalized_columns):
        return "Stock market schema"
    return "Generic tabular schema"


def preview_uploaded_dataset(uploaded_file):
    if uploaded_file is None:
        return (
            "Upload a CSV or JSON file to see a preview.",
            "",
            gr.Dataframe(value=None, visible=False),
            gr.File(value=None, visible=False),
        )

    dataset_path = _store_upload(uploaded_file)
    raw_df = load_tabular_dataset(dataset_path)
    normalized_df = normalize_uploaded_dataframe(raw_df, dataset_path)
    normalized_output_path = UPLOAD_DIR / f"{dataset_path.stem}_normalized.csv"
    normalized_df.to_csv(normalized_output_path, index=False)
    numeric_columns = list(raw_df.select_dtypes(include=["number"]).columns)

    schema_info = _detect_schema(raw_df)
    metrics = (
        f"Detected schema: {schema_info}\n"
        f"Rows: {len(raw_df):,}\n"
        f"Columns: {len(raw_df.columns)}\n"
        f"Numeric columns: {len(numeric_columns)}"
    )

    summary = (
        f"Loaded `{dataset_path.name}`\n\n"
        f"- Rows: {len(raw_df):,}\n"
        f"- Original columns: {', '.join(map(str, raw_df.columns[:8]))}"
    )
    if len(raw_df.columns) > 8:
        summary += ", ..."

    return (
        summary,
        metrics,
        gr.Dataframe(value=normalized_df.head(12), visible=True),
        gr.File(value=str(normalized_output_path), visible=True),
    )


def run_uploaded_pipeline(uploaded_file):
    if uploaded_file is None:
        yield _render_stage_progress(None, set()), "Please upload a CSV or JSON file first."
        return

    dataset_path = _store_upload(uploaded_file)

    env = os.environ.copy()
    env["INPUT_DATASET_PATH"] = str(dataset_path)

    process = subprocess.Popen(
        [resolve_python_executable(), "run_pipeline.py"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    output_lines = []
    assert process.stdout is not None
    for line in process.stdout:
        output_lines.append(line.rstrip())
        active_stage, completed_stages = _get_stage_state(output_lines)
        yield _render_stage_progress(active_stage, completed_stages), "\n".join(output_lines[-200:])

    return_code = process.wait()
    if return_code == 0:
        output_lines.append("Pipeline completed successfully.")
    else:
        output_lines.append(f"Pipeline failed with exit code {return_code}.")

    active_stage, completed_stages = _get_stage_state(output_lines)
    yield _render_stage_progress(active_stage, completed_stages), "\n".join(output_lines[-200:])


with gr.Blocks(title="Databricks Lakehouse Pipeline", css=CSS, theme=gr.themes.Soft()) as app:
    gr.Markdown(
        """
        <div id="hero">
          <div style="display:inline-block;padding:6px 12px;border-radius:999px;background:#1f2a44;color:#f8efe2;font-size:0.82rem;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;margin-bottom:14px;">
            Medallion Workflow
          </div>
          <h1>Lakehouse Pipeline Studio</h1>
          <p>Upload tabular data, preview the normalized dataset, and run the Bronze, Silver, and dbt workflow in one place.</p>
        </div>
        """
    )

    with gr.Row():
        with gr.Column(scale=5, elem_classes=["panel"]):
            upload = gr.File(
                label="Dataset Upload",
                file_types=[".csv", ".json"],
                type="filepath",
            )
            preview_button = gr.Button("Preview normalized data")
            run_button = gr.Button("Run pipeline", variant="primary")

        with gr.Column(scale=4, elem_classes=["panel"]):
            summary = gr.Markdown("Upload a CSV or JSON file to see a preview.")
            metrics = gr.Textbox(label="Detected schema metrics", lines=4, interactive=False)

    preview_table = gr.Dataframe(
        label="Normalized Preview",
        visible=False,
        wrap=True,
        interactive=False,
    )
    normalized_download = gr.File(label="Download normalized dataset", visible=False)
    stage_progress = gr.HTML(value=_render_stage_progress(None, set()))
    output = gr.Textbox(label="Pipeline output", lines=26, max_lines=40)

    preview_button.click(
        fn=preview_uploaded_dataset,
        inputs=upload,
        outputs=[summary, metrics, preview_table, normalized_download],
    )
    run_button.click(fn=run_uploaded_pipeline, inputs=upload, outputs=[stage_progress, output])


if __name__ == "__main__":
    app.launch()

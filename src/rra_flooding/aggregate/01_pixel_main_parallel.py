import getpass
import uuid
from jobmon.client.tool import Tool # type: ignore
from pathlib import Path
import geopandas as gpd # type: ignore
from rra_flooding import constants as rfc
from rra_flooding.helper_functions import load_yaml_dictionary
from rra_flooding.aggregate.block_utils import blocks_with_shapefile_intersections

# Script directory
SCRIPT_ROOT = rfc.REPO_ROOT / "rra-flooding" / "src" / "rra_flooding" / "aggregate"
BASE_PATH = rfc.MODEL_ROOT / "output"
YAML_PATH = rfc.REPO_ROOT / "rra-flooding" / "src" / "rra_flooding" / "VARIABLE_DICT.yaml"


modeling_frame = gpd.read_parquet(rfc.MODELING_FRAME_PATH)
block_keys = modeling_frame["block_key"].unique()
root = Path("/mnt/team/rapidresponse/pub/flooding/results/output/raw-results")

# hierarchies = ["lsae_1209", "lsae_1285", "gbd_2021"]
hierarchies = ["gbd_2023"]
models = ["ACCESS-CM2", "EC-Earth3", "INM-CM5-0", "MIROC6", "IPSL-CM6A-LR", "NorESM2-MM", "MRI-ESM2-0"]


VARIABLE_DICT = load_yaml_dictionary(YAML_PATH)
ADJUSTMENT_INDICES = {"fldfrc": [1]}  # which YAML indices to run 
ADJUSTMENT_INDICES = {"fldfrc": [0, 1, 2, 3, 4, 5]}  # which YAML indices to run 


# Jobmon setup
user = getpass.getuser()

log_dir = Path(f"/mnt/share/homes/{user}/flood/")
log_dir.mkdir(parents=True, exist_ok=True)
# Create directories for stdout and stderr
stdout_dir = log_dir / "stdout"
stderr_dir = log_dir / "stderr"
stdout_dir.mkdir(parents=True, exist_ok=True)
stderr_dir.mkdir(parents=True, exist_ok=True)

# Project
project = "proj_lsae"  # Adjust this to your project name if needed


wf_uuid = uuid.uuid4()
tool = Tool(name="flood_model")

# Create a workflow
workflow = tool.create_workflow(
    name=f"fld_pixel_workflow_{wf_uuid}",
    max_concurrently_running=10000,  # Adjust based on system capacity
)

# Compute resources
workflow.set_default_compute_resources_from_dict(
    cluster_name="slurm",
    dictionary={
        "memory": "16G",
        "cores": 1,
        "runtime": "25m",
        "queue": "all.q",
        "project": project,
        "stdout": str(stdout_dir),
        "stderr": str(stderr_dir),
    }
)

# Define the task template for processing each year batch
task_template = tool.get_task_template(
    template_name="fld_pixel_generation",
    default_cluster_name="slurm",
    default_compute_resources={
        "memory": "16G",
        "cores": 1,
        "runtime": "25m",
        "queue": "all.q",
        "project": project,
        "stdout": str(stdout_dir),
        "stderr": str(stderr_dir),
    },
    command_template=(
        "python {script_root}/pixel_main.py "
        "--hierarchy {{hierarchy}} "
        "--model {{model}} "
        "--block_key {{block_key}} "
        "--variable {{variable}} "
        "--adjustment_num {{adjustment_num}} "
    ).format(script_root=SCRIPT_ROOT),
    node_args=[ "hierarchy", "model", "block_key", "variable", "adjustment_num"],  # 👈 Include years in node_args
    task_args=[], # Only variation is task-specific
    op_args=[],
)


# Compute the set of intersecting blocks once per hierarchy. The result
# is the same across variables/models/adjustments, so don't recompute
# inside the inner loops.
intersecting_by_hier = {
    h: blocks_with_shapefile_intersections(h, modeling_frame)
    for h in hierarchies
}

# Add tasks
tasks = []
for variable in ADJUSTMENT_INDICES.keys():
    for i in ADJUSTMENT_INDICES[variable]:
        for hierarchy in hierarchies:
            h_blocks = [b for b in block_keys if b in intersecting_by_hier[hierarchy]]
            for model in models:
                for block_key in h_blocks:
                    # hier_model_block_file = root / hierarchy / model / block_key / "flood_fraction_sum_std" / "000.parquet"
                    # if hier_model_block_file.exists():
                    #     continue
                    tasks.append(
                        task_template.create_task(
                            hierarchy=hierarchy,
                            model=model,
                            block_key=block_key,
                            variable = variable,
                            adjustment_num=i
                        )
                    )



print(f"Number of tasks: {len(tasks)}")

if tasks:
    workflow.add_tasks(tasks)
    print("✅ Tasks successfully added to workflow.")
else:
    print("⚠️ No tasks added to workflow. Check task generation.")

try:
    workflow.bind()
    print("✅ Workflow successfully bound.")
    print(f"Running workflow with ID {workflow.workflow_id}.")
    print("For full information see the Jobmon GUI:")
    print(f"https://jobmon-gui.ihme.washington.edu/#/workflow/{workflow.workflow_id}")
except Exception as e:
    print(f"❌ Workflow binding failed: {e}")

try:
    status = workflow.run()
    print(f"Workflow {workflow.workflow_id} completed with status {status}.")
except Exception as e:
    print(f"❌ Workflow submission failed: {e}")

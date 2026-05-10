import streamlit as st

# ── Streamlit — data app in minutes ───────────────────────
st.set_page_config(page_title="Vaultryn Dashboard", layout="wide", initial_sidebar_state="expanded")

# State (survives reruns)
if "count" not in st.session_state:
    st.session_state.count = 0

# Widgets
city = st.selectbox("City", ["Lagos", "Abuja", "Kano"], index=0)
date_range = st.date_input("Date range", [start_date, end_date])
threshold = st.slider("Threshold", 0, 100, 50)
text = st.text_area("Notes", height=100)
uploaded = st.file_uploader("Upload CSV", type=["csv"])
col1, col2, col3 = st.columns(3)
col1.metric("SOS Alerts", 42, delta=+5)

# Caching — do NOT repeat expensive operations
@st.cache_data(ttl=300)        # cache data for 5 minutes
def load_data():
    return pd.read_sql("SELECT ...", engine)

@st.cache_resource                # persistent resource (DB connection, model)
def get_model():
    return load_ml_model()

df = load_data()
st.dataframe(df, use_container_width=True)
st.line_chart(df.set_index("date")["revenue"])
st.plotly_chart(fig, use_container_width=True)
st.map(df[["lat","lon"]])       # quick map from lat/lon columns

# ── Airflow — workflow orchestration ─────────────────────
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

with DAG("vaultryn_etl", start_date=days_ago(1), schedule="@daily",
         catchup=False, tags=["vaultryn"], max_active_runs=1) as dag:

    wait_for_file = FileSensor(task_id="wait_file", filepath="/data/events.csv",
                                poke_interval=60, timeout=3600, mode="reschedule")

    def extract(**ctx):
        run_id = ctx["run_id"]
        df = pd.read_csv("/data/events.csv")
        ctx["ti"].xcom_push(key="rows", value=len(df))  # XCom push

    def decide_path(**ctx):
        rows = ctx["ti"].xcom_pull(task_ids="extract", key="rows")
        return "heavy_transform" if rows > 10000 else "light_transform"

    extract_task  = PythonOperator(task_id="extract", python_callable=extract)
    branch_task   = BranchPythonOperator(task_id="branch", python_callable=decide_path)
    heavy = EmptyOperator(task_id="heavy_transform")
    light = EmptyOperator(task_id="light_transform")

    wait_for_file >> extract_task >> branch_task >> [heavy, light]

# ── Docker SDK ────────────────────────────────────────────
import docker
client = docker.from_env()

# Run a container
result = client.containers.run(
    "python:3.12-slim",
    command="python -c \"print('hello')\"",
    remove=True, stdout=True)

# Run detached
container = client.containers.run("nginx", detach=True,
    ports={"80/tcp": 8080},
    volumes={"/local/html": {"bind": "/usr/share/nginx/html", "mode": "ro"}})
container.stop(); container.remove()

# Build image
image, logs = client.images.build(path=".", tag="vaultryn:latest")
client.images.push("registry.example.com/vaultryn:latest")
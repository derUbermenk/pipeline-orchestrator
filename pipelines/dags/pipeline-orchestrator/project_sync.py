"""Clone each configured project and publish its parser DAG.

Both tasks run as Kubernetes pods sharing one PVC rooted at <repo>/pipelines:
  dags/      pipeline-orchestrator/ (tracked code) + projects/ (parsers, written by sync)
  projects/  projects.yaml and per-project clones the parsers read
Local (kind) backs the claim with a hostPath PV, prod with a static EFS PV.
"""
from __future__ import annotations

import os

import pendulum
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import dag
from kubernetes.client import models as k8s

# ---- config -----------------------------------------------------------------
IMAGE = os.environ.get("PROJECT_SYNC_IMAGE", "project-sync:latest")
CONFIG_LOCATION = os.environ.get("PROJECT_SYNC_CONFIG", "/projects/projects.yaml")
AIRFLOW_UID = int(os.environ["AIRFLOW_UID"])  # same user as Airflow
SHARED_GID = int(os.environ["SERA_SHARED_GID"])

PIPELINES_PVC = "sera-pipelines"  # must match kubernetes-configs/storage
GIT_KEYS_SECRET = "git-keys"
GIT_KEY_DIR = "/secrets/git"
XCOM_FILE = "/airflow/xcom/return.json"  # the XCom sidecar only reads this path

# ---- volumes ----------------------------------------------------------------
VOLUMES = [
    # one file per project key; the script copies it to a 0600 file before using ssh
    k8s.V1Volume(
        name="git-keys",
        secret=k8s.V1SecretVolumeSource(secret_name=GIT_KEYS_SECRET, default_mode=0o444),
    ),
    k8s.V1Volume(
        name="pipelines",
        persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(claim_name=PIPELINES_PVC),
    ),
]
VOLUME_MOUNTS = [
    k8s.V1VolumeMount(name="git-keys", mount_path=GIT_KEY_DIR, read_only=True),
    k8s.V1VolumeMount(name="pipelines", mount_path="/dags", sub_path="dags"),
    k8s.V1VolumeMount(name="pipelines", mount_path="/projects", sub_path="projects"),
]

# ---- shared pod settings ----------------------------------------------------
POD_KWARGS = {
    "image": IMAGE,
    "image_pull_policy": "IfNotPresent",  # kind-loaded images are not in a registry
    "volumes": VOLUMES,
    "volume_mounts": VOLUME_MOUNTS,
    "security_context": {
        "runAsUser": AIRFLOW_UID,
        "runAsGroup": 0,
        "supplementalGroups": [SHARED_GID],
    },
    "in_cluster": True,
    "get_logs": True,
    "on_finish_action": "delete_pod",
}


# ---- DAG --------------------------------------------------------------------
@dag(
    dag_id="project_sync",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Manila"),
    catchup=False,
    tags=["sera", "sync"],
)
def project_sync():
    # emits [{"project", "url", "branch"}, ...] as XCom
    discover = KubernetesPodOperator(
        task_id="discover",
        name="project-sync-discover",
        arguments=["--sync_config", "--config_location", CONFIG_LOCATION],
        env_vars={"XCOM_PATH": XCOM_FILE},
        do_xcom_push=True,
        **POD_KWARGS,
    )

    # one pod per project: clone to /projects/<project>, copy parser to /dags/projects/<project>
    sync = KubernetesPodOperator.partial(
        task_id="sync",
        name="project-sync-project",
        env_vars={
            "GIT_KEY_DIR": GIT_KEY_DIR,
            "PROJECT_DAGS_DIR": "/dags/projects",
            "HOME": "/tmp",  # git/ssh need a writable home when running as non-root
        },
        max_active_tis_per_dag=4,
        **POD_KWARGS,
    ).expand(
        arguments=discover.output.map(
            lambda i: [
                "--sync_project",
                "--project", i["project"],
                "--url", i["url"],
                "--branch", i["branch"],
                "--dest", f"/projects/{i['project']}",
            ]
        ),
    )

    discover >> sync


project_sync()
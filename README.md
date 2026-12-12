# pipeline-orchestrator

**pipeline-orchestrator** is a subscription-based workflow orchestration platform. Teams own their pipeline code and task images in their own repos; by subscribing, their DAGs are synced into a shared Airflow and their images run as isolated pods on a shared Kubernetes cluster.

## Rationale

Allow teams to ship and change their workflows without standing up their own orchestration layer. Orchestration and scheduling are decoupled from workflow logic: the platform runs Airflow and the cluster, while each team owns its pipeline code and task images in its own repo.

For teams with their own self-hosting and development needs, the orchestration layer is built to run anywhere from a laptop to the cloud:

- **Local development:** the same Helm charts, DAG definitions and task images run on a local kind cluster, with the shared storage provided by a host-mounted folder. Teams can develop and test workflows end to end on their own machines before pushing, without needing access to shared environments.
- **Cloud deployment:** teams that need their own instance can stand one up from the same definitions, using documented setup and deployment automation. Moving from local to cloud swaps only environment values and backing services (managed Kubernetes, managed Postgres, EFS, a cloud registry), not code.

## Components

The platform is built in three layers.

- **Layer 1, infrastructure,** comprises the Kubernetes cluster, the external metadata database, the shared `pipelines` storage, and the image registry. It is provisioned first and changes rarely.
- **Layer 2, application,** is Airflow hosted on Kubernetes and deployed with Helm, along with **project sync**, which delivers each subscribed project's DAG definitions to Airflow (see [Project sync and the contract](#project-sync-and-the-contract)).
- **Layer 3, runtime,** is the workflows themselves: task pods that Airflow creates on demand from each subscribed project's DAGs, running the project's own container images. Unlike layers 1 and 2, nothing in layer 3 is deployed directly; it exists only while workflows run.

![Platform layers](docs/images/platform-layers.png)

Layers 1 and 2 are owned by the team running pipeline-orchestrator. Layer 3 is shared: each subscribed team owns what runs (its DAG definitions, parsers, configs, and task images), while the platform team owns how it runs (the pod execution setup and runtime defaults).

### Platform requirements

The team running pipeline-orchestrator provides:

- A Kubernetes cluster to host Airflow and run task pods
- An external metadata database
- Shared storage for synced project code
- An image registry
- Secrets storage for project git keys
- Helm and CI/CD tooling for deployment and image builds

## Project sync and the contract

### Project sync

**What it is.** Project sync is the platform component that delivers each subscribed project's workflow code to Airflow. It pulls a project's DAG definitions from the project's own repo into shared storage, where Airflow discovers and schedules them. Subscribing a project is a configuration entry for project sync, not a code change to the platform.

**Workflow.**

![Project sync workflow](docs/images/project-sync-flow.png)

**Project sync requirements.**

- A subscription entry per project: repo URL, branch, folders to pull, and destination folder name.
- The project's deploy key, available to the sync pod as a Kubernetes Secret.
- Write access to the shared storage, and network access to the project's git host.

### The contract

**1. Repo layout.** Everything the platform reads lives under one `dags/` folder:

```
dags/
├── dag_configs/
│   └── <dag>.yaml
└── <project>_parser.py
```

**2. Config schema.** One YAML file per DAG in `dag_configs/`, with `dag_name` and a `tasks` list. Each entry is keyed by task name and carries an `image_tag`:

```yaml
dag_name: dag1
tasks:
  - task1:
      image_tag: task1-feat-branch
```

**3. Parser.** One parser file that reads the project's configs and produces its Airflow DAGs. The project name used inside it must match the destination folder name project sync creates.

**4. Images.** Every task's `image_tag` must resolve to an image in the registry. Each task has a Dockerfile in the project repo, found by a documented path convention. The platform's CI builds the image when a tag changes, and promotes it when the branch is merged.

**5. Access.** A read-only deploy key for the repo. The public key goes on the project repo, and the private key is stored with the platform as a Secret.

<!-- TODO: add subsection describing the workflow for adding new platform keys -->

**When the contract is broken.** A project with a broken parser or config shows an import error for its own DAGs only. Other projects are unaffected, because each project has its own parser file and Airflow parses them separately. A tag with no image fails at runtime, in the task pod, not at sync.

For an example project, see [project_sync_test](https://github.com/derUbermenk/project_sync_test).

## Deployment

<!-- TODO: discuss deployment of layer 1, layer 2 and project subscriptions -->

| Concern | Local | Cloud |
| --- | --- | --- |
| Cluster | kind (3 nodes) | managed K8s (e.g. EKS) |
| Shared storage | host-mounted folder via `extraMounts` + hostPath PV | EFS via CSI driver |
| Metadata DB | local Postgres | managed Postgres |
| Image registry | local or dev registry | cloud registry |
| Secrets | values file overridden by script | secrets manager |
| Logs | local volume | object storage |

Each switch is made through values files and the deploy script, never through code changes. This is what backs the goal of an easily replicated deployment described in the [Rationale](#rationale).
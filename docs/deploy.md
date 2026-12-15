# Deploy

A single container holds everything: the agent, the REST API, the web UI and the local scheduler. The repository ships
a `Dockerfile` and a Helm chart, so a team can run the harness inside its own network on EKS, AKS, GKE, OpenShift or an
on-premises cluster. Data and model calls then go only where your configuration points them.

## Build the image

```bash
docker build -t registry.example.com/timeseries-harness:0.1.0 .
docker push registry.example.com/timeseries-harness:0.1.0
```

Build options:

- **Extras:** choose the connectors and model providers to include with
  `--build-arg EXTRAS="web anthropic azure databricks"`. Keep `web` in the list. The default is `web excel anthropic`.
- **TLS-inspecting proxy:** if a proxy inspects TLS, pass its CA certificate to the build with
  `--secret id=ca,src=corp-ca.pem`. The build uses it only to download packages, and does not keep it in the image.

The image runs as a non-root user and serves on port 8765.

## Install from the UI

Open **Settings → Deploy** on a harness running on your machine, and fill in the form:

- the cluster (a context from your kubeconfig);
- the namespace and release name;
- the image, size and storage;
- optionally, a Secret that holds model keys and warehouse passwords.

**Check cluster** runs eight read-only checks:

1. kubectl and helm are installed.
2. The cluster can be reached.
3. Its nodes are ready.
4. You have permission to install (`kubectl auth can-i`).
5. The namespace exists or can be created.
6. There is a storage class.
7. The Secret exists. Its keys are counted, never read.
8. The release is a new install or an upgrade.

**Install** shows the exact `helm upgrade --install` command and runs it only after you confirm. It then follows the pod
and the cluster events, and checks `/api/health` through the Kubernetes API server.

Installed releases are listed in the same tab, where you can upgrade or uninstall them. Installs and uninstalls are
written to the audit trail.

kubectl and helm run on your machine with your own access, and the harness never reads kubeconfig credentials. The
Deploy tab is switched off when the harness itself runs in a container.

## Install by hand

```bash
kubectl create namespace supply-chain
kubectl -n supply-chain create secret generic tsh-keys --from-env-file=keys.env    # optional: model keys and passwords
helm upgrade --install tsh src/tsharness/deploy/helm/timeseries-harness -n supply-chain \
  --set image.repository=registry.example.com/timeseries-harness --set image.tag=0.1.0 \
  --set existingSecret=tsh-keys
kubectl -n supply-chain port-forward svc/tsh-timeseries-harness 8765:8765          # then open http://localhost:8765
helm test tsh -n supply-chain
```

## Chart values

| Value | Default | Meaning |
|---|---|---|
| `image.repository`, `image.tag` | `timeseries-harness`, the chart's app version | The image you built and pushed |
| `imagePullSecrets` | `[]` | For a private registry |
| `replicaCount` | `1` | Keep it at 1: the pod runs the scheduled jobs, and a second replica would run every job twice |
| `config` | `{}` | Becomes the pod's `tsh.yaml`: data connections, models, policies. Reference secrets as `${env:NAME}`. |
| `profile` | `""` | A profile from `tsh.yaml`; empty means its default |
| `existingSecret` | `""` | A Secret whose keys become environment variables. Nothing is copied from the installing machine. |
| `env` | `[]` | Extra environment variables |
| `persistence.enabled`, `.size` | `true`, `10Gi` | The workspace volume: artifacts, plans, the audit trail, settings added in the UI. It is kept on uninstall. |
| `persistence.storageClass`, `.existingClaim` | `""` | The cluster default, or a claim you made |
| `service.type`, `service.port` | `ClusterIP`, `8765` | |
| `ingress.enabled`, `.host`, `.className`, `.tls` | Off | Expose the UI through your ingress controller |
| `resources` | Requests 500m CPU and 1 GiB; limit 4 GiB | Raise the memory limit for large datasets |
| `startup.delaySeconds`, `.periodSeconds`, `.failureThreshold` | `12`, `2`, `90` | The server loads the forecasting libraries before it listens (about 10 s on a small node) |
| `serviceAccount.annotations` | `{}` | For example, workload identity for the data lake |
| `nodeSelector`, `tolerations`, `affinity` | Empty | Scheduling |

A minimal values file that connects to Databricks and Claude:

```yaml
image: {repository: registry.example.com/timeseries-harness, tag: "0.1.0"}
existingSecret: tsh-keys          # holds DATABRICKS_TOKEN and ANTHROPIC_API_KEY
config:
  patch:
    - id: connectors
      config:
        connections:
          warehouse:
            kind: databricks
            server_hostname: adb-1234567890123456.7.azuredatabricks.net
            http_path: /sql/1.0/warehouses/abc123
            access_token: ${env:DATABRICKS_TOKEN}
            catalog: main
    - id: llm.anthropic
      config:
        providers:
          claude: {api_key: "${env:ANTHROPIC_API_KEY}", model: claude-opus-5-5}
    - id: llm.core
      config: {pins: {"*": claude}}
ingress: {enabled: true, host: tsh.example.internal}
```

## Security defaults

- **Pod user:** the pod runs as user 10001, as a non-root user, with every Linux capability dropped and privilege
  escalation off.
- **Service account:** it gets no Kubernetes API token.
- **Secrets:** they come only from the Secret you name. They are never written into the chart, the config map or the
  image.
- **Approvals:** write and external actions still need approval in the UI. Unattended scheduled runs refuse them
  unless the job allows them.
- **Exposure:** the UI has no built-in sign-in. Expose it through an ingress that authenticates users (for example
  OAuth2 Proxy, or your identity-aware proxy), or keep it internal and use `kubectl port-forward`.

## Other ways to run it

- **One container without Kubernetes:**

  ```bash
  docker run -p 8765:8765 -v tsh-workspace:/workspace --env-file keys.env registry.example.com/timeseries-harness:0.1.0
  ```

- **As Databricks Jobs:** scheduled playbooks and tools can run on Databricks compute with no server at all. See
  [Schedules and incidents](scheduling-and-incidents.md#running-on-databricks).

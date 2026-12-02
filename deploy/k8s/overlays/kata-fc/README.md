# Kata Containers + Firecracker (`kata-fc`) Sandbox Overlay

The default `deploy/k8s/agent-sandbox-runtime.yaml` and `deploy/k8s/remote-computer-warm-pool.yaml`
manifests enforce `runtimeClassName: gvisor` (`runsc`) user-space kernel isolation so sandbox Pods
work on standard cloud Kubernetes nodes without requiring `/dev/kvm`.

On bare-metal or nested-virtualization worker pools where Kata Containers with the Firecracker VMM
(`RuntimeClass/kata-fc`) is installed, render or apply this overlay to switch both `SandboxTemplate`
and the Remote Computer warm-pool Deployment to hardware-virtualized microVMs:

```bash
kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/kata-fc
```

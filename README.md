# Warmnode

**Kubernetes nodes that start already booted. An autoscaler for [virtax](https://github.com/boxd-sh/virtax).**

> Status: just started, nothing works yet. Built for the virtax holiday hackathon.

When pods do not fit, Warmnode will fork a new Kubernetes node from a snapshot of one that has already booted.
When the load drops, the node is drained and removed.

## Planned

1. **Node template:** a machine with k3s and container images loaded, not yet joined to a cluster, captured as a virtax point.
2. **Provider service:** implements the `externalgrpc` interface of the official Cluster Autoscaler, which stays unmodified.
3. **Safe identity:** each fork gets its own machine ID, node name and credentials before it joins.
4. **Crash recovery:** a provider that dies while scaling leaves no orphaned machines or duplicate nodes.
5. **Benchmark:** pending pod to running pod, cold boot against fork, failures included.

## What is new

Everything in this repository was made during the hackathon (21 December 2026 to 2 January 2027).

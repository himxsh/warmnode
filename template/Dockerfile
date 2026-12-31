# The node template: k3s with its own containerd, runc and CNI plugins, plus the
# images a node starts with. The same image is used for forks and cold starts.
FROM rancher/k3s:v1.37.4-k3s1
COPY containerd.toml /etc/warmnode/containerd.toml
COPY images/warm.tar /var/lib/warmnode/images/warm.tar
COPY warmnode-node warmnode-identity /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/warmnode-node"]
CMD []

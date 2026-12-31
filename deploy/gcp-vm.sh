#!/bin/sh
# Creates the one server Warmnode runs on. Run it in Google Cloud Shell or
# wherever gcloud is signed in:
#   SSH_KEY="ssh-ed25519 AAAA..." MY_IP=203.0.113.7 sh gcp-vm.sh
# Only SSH is opened, and only to MY_IP. The virtax API (7400) carries its key in
# plaintext, so it is reached through SSH and never opened.
set -eu
: "${SSH_KEY:?your public SSH key}" "${MY_IP:?the public IP address you connect from}"
ZONE=${ZONE:-us-central1-a}
NAME=${NAME:-warmnode}
VM_USER=${VM_USER:-warmnode}

gcloud services enable compute.googleapis.com
gcloud compute networks describe "$NAME" >/dev/null 2>&1 ||
	gcloud compute networks create "$NAME" --subnet-mode=auto
gcloud compute firewall-rules describe "$NAME-ssh" >/dev/null 2>&1 ||
	gcloud compute firewall-rules create "$NAME-ssh" --network="$NAME" --allow=tcp:22 --source-ranges="$MY_IP/32"
gcloud compute instances create "$NAME" --zone="$ZONE" --network="$NAME" \
	--machine-type=n2-standard-8 --enable-nested-virtualization --can-ip-forward \
	--image-family=ubuntu-2604-lts-amd64 --image-project=ubuntu-os-cloud \
	--boot-disk-size=150GB --boot-disk-type=pd-ssd \
	--no-service-account --no-scopes \
	--metadata=ssh-keys="$VM_USER:$SSH_KEY"
echo "ssh $VM_USER@$(gcloud compute instances describe "$NAME" --zone="$ZONE" --format='value(networkInterfaces[0].accessConfigs[0].natIP)')"

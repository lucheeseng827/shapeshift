#!/usr/bin/env bash
# Start the lab kit: the lab shell always, plus the profiles named (s3, db, ...).
#
#   ./workshop/kit/up.sh            # track 01
#   ./workshop/kit/up.sh s3 db      # track 02
#
# The first run builds the lab shell from this repository (about ten minutes); later runs reuse
# it. SHAPESHIFT_LAB_IMAGE=<image> uses a prebuilt one instead.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
mkdir -p "$WORK_DIR"
args=()
for p in "$@"; do args+=(--profile "$p"); done
step "starting the lab kit${*:+ with: $*}"
# The lab shell is built when its image is missing; LAB_REBUILD=1 rebuilds it from this checkout.
build=(); [ "${LAB_REBUILD:-0}" = 1 ] && build=(--build)
compose "${args[@]+"${args[@]}"}" up -d "${build[@]+"${build[@]}"}"
"$(engine_cmd)" exec shapeshift-lab shapeshift --version >&2
pass "the lab shell is up: run a line in it with ./workshop/kit/shell.sh"
for p in "$@"; do
  if [ "$p" = catalog ]; then
    step "provisioning Polaris"
    lab 'bash /workshop/kit/polaris-init.sh' >&2
  fi
  if [ "$p" = platform ]; then
    # Track 06. The cluster runs the lab's own image for every stream: it is handed to k3s's
    # image store, as `localhost/shapeshift:<version>`, since no registry holds it.
    step "handing the lab's image to the cluster"
    e="$(engine_cmd)"
    version="$("$e" exec shapeshift-lab shapeshift --version | awk '{print $2}')"
    "$e" tag "${SHAPESHIFT_LAB_IMAGE:-shapeshift-lab:dev}" "localhost/shapeshift:$version"
    for _ in $(seq 1 60); do
      "$e" exec shapeshift-lab-k3s test -s /kube/config 2>/dev/null && break
      sleep 2
    done
    "$e" exec shapeshift-lab-k3s test -s /kube/config || die "k3s did not start: see '$e logs shapeshift-lab-k3s'"
    # kubectl in the lab shell, at the cluster by its name on the kit's network. The kubeconfig
    # of an earlier cluster can still be there for a moment: it counts once the cluster answers.
    ok=0
    for _ in $(seq 1 60); do
      if lab 'mkdir -p /lab/.kube && sed "s#https://127.0.0.1:6443#https://k3s:6443#" /kube/config > /lab/.kube/config \
              && kubectl config set-context --current --namespace argocd >/dev/null \
              && kubectl get --raw /readyz >/dev/null' 2>/dev/null; then ok=1; break; fi
      sleep 2
    done
    [ "$ok" = 1 ] || die "the cluster does not answer: see '$e logs shapeshift-lab-k3s'"
    "$e" save "localhost/shapeshift:$version" | "$e" exec -i shapeshift-lab-k3s ctr images import - >/dev/null
    pass "the cluster is up, with localhost/shapeshift:$version: run kubectl and argocd in the lab shell"
  fi
done

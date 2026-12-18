#!/bin/sh
# Starts containerd in this (privileged) container, then runs the command.
set -e

# cgroup v2 lets a cgroup with processes in it have no children with
# controllers: move this container's processes to a child cgroup, so that
# runc can make the containers' cgroups next to it.
if [ -f /sys/fs/cgroup/cgroup.controllers ]; then
	mkdir -p /sys/fs/cgroup/init
	xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs 2>/dev/null || :
	sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control
fi

containerd > /var/log/containerd.log 2>&1 &
for i in $(seq 100); do
	[ -S /run/containerd/containerd.sock ] && break
	sleep 0.1
done
if [ ! -S /run/containerd/containerd.sock ]; then
	cat /var/log/containerd.log
	exit 1
fi
exec "$@"
